# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source preparation keeps factory-selected origins and checkpoints complete graphs."""

import asyncio
import os
import sqlite3
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from asyncpg.pgproto.pgproto import UUID as PostgresUUID

from process import registry_imported_source_preparation as preparation
from process.network_fhir_source_witness_contract import digest, source_origin
from process.network_fhir_typed_capture import PREFIX
from process.network_fhir_typed_contract import graph_document
from process.registry_fhir_catalog_observation import (
    CATALOG_OBSERVATION_CONTRACT,
    catalog_observation_descriptor_digest,
)
from process.registry_fhir_catalog_sources import parse_fhir_catalog_source_profile
from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
from process.registry_source_recipe_composition import SourceWitnessRuntime
from tests.test_registry_typed_source_recipe import _recipe


def refresh_receipt(descriptor):
    descriptor["accepted_receipt_sha256"] = catalog_observation_descriptor_digest(descriptor)
    descriptor["accepted_receipt_id"] = CATALOG_OBSERVATION_CONTRACT + ":" + descriptor["accepted_receipt_sha256"]


async def _capture_document(case, factory, writer, **arguments):
    template, schemas, captured, events = case.template, case.schemas, case.captured, case.events
    state_by_field = case.state
    assert state_by_field["source_open"] is False
    anchor = arguments["capture_options"].expected_anchor
    schemas.append(PREFIX + UUID(anchor.capture_id).hex)
    events.append(("capture", arguments))
    if len(schemas) > 1 and state_by_field["capture_failure"] is not None:
        raise state_by_field["capture_failure"]
    async with factory(source_profile=arguments["source_profile"], origin=arguments["reviewed_origin"]) as export:
        assert export["origin"] is arguments["reviewed_origin"]
    document = deepcopy(template.capture)
    document.update(
        capture_id=anchor.capture_id,
        observed_at=anchor.observed_at,
        schema_name=schemas[-1],
        catalog_descriptor=arguments["catalog_descriptor"],
        tables={
            kind: {"schema": schemas[-1], "name": relation["name"]}
            for kind, relation in template.capture["tables"].items()
        },
    )
    document["graph"] = graph_document(
        arguments["reviewed_origin"],
        arguments["membership_as_of"],
        template.capture["graph"]["counts"],
        address_ruleset=template.capture["graph"]["address_ruleset"],
    )
    document.pop("capture_sha256")
    document["capture_sha256"] = digest(document)
    captured.append(document)
    return document


def _preparation_contexts(state_by_field, schemas, events, origins_by_id):
    @asynccontextmanager
    async def source_export(**selection):
        assert state_by_field["source_open"] is False
        state_by_field["source_open"] = True
        events.append(("source_open", selection))
        try:
            selected = selection.get("origin") or origins_by_id[selection["source_id"]]
            yield {"origin": selected}
        finally:
            events.append(("source_close", None))
            state_by_field["source_open"] = False

    @asynccontextmanager
    async def transaction(**_options):
        previous = list(schemas)
        events.append(("savepoint", None))
        try:
            yield
        except BaseException:
            schemas[:] = previous
            events.append(("rollback", None))
            raise
        else:
            events.append(("release", None))

    return source_export, transaction


@pytest.fixture
def prepared_case(monkeypatch):
    template = _recipe().source_pin
    descriptor = deepcopy(template.catalog_descriptor)
    origin = source_origin(template.capture["graph"]["origin"])
    events, schemas, captured = [], [], []
    state_by_field = {"source_open": False, "capture_failure": None}
    descriptors = [descriptor]
    origins_by_id = {origin.source_id: origin}

    source_export, transaction = _preparation_contexts(state_by_field, schemas, events, origins_by_id)
    capture_case = SimpleNamespace(
        template=template, schemas=schemas, captured=captured, events=events, state=state_by_field
    )

    async def capture(factory, writer, **arguments):
        return await _capture_document(capture_case, factory, writer, **arguments)

    scope = PublishedFHIRCatalogBindingScope("d" * 64)
    runtime = SourceWitnessRuntime(
        source_export,
        (parse_fhir_catalog_source_profile(descriptor["native_read_profile"]),),
        "typed_owner",
        ("typed_reader",),
        catalog_bindings=scope,
    )
    inputs = AsyncMock(return_value=(scope.metadata_generation, descriptors))
    monkeypatch.setattr(preparation, "require_imported_catalog_inputs", inputs)
    monkeypatch.setattr(preparation, "capture_typed_source_graph", AsyncMock(side_effect=capture))
    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        transaction=transaction,
        fetchval=AsyncMock(return_value=datetime(2026, 11, 1, tzinfo=UTC)),
        fetchrow=AsyncMock(return_value=None),
    )
    return SimpleNamespace(
        connection=connection,
        runtime=runtime,
        origin=origin,
        origins=origins_by_id,
        descriptors=descriptors,
        events=events,
        schemas=schemas,
        captured=captured,
        state=state_by_field,
        inputs=inputs,
        request_id=UUID(int=31),
        envelope={"command": {"operation": "refresh_memberships", "expected_serving_generation": 0}},
    )


async def prepare(case):
    @asynccontextmanager
    async def capture_transaction():
        async with case.connection.transaction(isolation="repeatable_read"):
            yield case.connection

    return await preparation.prepare_imported_source_recipes(
        capture_transaction,
        request_id=case.request_id,
        envelope=case.envelope,
        source_runtime=case.runtime,
        control_schema="registry",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("request_id_type", [UUID, PostgresUUID], ids=["stdlib", "asyncpg"])
async def test_genuine_selected_origin_closes_before_persistent_capture(prepared_case, request_id_type):
    case = prepared_case
    case.request_id = request_id_type(str(case.request_id))
    preparation_result = await prepare(case)
    recipes = preparation_result.recipes
    case.inputs.assert_awaited_once_with(case.connection, case.envelope["command"], "registry")
    metadata = case.events[3]
    assert metadata == (
        "source_open",
        {
            "source_profile": case.runtime.source_profiles[0],
            "source_id": case.origin.source_id,
            "endpoint_id": case.origin.endpoint_id,
            "dataset_id": case.origin.dataset_id,
        },
    )
    assert [event[0] for event in case.events] == [
        "savepoint",
        "release",
        "savepoint",
        "source_open",
        "source_close",
        "capture",
        "source_open",
        "source_close",
        "release",
    ]
    capture_arguments = case.events[5][1]
    assert capture_arguments["reviewed_origin"] is case.origin
    assert capture_arguments["membership_as_of"] == case.origin.semantic_projection_as_of
    expected = preparation.imported_source_capture_id(case.descriptors[0], case.origin.semantic_projection_as_of)
    assert recipes[0].source_pin.capture["schema_name"] == PREFIX + expected.hex
    assert recipes[0].source_pin.capture["capture_sha256"] == case.captured[0]["capture_sha256"]
    assert recipes[0].source_pin.capture == case.captured[0]
    assert recipes[0].source_pin.capture is not case.captured[0]
    assert preparation_result.created_schemas == (PREFIX + expected.hex,) and preparation_result.reused_schemas == ()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field", ["schema_name", "source_id", "dataset_id", "endpoint_id", "dataset_sha256", "source_uri", "source_aliases"]
)
async def test_changed_factory_origin_never_reaches_capture(prepared_case, monkeypatch, field):
    case = prepared_case
    changes_by_field = {
        "schema_name": {
            "schema_name": "different_schema",
            "resource_relation": {"schema": "different_schema", "name": case.origin.resource_relation["name"]},
        },
        "source_id": {"source_id": "different", "source_aliases": ("different",)},
        "dataset_id": {"dataset_id": "different-dataset"},
        "endpoint_id": {"endpoint_id": "different-endpoint"},
        "dataset_sha256": {"dataset_sha256": "f" * 64},
        "source_uri": {"source_uri": "https://other.example/fhir/"},
        "source_aliases": {"source_aliases": (case.origin.source_id, "z-another-alias")},
    }
    changed = replace(case.origin, **changes_by_field[field])
    case.origins[case.origin.source_id] = changed
    with pytest.raises(ValueError, match="source_changed"):
        await prepare(case)
    preparation.capture_typed_source_graph.assert_not_awaited()
    assert case.schemas == [] and case.events[-1][0] == "rollback" and not case.state["source_open"]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [ValueError("source refusal"), asyncio.CancelledError()])
async def test_failure_or_cancellation_keeps_completed_preparation(prepared_case, failure):
    case = prepared_case
    second = deepcopy(case.descriptors[0])
    second["coordinates"]["source_id"] = "alias-c"
    second["source_aliases"] = ["alias-c", "alias-d"]
    case.descriptors.append(second)
    case.origins["alias-c"] = replace(case.origin, source_id="alias-c", source_aliases=("alias-c", "alias-d"))
    case.state["capture_failure"] = failure
    with pytest.raises(type(failure)):
        await prepare(case)
    assert preparation.capture_typed_source_graph.await_count == 2
    assert case.schemas == [case.captured[0]["schema_name"]]
    assert case.events[-1][0] == "rollback" and not case.state["source_open"]


@pytest.mark.asyncio
async def test_capture_hash_validation_remains_real(prepared_case, monkeypatch):
    case = prepared_case
    monkeypatch.setattr(
        preparation, "capture_typed_source_graph", AsyncMock(return_value=case.runtime.source_profiles[0].document())
    )
    with pytest.raises(ValueError):
        await prepare(case)
    assert case.schemas == [] and case.events[-1][0] == "rollback"


@pytest.mark.asyncio
async def test_mismatched_catalog_scope_fails_before_source_selection(prepared_case):
    case = prepared_case
    case.inputs.return_value = ("e" * 64, case.descriptors)
    with pytest.raises(ValueError, match="catalog_changed"):
        await prepare(case)
    assert all(event[0] != "source_open" for event in case.events)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [ValueError("source refusal"), asyncio.CancelledError()])
async def test_database_keeps_only_completed_capture_after_later_failure(prepared_case, monkeypatch, failure):
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    case = prepared_case
    case.request_id = uuid4()
    dataset_id = str(uuid4())
    case.descriptors[0]["coordinates"].update(dataset_id=dataset_id, edition_id=dataset_id)
    case.origins[case.origin.source_id] = replace(case.origin, dataset_id=dataset_id)
    second = deepcopy(case.descriptors[0])
    second["coordinates"]["source_id"] = "alias-c"
    second["source_aliases"] = ["alias-c", "alias-d"]
    case.descriptors.append(second)
    case.origins["alias-c"] = replace(
        case.origin, dataset_id=dataset_id, source_id="alias-c", source_aliases=("alias-c", "alias-d")
    )
    for descriptor in case.descriptors:
        refresh_receipt(descriptor)
    case.state["capture_failure"] = failure
    created_schemas = []
    original = preparation.capture_typed_source_graph

    async def capture(factory, writer, **arguments):
        anchor = arguments["capture_options"].expected_anchor
        schema = PREFIX + UUID(anchor.capture_id).hex
        created_schemas.append(schema)
        await writer.execute('CREATE SCHEMA "' + schema + '"')
        return await original(factory, writer, **arguments)

    monkeypatch.setattr(preparation, "capture_typed_source_graph", capture)
    case.connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        from process.registry_network_import_progress import NETWORK_PROGRESS, NetworkImportProgress

        report = NetworkImportProgress()
        with NETWORK_PROGRESS.set(report), pytest.raises(type(failure)):
            await prepare(case)
        assert (report.committed, report.reused, report.total) == (1, 0, 2)
        assert report.fields()["counters"] == {"graphs_committed": 1, "graphs_reused": 0}
        assert len(created_schemas) == 2 and not case.connection.is_in_transaction()
        assert await case.connection.fetchval(
            "SELECT array_agg(nspname) FROM pg_namespace WHERE nspname=ANY($1::text[])", created_schemas
        ) == [created_schemas[0]]
    finally:
        for schema in reversed(created_schemas):
            await case.connection.execute('DROP SCHEMA IF EXISTS "' + schema + '" CASCADE')
        await case.connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source_predecessor", "new_address", "is_rejected"),
    [("source-B", "Suite 2", False), ("source-A", "Suite 1", False), ("source-A", "Suite 2", True)],
)
async def test_delta_registry_guard_runs_only_for_diverged_generation(
    monkeypatch, source_predecessor, new_address, is_rejected
):
    def observed_pin(generation, dataset_id, predecessor=None):
        pin = object.__new__(preparation.PinnedTypedFHIRMembershipSource)
        object.__setattr__(pin, "capture", {"capture_sha256": generation})
        object.__setattr__(pin, "anchor", object())
        object.__setattr__(
            pin,
            "catalog_descriptor",
            {
                "coordinates": {"dataset_id": dataset_id},
                "previous_dataset_id": predecessor,
            },
        )
        return pin

    published = observed_pin("before", "source-B")
    candidate = observed_pin("after", "source-C", source_predecessor)
    monkeypatch.setattr(preparation, "is_delta_positive_catalog_descriptor", lambda _descriptor: True)

    async def graph_stage(_connection, capture, *, expected_anchor):
        assert expected_anchor in {published.anchor, candidate.anchor}
        return SimpleNamespace(document={}, relation=lambda kind: capture["capture_sha256"] + "_" + kind)

    monkeypatch.setattr(preparation, "require_typed_graph_capture", graph_stage)
    previous = [SimpleNamespace(source_pin=published)]
    pending = SimpleNamespace(source_pin=candidate)
    columns = """resource_type,resource_id,network_source_key,location_resource_id,
                 provider_system,provider_id,address_key,canonical_identity"""
    with sqlite3.connect(":memory:") as database:
        for table_name, address in (("before_pairs", "Suite 1"), ("after_pairs", new_address)):
            database.execute(f"CREATE TABLE {table_name} ({columns})")
            database.execute(
                f"INSERT INTO {table_name} VALUES (?,?,?,?,?,?,?,?)",
                ("PractitionerRole", "role-1", "network-1", "office-1", "npi", "1234567893", "address", address),
            )

        async def existing_pair_query(statement):
            return database.execute(statement).fetchone()[0]

        connection = SimpleNamespace(fetchval=AsyncMock(side_effect=existing_pair_query))
        if is_rejected:
            with pytest.raises(ValueError, match="registry_delta_predecessor_positives_lost"):
                await preparation._require_cumulative_delta_pairs(connection, pending, previous)
        else:
            await preparation._require_cumulative_delta_pairs(connection, pending, previous)
        assert connection.fetchval.await_count == int(source_predecessor != "source-B")


def _synthetic_captured_document(template, arguments):
    anchor = arguments["capture_options"].expected_anchor
    document = deepcopy(template.capture)
    schema = PREFIX + UUID(anchor.capture_id).hex
    document.update(
        capture_id=anchor.capture_id,
        observed_at=anchor.observed_at,
        schema_name=schema,
        catalog_descriptor=arguments["catalog_descriptor"],
        tables={
            kind: {"schema": schema, "name": relation["name"]} for kind, relation in template.capture["tables"].items()
        },
    )
    document.pop("capture_sha256")
    document["capture_sha256"] = digest(document)
    return document


@pytest.mark.asyncio
async def test_default_capture_streams_outside_database_transaction(monkeypatch):
    """Stream FHIR capture inputs outside capture_transaction so DB connections stay out of idle-in-tx."""
    from process import network_fhir_typed_streaming_capture as streaming_capture

    template = _recipe().source_pin
    descriptor = deepcopy(template.catalog_descriptor)
    origin = source_origin(template.capture["graph"]["origin"])
    tx_state_by_key = {"is_active": False}
    tx_active_by_step = {}

    @asynccontextmanager
    async def capture_transaction():
        tx_state_by_key["is_active"] = True
        try:
            yield SimpleNamespace(
                is_in_transaction=lambda: True,
                fetchval=AsyncMock(return_value=None),
                fetchrow=AsyncMock(return_value=None),
            )
        finally:
            tx_state_by_key["is_active"] = False

    @asynccontextmanager
    async def source_export(**_selection):
        tx_active_by_step["reviewed_origin"] = tx_state_by_key["is_active"]
        yield {"origin": origin}

    async def fake_stream(*_args, **_kwargs):
        tx_active_by_step["stream_typed_source_hyperedges"] = tx_state_by_key["is_active"]
        return ("sentinel-capture", template.capture["graph"])

    async def fake_default_capture(_export, _writer, **kwargs):
        tx_active_by_step["materialize_capture"] = tx_state_by_key["is_active"]
        assert kwargs.get("streamed") == ("sentinel-capture", template.capture["graph"])
        return _synthetic_captured_document(template, kwargs)

    monkeypatch.setattr(preparation, "completed_capture", AsyncMock(return_value=None))
    monkeypatch.setattr(streaming_capture, "stream_typed_source_hyperedges", fake_stream)
    monkeypatch.setattr(preparation, "capture_typed_source_graph", fake_default_capture)
    monkeypatch.setattr(preparation, "_DEFAULT_CAPTURE_TYPED_SOURCE_GRAPH", fake_default_capture)

    scope = PublishedFHIRCatalogBindingScope("d" * 64)
    runtime = SourceWitnessRuntime(
        source_export,
        (parse_fhir_catalog_source_profile(descriptor["native_read_profile"]),),
        "typed_owner",
        ("typed_reader",),
        catalog_bindings=scope,
    )
    recipe, is_new = await preparation._capture_or_reuse_fhir(
        capture_transaction, runtime, descriptor, "2026-11-01T00:00:00.000000+00:00", ()
    )
    assert is_new is True
    assert recipe.source_pin.capture["graph"] == template.capture["graph"]
    assert tx_active_by_step == {
        "reviewed_origin": False,
        "stream_typed_source_hyperedges": False,
        "materialize_capture": True,
    }
