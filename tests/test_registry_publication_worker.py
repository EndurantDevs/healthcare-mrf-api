# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Strict worker configuration, actual registration and owned resource cleanup."""

import asyncio
import hashlib
import json
import os
from contextlib import AsyncExitStack, asynccontextmanager
from copy import deepcopy
from dataclasses import asdict, replace
from itertools import count
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import pytest
from click.testing import CliRunner

os.environ.setdefault("HLTHPRT_REDIS_ADDRESS", "redis://localhost")

import process as process_cli
from process import registry_publication_consumer as consumer
from process import registry_publication_ptg_runtime as ptg_runtime
from process import registry_publication_worker as worker
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_fhir_membership_source import PinnedFHIRMembershipSource
from process.registry_ptg_office_membership_contract import PinnedPTGOfficeMembershipSource
from process.registry_publication_authority import RegistryPublicationAuthorityClient
from process.registry_source_recipe_store import RegistrySourceMembershipRecipe, canonical_registry_source_recipes

_ID = "01234567-89ab-4cde-8123-456789abcdef"
_PRIVATE = "synthetic-sensitive-marker"


def configuration():
    return {
        "lifecycle_dsn": "postgresql://worker_lifecycle:{synthetic-password}@db.example.test/example",
        "execution_dsn": "postgresql://worker_execution:{synthetic-password}@db.example.test:5432/example",
        "app_origin": "https://authority.example.test",
        "service_token": "example-service-token",
        "consumer": {
            "control_schema": "registry",
            "lifecycle_role": "worker_lifecycle",
            "execution_role": "worker_execution",
            "api_role": "registry_api",
            "queue_owner_role": "registry_queue_owner",
            "physical_owner_role": "registry_snapshot_owner",
            "loader_roles": [],
            "reader_roles": ["registry_reader"],
        },
    }


def _runtime_configuration(document=None):
    """Supply the real named-preparation profile for resource-orchestration fixtures."""
    config = worker.parse_registry_publication_worker_config(
        json.dumps(configuration() if document is None else document)
    )
    application_roles = set(worker._application_role_names(config))
    if config.source_witness is not None:
        application_roles.update(config.source_witness.runtime_roles)
    namespace_owner = "frozen_snapshot_owner"
    assert namespace_owner not in application_roles
    return replace(
        config,
        preparation_roles={
            "namespace_owner_role": namespace_owner,
            "publisher_role": config.consumer.execution_role,
            "application_roles": sorted(application_roles),
        },
    )


def test_optional_request_selector_preserves_existing_consumer_and_authority():
    configured = configuration()
    legacy = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert legacy.consumer.only_request_id is None
    configured["consumer"]["only_request_id"] = _ID
    original = deepcopy(configured)
    selected = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert selected == replace(legacy, consumer=replace(legacy.consumer, only_request_id=UUID(_ID)))
    assert configured == original


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        1,
        [],
        {},
        "",
        "invalid",
        str(UUID(int=0)),
        _ID.upper(),
        _ID.replace("-", ""),
        "{" + _ID + "}",
        "urn:uuid:" + _ID,
        " " + _ID,
    ],
)
def test_request_selector_refuses_noncanonical_identity_before_resources(monkeypatch, capsys, value):
    configured = configuration()
    configured["consumer"]["only_request_id"] = value
    monkeypatch.setenv(worker.CONFIG_ENV, json.dumps(configured))
    run = AsyncMock(side_effect=AssertionError("invalid request reached runtime"))
    monkeypatch.setattr(worker, "run_registry_publication_worker", run)
    assert worker.run_command() == 2
    run.assert_not_called()
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == '{"state":"error","code":"invalid_configuration"}\n'


@pytest.mark.parametrize("mode", [None, "require", "verify-full"])
def test_configuration_matches_database_roles_and_tls_without_exposing_credentials(mode):
    configured = configuration()
    if mode:
        for name in ("lifecycle_dsn", "execution_dsn"):
            configured[name] += "?ssl=" + mode
    parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
    options = worker._pool_options(parsed.execution_url, 1)
    assert options["ssl"] == (mode or "prefer") and options["port"] == 5432
    assert options["min_size"] == options["max_size"] == 1
    assert "{synthetic-password}" not in repr(parsed) and "example-service-token" not in repr(parsed)
    configured["lifecycle_dsn"] = "postgresql://worker_lifecycle@db.example.test/example" + (
        "?ssl=" + mode if mode else ""
    )
    parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert worker._pool_options(parsed.lifecycle_url, 2)["password"] == ""


@pytest.mark.parametrize(
    "damage",
    [
        "unknown",
        "missing",
        "user",
        "host",
        "port",
        "database",
        "tls",
        "option",
        "duplicate_ssl",
        "driver",
        "dsn_type",
        "roles",
        "duplicate_roles",
        "role_array",
        "origin",
        "token",
        "initial",
        "pin",
    ],
)
def test_configuration_refuses_ambiguous_or_unsafe_connection_inputs(damage):
    configured = configuration()
    dsn = configured["execution_dsn"]
    changed_by_damage = {
        "unknown": {"extra": _PRIVATE},
        "user": {"execution_dsn": configured["lifecycle_dsn"]},
        "host": {"execution_dsn": dsn.replace("db.example.test", "other.example.test")},
        "port": {"execution_dsn": dsn.replace(":5432", ":5433")},
        "database": {"execution_dsn": dsn.replace("/example", "/other")},
        "tls": {"execution_dsn": dsn + "?ssl=require"},
        "option": {"execution_dsn": dsn + "?options=-csearch_path=other"},
        "duplicate_ssl": {"execution_dsn": dsn + "?ssl=require&ssl=verify-full"},
        "driver": {"execution_dsn": "sqlite:///example"},
        "dsn_type": {"execution_dsn": True},
        "roles": {"consumer": configured["consumer"] | {"unknown": _PRIVATE}},
        "duplicate_roles": {"consumer": configured["consumer"] | {"api_role": "worker_execution"}},
        "role_array": {"consumer": configured["consumer"] | {"reader_roles": "registry_reader"}},
        "origin": {"app_origin": "https://user:password@authority.example.test/private"},
        "token": {"service_token": "token\n" + _PRIVATE},
        "initial": {"initial_address_sources": {"base_source": {}, "office_scope_store": {}}},
        "pin": {"initial_address_sources": {"base_source": {"extra": _PRIVATE}}},
    }
    if damage == "missing":
        configured.pop("service_token")
    else:
        configured.update(changed_by_damage[damage])
    with pytest.raises(ValueError, match="^registry_publication_worker_config_invalid$"):
        worker.parse_registry_publication_worker_config(json.dumps(configured))


@pytest.mark.parametrize(
    "encoded",
    ["null", "[]", "{", "NaN", "{" + '"consumer":{},' * 2 + '"x":0}', "[" * 10000 + "0" + "]" * 10000, " " * 16385],
)
def test_json_bounds_duplicate_keys_and_recursion_refuse_before_resources(encoded):
    with pytest.raises(ValueError, match="^registry_publication_worker_config_invalid$"):
        worker.parse_registry_publication_worker_config(encoded)


def test_nested_duplicate_keys_and_utf8_byte_bound():
    encoded = json.dumps(configuration()).replace(
        '"control_schema": "registry"', '"control_schema":"other","control_schema":"registry"'
    )
    with pytest.raises(ValueError):
        worker.parse_registry_publication_worker_config(encoded)
    configured = configuration()
    configured["service_token"] = "é" * 9000
    with pytest.raises(ValueError):
        worker.parse_registry_publication_worker_config(json.dumps(configured, ensure_ascii=False))


def test_initial_source_pins_are_syntax_only_and_preserve_exact_generation():
    configured = configuration()
    pin_by_field = {
        "schema_name": "retained_addresses",
        "table_name": "entity_address_unified",
        "generation_id": "retained-edition/one",
    }
    configured["initial_address_sources"] = {
        "base_source": pin_by_field,
        "npi_source": {**pin_by_field, "table_name": "npi"},
    }
    parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert parsed.initial_address_sources.base_source.generation_id == pin_by_field["generation_id"]
    assert parsed.initial_address_sources.npi_source.table_name == "npi"
    assert parsed.initial_address_sources.office_scope_store is None


@pytest.mark.parametrize("compact", [False, True, 0, 1, None, "true", {}, []])
def test_initial_compact_selection_is_explicit_and_strict(compact):
    configured = configuration()
    configured["initial_address_sources"] = {
        "base_source": {
            "schema_name": "address_example",
            "table_name": "entity_address_unified",
            "generation_id": "a" * 64,
        },
        "compact": compact,
    }
    if type(compact) is not bool:
        with pytest.raises(ValueError):
            worker.parse_registry_publication_worker_config(json.dumps(configured))
    else:
        parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
        assert parsed.initial_address_sources.compact is compact


def _configured_recipe(kind="fhir"):
    coordinates = RegistryNetworkSourceCoordinates(
        kind, "cms-npd" if kind == "fhir" else "source-example", "source_example", "dataset-one", "producer", "edition"
    )
    if kind == "fhir":
        pin = PinnedFHIRMembershipSource(
            "source_example",
            "cms-npd",
            "endpoint",
            "dataset-one",
            "a" * 64,
            "e" * 64,
            {"schema": "source_example", "name": "provider_directory_dataset_resource"},
            "medical",
            "2026-10-01",
        )
    else:
        pin = PinnedPTGOfficeMembershipSource(_ID, "example-client", "a" * 64, "b" * 64, "c" * 64, coordinates, 1, 1)
    return RegistrySourceMembershipRecipe(pin, coordinates)


@pytest.mark.parametrize("phase", ["initial_source_recipes", "replacement_source_recipes"])
@pytest.mark.parametrize("kind", ["fhir", "ptg"])
def test_configuration_decodes_closed_typed_source_recipes(phase, kind):
    recipe = _configured_recipe(kind)
    configured = configuration()
    configured["initial_address_sources"] = {
        "base_source": {"schema_name": "addresses", "table_name": "entity_address_unified", "generation_id": "a" * 64},
        phase: json.loads(canonical_registry_source_recipes((recipe,))),
    }
    parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert getattr(parsed.initial_address_sources, phase) == (recipe,)
    assert parsed.initial_address_sources.introduced_source_recipes == (recipe,)
    assert parsed.initial_address_sources.office_scope_store is None


@pytest.mark.parametrize("phase", ["initial_source_recipes", "replacement_source_recipes"])
@pytest.mark.parametrize(
    "damage",
    [
        "not_array",
        "null",
        "json_string",
        "unknown",
        "kind",
        "pin",
        "coordinates",
        "unsupported",
        "duplicate",
        "both",
    ],
)
def test_configuration_refuses_unqualified_or_cross_source_recipes(phase, damage):
    recipe = json.loads(canonical_registry_source_recipes((_configured_recipe(),)))[0]
    configured = configuration()
    sources_by_name = {
        "base_source": {"schema_name": "addresses", "table_name": "entity_address_unified", "generation_id": "a" * 64},
        phase: [recipe],
    }
    match damage:
        case "not_array":
            sources_by_name[phase] = recipe
        case "null":
            sources_by_name[phase] = None
        case "json_string":
            sources_by_name[phase] = json.dumps([recipe])
        case "unknown":
            recipe["unexpected"] = _PRIVATE
        case "kind":
            recipe["source_kind"] = "unknown"
        case "pin":
            recipe["source_pin"]["unexpected"] = _PRIVATE
        case "coordinates":
            recipe["binding_coordinates"]["dataset_id"] = "other-dataset"
        case "unsupported":
            recipe["source_pin"]["source_id"] = recipe["binding_coordinates"]["source_id"] = "other-source"
        case "duplicate":
            sources_by_name[phase].append(recipe)
        case _:
            sources_by_name[
                "replacement_source_recipes" if phase == "initial_source_recipes" else "initial_source_recipes"
            ] = [recipe]
    configured["initial_address_sources"] = sources_by_name
    with pytest.raises(ValueError, match="^registry_publication_worker_config_invalid$"):
        worker.parse_registry_publication_worker_config(json.dumps(configured))


def test_empty_recipe_arrays_preserve_legacy_address_configuration():
    configured = configuration()
    configured["initial_address_sources"] = {
        "base_source": {"schema_name": "addresses", "table_name": "entity_address_unified", "generation_id": "a" * 64}
    }
    legacy = worker.parse_registry_publication_worker_config(json.dumps(configured))
    configured["initial_address_sources"].update(initial_source_recipes=[], replacement_source_recipes=[])
    assert worker.parse_registry_publication_worker_config(json.dumps(configured)) == legacy


class AuthorityBody(httpx.AsyncByteStream):
    def __init__(self, body):
        self.body = body

    async def __aiter__(self):
        yield self.body


class Pool:
    def __init__(self, name, events, fail_close=False):
        self.name, self.events, self.fail_close = name, events, fail_close

    @asynccontextmanager
    async def acquire(self, *, timeout):
        assert timeout == 5
        yield object()

    async def close(self):
        self.events.append(self.name + " close")
        if self.fail_close:
            raise RuntimeError(_PRIVATE)

    def terminate(self):
        self.events.append(self.name + " terminate")


class Authority:
    def __init__(self, origin, token, events):
        self.events = events

    async def __aenter__(self):
        self.events.append("authority open")
        return self

    async def __aexit__(self, *details):
        self.events.append("authority close")

    async def __call__(self, **request):
        raise AssertionError("Unexpected authority request")


def resources(monkeypatch, *, second_failure=False, close_failure=False):
    events, options = [], []
    monkeypatch.setattr(worker.RegistryPublicationPTGRuntime, "qualify", AsyncMock())
    monkeypatch.setattr(
        worker, "RegistryPublicationAuthorityClient", lambda origin, token: Authority(origin, token, events)
    )

    async def create_pool(**configured):
        options.append(configured)
        name = ("lifecycle", "execution", "preparation")[len(options) - 1]
        if second_failure and len(options) == 2:
            raise RuntimeError(_PRIVATE)
        events.append(name + " open")
        return Pool(name, events, fail_close=close_failure and name == "execution")

    monkeypatch.setattr(worker.asyncpg, "create_pool", create_pool)
    return events, options


@pytest.mark.asyncio
async def test_pool_checkout_retains_effective_sql_limits():
    config = _runtime_configuration()
    calls = []

    async def verify_limits(connection):
        calls.append(connection)

    limits = SimpleNamespace(
        verify=verify_limits, connect_timeout_seconds=5, statement_timeout_ms=1000, server_settings=lambda: {}
    )
    options = worker._pool_options(config.execution_url, 1, limits)
    connection = object()
    await options["init"](connection)
    await options["setup"](connection)
    assert calls == [connection, connection]


@pytest.mark.asyncio
async def test_postclaim_sql_limit_refusal_keeps_the_same_durable_request_resumable(monkeypatch):
    from process import registry_publication_consumer as consumer

    limits = worker.RegistryPublicationSQLLimits()
    checkout_verifier = AsyncMock(wraps=limits.verify)
    checkout_numbers = count(1)

    @asynccontextmanager
    async def acquire():
        settings = asdict(limits)
        settings.pop("connect_timeout_seconds")
        settings.update(parallel_query=0, parallel_maintenance=0, replication_role="origin")
        if next(checkout_numbers) == 1:
            settings["work_mem_bytes"] = limits.work_mem_bytes * 2
        connection = SimpleNamespace(fetchrow=AsyncMock(return_value=settings))
        await checkout_verifier(connection)
        yield connection

    config = worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer
    request_by_field = {
        "request_id": UUID(_ID),
        "lease_id": UUID("11234567-89ab-4cde-8123-456789abcdef"),
        "command_json": {"operation": None},
    }
    original_request_by_field = deepcopy(request_by_field)
    claim = AsyncMock(return_value=request_by_field)
    reject = AsyncMock()
    complete = AsyncMock(return_value={"generation": 7})
    monkeypatch.setattr(consumer, "_claim", claim)
    monkeypatch.setattr(consumer, "_reject", reject)
    monkeypatch.setattr(consumer, "_ordinary_publication", complete)

    async def heartbeat(*args):
        await asyncio.Event().wait()

    monkeypatch.setattr(consumer, "_heartbeat", heartbeat)
    arguments_by_field = dict(
        lifecycle_pool=object(), execution_pool=SimpleNamespace(acquire=acquire), authorize=AsyncMock(), config=config
    )
    with pytest.raises(RuntimeError, match="registry_publication_consumer_unavailable"):
        await consumer.consume_registry_publication_once(**arguments_by_field)
    reject.assert_not_awaited()
    complete.assert_not_awaited()
    assert request_by_field == original_request_by_field and claim.await_count == 1
    assert checkout_verifier.await_count == 1
    completed_by_field = await consumer.consume_registry_publication_once(**arguments_by_field)
    assert completed_by_field == {"request_id": _ID, "state": "completed", "result": {"generation": 7}}
    assert (
        request_by_field == original_request_by_field and claim.await_count == 2 and checkout_verifier.await_count == 2
    )
    reject.assert_not_awaited()
    complete.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["initial_source_recipes", "replacement_source_recipes"])
async def test_worker_forwards_typed_recipes_without_opening_an_alternate_source_path(monkeypatch, phase):
    resources(monkeypatch)
    configured = configuration()
    recipe = _configured_recipe()
    configured["initial_address_sources"] = {
        "base_source": {"schema_name": "addresses", "table_name": "entity_address_unified", "generation_id": "a" * 64},
        phase: json.loads(canonical_registry_source_recipes((recipe,))),
    }
    parsed = _runtime_configuration(configured)

    async def consume(**arguments):
        assert arguments["initial_address_sources"] is parsed.initial_address_sources
        assert getattr(arguments["initial_address_sources"], phase) == (recipe,)
        return None

    monkeypatch.setattr(worker, "consume_registry_publication_once", consume)
    assert await worker.run_registry_publication_worker(parsed) == {"state": "no_work"}


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["idle", "completed", "error", "cancel", "close_error"])
async def test_actual_runner_owns_fixed_pools_and_cleans_every_exit(monkeypatch, outcome):
    events, options = resources(monkeypatch, close_failure=outcome == "close_error")

    async def consume(**arguments):
        assert arguments["lifecycle_pool"] is not arguments["execution_pool"]
        assert arguments["config"].execution_role == "worker_execution"
        if outcome == "error":
            raise RuntimeError(_PRIVATE)
        if outcome == "cancel":
            raise asyncio.CancelledError(_PRIVATE)
        return None if outcome == "idle" else {"request_id": _ID, "state": "completed", "result": {"private": _PRIVATE}}

    monkeypatch.setattr(worker, "consume_registry_publication_once", consume)
    config = _runtime_configuration()
    if outcome in {"error", "cancel", "close_error"}:
        with pytest.raises(asyncio.CancelledError if outcome == "cancel" else RuntimeError):
            await worker.run_registry_publication_worker(config)
    else:
        summary_by_field = await worker.run_registry_publication_worker(config)
        assert summary_by_field == (
            {"state": "no_work"} if outcome == "idle" else {"request_id": _ID, "state": "completed"}
        )
    assert [(entry["min_size"], entry["max_size"]) for entry in options] == [(1, 2), (1, 1), (1, 1)]
    expected_events = [
        "authority open",
        "lifecycle open",
        "execution open",
        "preparation open",
        "preparation close",
        "execution close",
    ]
    if outcome == "close_error":
        expected_events.append("execution terminate")
    assert events == expected_events + ["lifecycle close", "authority close"]


@pytest.mark.asyncio
async def test_second_pool_startup_failure_closes_first_and_authority(monkeypatch):
    events, _ = resources(monkeypatch, second_failure=True)
    with pytest.raises(RuntimeError):
        await worker.run_registry_publication_worker(_runtime_configuration())
    assert events == ["authority open", "lifecycle open", "lifecycle close", "authority close"]


@pytest.fixture
def named_worker_config():
    from tests.test_registry_source_witness_runtime import _document

    configured = _document()
    del configured["app_origin"], configured["service_token"]
    return _runtime_configuration(configured)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "request_id,unscoped_freeze,error",
    [
        (UUID(int=0), False, "worker_params_invalid"),
        (UUID(_ID), False, "runtime_unavailable"),
        (None, False, "worker_config_invalid"),
        (None, True, "worker_config_invalid"),
    ],
)
async def test_worker_refuses_unusable_named_configuration(
    monkeypatch, named_worker_config, request_id, unscoped_freeze, error
):
    from process import registry_membership_refresh_runtime as runtime
    from process.registry_membership_refresh_contract import RegistryMembershipRefreshUnavailable
    from tests.test_registry_source_witness_runtime import _factory

    events, _ = resources(monkeypatch)
    exported, _ = _factory(monkeypatch, events)
    load_runtime = AsyncMock(return_value=None)
    monkeypatch.setattr(runtime, "membership_refresh_worker_runtime", load_runtime)
    with pytest.raises((ValueError, RegistryMembershipRefreshUnavailable), match=error):
        await worker.run_registry_publication_worker(
            named_worker_config,
            membership_refresh_request_id=request_id,
            freeze_preparation=AsyncMock() if unscoped_freeze else None,
        )
    assert events == ([] if unscoped_freeze else ["source open", "source close"])
    assert load_runtime.await_count == (1 if request_id == UUID(_ID) else 0)
    exported.assert_not_called()


@pytest.fixture
def queued_named_worker(monkeypatch):
    from process import registry_membership_refresh_runtime as runtime
    from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
    from process.registry_imported_membership_refresh import RegistryImportedMembershipAdmission
    from process.registry_membership_refresh_execution import RegistryMembershipRefreshRuntime
    from process.registry_membership_refresh_queue import RegistryMembershipRefreshAddressProfile
    from tests.test_registry_network_import import _queued_refresh_record, observation
    from tests.test_registry_source_witness_runtime import _factory

    events, options = resources(monkeypatch)
    exported, _ = _factory(monkeypatch, events)
    observed = observation()
    request_record = _queued_refresh_record(observed, "run-one") | {"state": "running", "result_json": None}
    connection = SimpleNamespace(fetchrow=AsyncMock(return_value=request_record))
    scope = PublishedFHIRCatalogBindingScope("a" * 64, observed["accepted_sources"][0]["capture_generation"])

    @asynccontextmanager
    async def acquire(pool, *, timeout):
        assert pool.name == "lifecycle" and timeout == 5
        yield connection

    async def build_runtime(config, _stack, *, request_id):
        installed = config.initial_address_sources.source_witness_runtime
        assert request_id == request_record["request_id"] and installed.source_export is exported
        return RegistryMembershipRefreshRuntime(
            RegistryImportedMembershipAdmission(),
            RegistryMembershipRefreshAddressProfile("address_source", config.consumer.reader_roles),
            AsyncMock(),
            AsyncMock(),
            source_witness_runtime=replace(installed, catalog_bindings=scope),
        )

    monkeypatch.setattr(Pool, "acquire", acquire)
    monkeypatch.setattr(runtime, "membership_refresh_worker_runtime", build_runtime)
    return SimpleNamespace(
        events=events, options=options, connection=connection, record=request_record, scope=scope, export=exported
    )


@pytest.mark.asyncio
async def test_named_worker_recovers_exact_queued_request(monkeypatch, named_worker_config, queued_named_worker):
    case = queued_named_worker
    request_id = case.record["request_id"]
    freeze_preparation = AsyncMock()
    configure = AsyncMock(wraps=worker._configured_worker_runtime)
    summary_by_field = {"request_id": str(request_id), "state": "completed"}
    consume = AsyncMock(side_effect=[OSError("worker interrupted"), {**summary_by_field, "result": {}}])
    monkeypatch.setattr(worker, "consume_registry_publication_once", consume)
    monkeypatch.setattr(worker, "_configured_worker_runtime", configure)

    async def start():
        return await worker.run_registry_publication_worker(
            named_worker_config, membership_refresh_request_id=request_id, freeze_preparation=freeze_preparation
        )

    expected_events = (
        ["source open"] * 4
        + [
            "lifecycle open",
            "execution open",
            "preparation open",
            "preparation close",
            "execution close",
            "lifecycle close",
        ]
        + ["source close"] * 4
    )
    with pytest.raises(OSError, match="worker interrupted"):
        await start()
    assert case.events == expected_events
    case.options.clear()
    assert await start() == summary_by_field
    assert case.events == expected_events * 2
    assert case.connection.fetchrow.await_count == configure.await_count == consume.await_count == 2
    assert all(call.args[1:] == (request_id,) for call in case.connection.fetchrow.await_args_list)
    assert all(call.kwargs["freeze_preparation"] is freeze_preparation for call in configure.await_args_list)
    for call in consume.await_args_list:
        selected = call.kwargs["config"]
        source_runtime = call.kwargs["initial_address_sources"].source_witness_runtime
        assert selected.only_request_id == request_id and selected.membership_refresh_only is True
        assert source_runtime.catalog_bindings == case.scope and source_runtime.source_export is case.export
        assert call.kwargs["authorize"] is selected.membership_refresh_runtime.authorize
    assert named_worker_config.consumer.only_request_id is None
    assert named_worker_config.initial_address_sources.source_witness_runtime is None


@pytest.mark.asyncio
async def test_runner_uses_real_authority_transport_without_returning_private_receipt(monkeypatch):
    events, _ = resources(monkeypatch)
    actor_by_name = {"kind": "platform_admin", "user_id": str(UUID(_ID)), "client_id": "system"}
    selected_records = [{"record_kind": "network", "record_id": 42, "revision": 1}]

    def handle(request):
        assert request.url.path == "/internal/v1/registry/publication/authorize"
        digest = hashlib.sha256(
            json.dumps(selected_records, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        return httpx.Response(
            200,
            headers={"cache-control": "private, no-store", "content-type": "application/json"},
            stream=AuthorityBody(
                json.dumps(
                    {"authorized": True, "actor": actor_by_name, "selection_sha256": digest, "policy_revision": 1}
                ).encode()
            ),
        )

    monkeypatch.setattr(
        worker,
        "RegistryPublicationAuthorityClient",
        lambda origin, token: RegistryPublicationAuthorityClient(origin, token, transport=httpx.MockTransport(handle)),
    )

    async def consume(**arguments):
        receipt = await arguments["authorize"](
            session_token_sha256="a" * 64, actor=actor_by_name, selection=selected_records
        )
        assert receipt["authorized"] is True
        return {"request_id": _ID, "state": "completed", "result": {"private": _PRIVATE}}

    monkeypatch.setattr(worker, "consume_registry_publication_once", consume)
    summary_by_name = await worker.run_registry_publication_worker(_runtime_configuration())
    assert summary_by_name == {"request_id": _ID, "state": "completed"} and _PRIVATE not in json.dumps(summary_by_name)
    assert events == [
        "lifecycle open",
        "execution open",
        "preparation open",
        "preparation close",
        "execution close",
        "lifecycle close",
    ]


@pytest.mark.parametrize(
    "failure,code,status",
    [("invalid", "invalid_configuration", 2), ("runtime", "worker_failed", 1), ("cancel", "canceled", 130)],
)
def test_command_errors_never_echo_configuration_or_exception(monkeypatch, capsys, failure, code, status):
    monkeypatch.setenv(worker.CONFIG_ENV, _PRIVATE if failure == "invalid" else json.dumps(configuration()))

    async def run(_config):
        if failure == "cancel":
            raise asyncio.CancelledError(_PRIVATE)
        raise RuntimeError(_PRIVATE)

    monkeypatch.setattr(worker, "run_registry_publication_worker", run)
    assert worker.run_command() == status
    captured = capsys.readouterr()
    reported = json.loads(captured.err)
    causes = reported.pop("causes", None)
    assert captured.out == "" and _PRIVATE not in captured.err
    assert reported == {"state": "error", "code": code}
    if failure == "runtime":
        assert causes[0].pop("where").startswith("test_registry_publication_worker.py:")
        assert causes == [{"class": "RuntimeError"}]
    else:
        assert causes is None


def test_command_failure_names_constant_codes_through_the_suppressed_chain(monkeypatch, capsys):
    import asyncpg

    monkeypatch.setenv(worker.CONFIG_ENV, json.dumps(configuration()))
    secret = "a" * 64

    async def run(_config):
        try:
            try:
                try:
                    raise asyncpg.exceptions.QueryCanceledError(_PRIVATE)
                except asyncpg.PostgresError:
                    raise KeyError("registry_lookup_key") from None
            except KeyError:
                raise TimeoutError(secret) from None
        except TimeoutError:
            raise RuntimeError("registry_publication_consumer_unavailable") from None

    monkeypatch.setattr(worker, "run_registry_publication_worker", run)
    assert worker.run_command() == 1
    captured = capsys.readouterr()
    assert captured.out == "" and _PRIVATE not in captured.err and secret not in captured.err
    reported = json.loads(captured.err)
    assert reported["code"] == "worker_failed"
    locations = [cause.pop("where") for cause in reported["causes"]]
    assert reported["causes"] == [
        {"class": "RuntimeError", "code": "registry_publication_consumer_unavailable"},
        {"class": "TimeoutError"},
        {"class": "KeyError"},
        {"class": "QueryCanceledError", "sqlstate": "57014"},
    ]
    assert all(location.startswith("test_registry_publication_worker.py:") for location in locations)


def test_actual_process_group_registration_and_argument_redaction(monkeypatch):
    calls = []
    monkeypatch.setattr(worker, "run_command", lambda: calls.append(True) or 0)
    assert (
        process_cli.process_group.commands["registry-publication-worker"] is worker.registry_publication_worker_command
    )
    result = CliRunner().invoke(process_cli.process_group, ["registry-publication-worker"])
    assert result.exit_code == 0 and calls == [True]
    result = CliRunner().invoke(process_cli.process_group, ["registry-publication-worker", "--credential=" + _PRIVATE])
    assert result.exit_code == 2 and _PRIVATE not in result.output and "invalid_arguments" in result.output
    assert calls == [True]


@pytest.mark.parametrize(
    "dsn",
    ["not-a-url-" + _PRIVATE, "postgresql://worker_execution:{synthetic-password}@db.example.test:invalid/example"],
)
def test_malformed_dsn_errors_are_redacted(dsn):
    configured = configuration()
    configured["execution_dsn"] = dsn
    with pytest.raises(ValueError, match="^registry_publication_worker_config_invalid$"):
        worker.parse_registry_publication_worker_config(json.dumps(configured))


@pytest.mark.parametrize(
    "bad_result",
    [
        {"request_id": "private", "state": "completed", "result": {}},
        {"request_id": _ID, "state": "unknown", "result": _PRIVATE},
        {"request_id": _ID, "state": "completed", "result": {}, "private": _PRIVATE},
    ],
)
def test_unknown_consumer_metadata_is_not_printed(bad_result):
    with pytest.raises(ValueError):
        worker._summary(bad_result)


def ptg_configuration():
    configured = configuration()
    configured["ptg"] = {
        "owner_role": "registry_queue_owner",
        "approval_role": "registry_scope_approver",
        "read_limits": {"maximum_bytes": 1048576, "maximum_pages": 32, "maximum_coordinates": 100},
    }
    return configured


@pytest.mark.parametrize(
    "damage", [None, "null", "unknown", "missing", "role", "same_role", "limits", "bound", "runtime"]
)
def test_ptg_configuration_is_closed_bounded_and_cannot_supply_runtime(damage):
    configured = ptg_configuration()
    if damage == "null":
        configured["ptg"] = None
    if damage == "unknown":
        configured["ptg"]["dsn"] = _PRIVATE
    if damage == "missing":
        configured["ptg"].pop("approval_role")
    if damage == "role":
        configured["ptg"]["owner_role"] = "invalid role"
    if damage == "same_role":
        configured["ptg"]["approval_role"] = configured["ptg"]["owner_role"]
    if damage == "limits":
        configured["ptg"]["read_limits"]["extra"] = 1
    if damage == "bound":
        configured["ptg"]["read_limits"]["maximum_bytes"] = True
    if damage == "runtime":
        configured["consumer"]["composition_runtime"] = {}
    if damage is not None:
        with pytest.raises(ValueError, match="registry_publication_worker_config_invalid"):
            worker.parse_registry_publication_worker_config(json.dumps(configured))
    else:
        parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
        assert parsed.consumer.composition_runtime is None
        assert parsed.ptg.store.control_schema == parsed.consumer.control_schema
        assert parsed.ptg.read_budget.maximum_bytes == 1048576


def _observe_ptg_engine(monkeypatch, config, events, login_value):
    """Inspect actual driver arguments while observing the owned engine lifetime."""
    from sqlalchemy.ext.asyncio import AsyncEngine

    original_create, original_dispose = worker.create_async_engine, AsyncEngine.dispose
    engines = []

    def create(url, **arguments):
        assert url == config.execution_url
        assert arguments == {
            "connect_args": {
                "password": login_value or "",
                "timeout": config.sql_limits.connect_timeout_seconds,
                "command_timeout": config.sql_limits.statement_timeout_ms / 1000
                + config.sql_limits.connect_timeout_seconds,
                "server_settings": config.sql_limits.server_settings(),
            },
            "pool_timeout": config.sql_limits.connect_timeout_seconds,
            "pool_size": 1,
            "max_overflow": 0,
            "hide_parameters": True,
        }
        engine = original_create(url, **arguments)
        assert (engine.dialect.create_connect_args(engine.url)[1] | arguments["connect_args"])["password"] == (
            login_value or ""
        )
        engines.append(engine)
        events.append("sqlalchemy open")
        return engine

    async def dispose(engine, *arguments, **keywords):
        events.append("sqlalchemy close")
        await original_dispose(engine, *arguments, **keywords)

    monkeypatch.setattr(worker, "create_async_engine", create)
    monkeypatch.setattr(AsyncEngine, "dispose", dispose)
    return engines


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["idle", "error", "cancel"])
@pytest.mark.parametrize("login_value", [None, "configured-password"])
async def test_ptg_assembly_uses_execution_url_and_disposes_genuine_single_engine(monkeypatch, outcome, login_value):
    """Keep explicit credentials and close the genuine engine for every terminal outcome."""
    from process.registry_publication_ptg_runtime import RegistryPublicationPTGRuntime

    events, options = resources(monkeypatch)
    configured = ptg_configuration()
    configured["execution_dsn"] = (
        "postgresql://worker_execution" + (":" + login_value if login_value else "") + "@db.example.test:5432/example"
    )
    config = _runtime_configuration(configured)
    monkeypatch.setenv("PGPASSWORD", "unrelated-ambient-password")

    engines = _observe_ptg_engine(monkeypatch, config, events, login_value)

    async def consume(**arguments):
        runtime = arguments["config"].composition_runtime
        assert type(runtime) is RegistryPublicationPTGRuntime
        assert runtime.sessions.kw["bind"] is engines[0]
        assert runtime.sessions.kw["bind"].pool.size() == 1 and runtime.sessions.kw["bind"].pool._max_overflow == 0
        if outcome == "error":
            raise RuntimeError(_PRIVATE)
        if outcome == "cancel":
            raise asyncio.CancelledError
        return None

    monkeypatch.setattr(worker, "consume_registry_publication_once", consume)
    if outcome == "idle":
        assert await worker.run_registry_publication_worker(config) == {"state": "no_work"}
    else:
        with pytest.raises(asyncio.CancelledError if outcome == "cancel" else RuntimeError):
            await worker.run_registry_publication_worker(config)
    assert [(entry["min_size"], entry["max_size"]) for entry in options] == [(1, 2), (1, 1), (1, 1)]
    assert events == [
        "authority open",
        "lifecycle open",
        "execution open",
        "sqlalchemy open",
        "preparation open",
        "preparation close",
        "sqlalchemy close",
        "execution close",
        "lifecycle close",
        "authority close",
    ]


@pytest.mark.parametrize("seconds", [None, 1, 3600, 86400])
def test_operation_deadline_preserves_config_and_positional_contract(seconds):
    configured = configuration()
    legacy = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert legacy.operation_seconds == 3600
    positional = worker.RegistryPublicationWorkerConfig(
        legacy.lifecycle_url,
        legacy.execution_url,
        legacy.app_origin,
        legacy.service_token,
        legacy.consumer,
        legacy.initial_address_sources,
        legacy.ptg,
    )
    assert positional.operation_seconds == 3600
    configured["operation_seconds"] = seconds
    parsed = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert parsed.operation_seconds == seconds


@pytest.mark.parametrize("seconds", [True, False, "1", 1.0, 0, -1, 86401])
def test_operation_deadline_rejects_invalid_direct_and_json_config(monkeypatch, seconds):
    config = worker.parse_registry_publication_worker_config(json.dumps(configuration()))
    from dataclasses import replace

    pools = AsyncMock(side_effect=AssertionError("invalid deadline must not open resources"))
    monkeypatch.setattr(worker.asyncpg, "create_pool", pools)
    with pytest.raises(ValueError, match="registry_publication_worker_config_invalid"):
        replace(config, operation_seconds=seconds)
    configured = configuration()
    configured["operation_seconds"] = seconds
    with pytest.raises(ValueError, match="registry_publication_worker_config_invalid"):
        worker.parse_registry_publication_worker_config(json.dumps(configured))
    pools.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [1, None])
async def test_operation_timeout_drains_before_owned_pool_and_ptg_cleanup(monkeypatch, seconds):
    events, options = resources(monkeypatch)
    configured = ptg_configuration()
    configured["operation_seconds"] = seconds
    config = _runtime_configuration(configured)
    _observe_ptg_engine(monkeypatch, config, events, "{synthetic-password}")
    completed = asyncio.Event()
    started = asyncio.Event()

    async def consume(**arguments):
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            events.append("work drain")
            await asyncio.sleep(0.02)
            completed.set()
            events.append("work drained")

    monkeypatch.setattr(worker, "consume_registry_publication_once", consume)
    pending = asyncio.create_task(worker.run_registry_publication_worker(config))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        if seconds is None:
            pending.cancel()
        with pytest.raises(asyncio.CancelledError if seconds is None else TimeoutError):
            await pending
    finally:
        if not pending.done():
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
    assert completed.is_set()
    assert events == [
        "authority open",
        "lifecycle open",
        "execution open",
        "sqlalchemy open",
        "preparation open",
        "work drain",
        "work drained",
        "preparation close",
        "sqlalchemy close",
        "execution close",
        "lifecycle close",
        "authority close",
    ]
    assert [(entry["min_size"], entry["max_size"]) for entry in options] == [(1, 2), (1, 1), (1, 1)]


@pytest.mark.parametrize("field", list(asdict(worker.RegistryPublicationSQLLimits())))
@pytest.mark.parametrize("value", [True, False, None, "5", 1.5, 0, -1, 2**63])
def test_closed_sql_limits_reject_invalid_values_before_resources(field, value):
    configured = configuration()
    configured["sql_limits"] = asdict(worker.RegistryPublicationSQLLimits()) | {field: value}
    with pytest.raises(ValueError, match="registry_publication_worker_config_invalid"):
        worker.parse_registry_publication_worker_config(json.dumps(configured))
    with pytest.raises(ValueError, match="registry_publication_worker_sql_limits_invalid"):
        worker.RegistryPublicationSQLLimits(**configured["sql_limits"])


@pytest.mark.parametrize("value", [None, [], {}, {"work_mem": "16MB"}, {"jit": "off"}])
def test_closed_sql_limits_reject_partial_or_arbitrary_guc_blocks(value):
    configured = configuration()
    configured["sql_limits"] = value
    with pytest.raises(ValueError):
        worker.parse_registry_publication_worker_config(json.dumps(configured))


def test_sql_limits_default_explicit_and_eight_positional_compatibility():
    default = worker.parse_registry_publication_worker_config(json.dumps(configuration()))
    positional = worker.RegistryPublicationWorkerConfig(
        default.lifecycle_url,
        default.execution_url,
        default.app_origin,
        default.service_token,
        default.consumer,
        default.initial_address_sources,
        default.ptg,
        default.operation_seconds,
    )
    assert positional.sql_limits == default.sql_limits
    configured = configuration()
    configured["sql_limits"] = asdict(replace(default.sql_limits, statement_timeout_ms=1000))
    explicit = worker.parse_registry_publication_worker_config(json.dumps(configured))
    assert explicit.sql_limits.statement_timeout_ms == 1000
    options = worker._pool_options(explicit.execution_url, 1, explicit.sql_limits)
    assert options["server_settings"] == explicit.sql_limits.server_settings()
    assert options["server_settings"]["jit"] == "off"
    assert "temp_file_limit" not in options["server_settings"]
    assert options["timeout"] == 5 and options["command_timeout"] == 6
    assert options["init"] == explicit.sql_limits.verify
    assert options["setup"] == explicit.sql_limits.verify
    with pytest.raises(ValueError):
        replace(default, sql_limits=asdict(default.sql_limits))


@pytest.mark.parametrize(
    "field",
    [
        "work_mem_bytes",
        "maintenance_work_mem_bytes",
        "temp_file_limit_bytes",
        "statement_timeout_ms",
        "lock_timeout_ms",
        "parallel_query",
        "parallel_maintenance",
    ],
)
@pytest.mark.parametrize("value", [-1, 0, 2**63])
async def test_sql_limits_verify_actual_effective_values(field, value):
    limits = worker.RegistryPublicationSQLLimits()
    values = asdict(limits)
    values.pop("connect_timeout_seconds")
    values.update(parallel_query=0, parallel_maintenance=0, replication_role="origin")
    values[field] = value
    connection = SimpleNamespace(fetchrow=AsyncMock(return_value=values))
    if field in {"parallel_query", "parallel_maintenance"} and value == 0:
        await limits.verify(connection)
    else:
        with pytest.raises(RuntimeError, match="registry_publication_worker_sql_limits_unavailable"):
            await limits.verify(connection)


async def test_bounded_pool_preserves_explicit_stricter_checkout():
    pool = SimpleNamespace(acquire=lambda **kwargs: kwargs)
    bounded = worker._BoundedPool(pool, 5)
    assert bounded.acquire() == dict(timeout=5)
    assert bounded.acquire(timeout=2) == dict(timeout=2)
    assert bounded.acquire(timeout=30) == dict(timeout=5)


class _CandidateSealConnection:
    def __init__(self, candidate=None):
        self.active = False
        self.candidate = candidate
        self.transaction_options = []
        self.active_options = None
        self.executed_sql = []

    def is_in_transaction(self):
        return self.active

    @asynccontextmanager
    async def transaction(self, **options):
        assert not self.active
        self.transaction_options.append(dict(options))
        self.active_options = dict(options)
        self.active = True
        try:
            yield self
        finally:
            self.active = False
            self.active_options = None

    async def execute(self, sql):
        assert self.active and sql.startswith("SELECT set_config(")
        self.executed_sql.append(sql)
        return "SELECT 2"

    async def fetchrow(self, *args):
        return self.candidate


def _queued_publication_phases(monkeypatch, outcome):
    """Install the phase assertions used by queued custody success and refusal cases."""
    from process import registry_publication_execution as execution

    events = []
    connection = _CandidateSealConnection({"approved_custom_revision": 2, "expected_head": 1})
    request_by_name = {
        "request_id": UUID(_ID),
        "request_sha256": "a" * 64,
        "command_json": {"expected_serving_generation": 1},
    }
    request_versions = [request_by_name] * 3
    if outcome == "lease":
        # The third read locks the request inside the final transaction.
        request_versions[-1] = {**request_by_name, "request_sha256": "b" * 64}
    requests = AsyncMock(side_effect=request_versions)
    monkeypatch.setattr(execution, "_request", requests)

    async def prepare(*args, **kwargs):
        assert not connection.active
        events.append("prepared")

    monkeypatch.setattr(execution, "prepare_network_candidate", prepare)

    async def authorize(*args):
        # One read precedes the seal; two follow the request and control locks inside the final transaction.
        events.append("authorized_locked" if connection.active else "authorized")
        if outcome == "revoked" and connection.active:
            raise ValueError("authority_revoked")
        return 3

    monkeypatch.setattr(execution, "_fresh_authority", authorize)

    async def seal(target):
        assert not connection.active and events == ["prepared", "authorized"]
        events.append("sealed")
        if outcome == "failure":
            raise ValueError("custody_changed")
        if outcome == "cancel":
            raise asyncio.CancelledError

    monkeypatch.setattr(execution, "_lock_publication_controls", AsyncMock())
    monkeypatch.setattr(execution, "_locked_candidate", AsyncMock())
    monkeypatch.setattr(execution, "_approval", AsyncMock(return_value={"approved_revision": 2}))
    monkeypatch.setattr(execution, "_source_selection_counts", lambda row: {})

    async def publish(*args, **kwargs):
        assert connection.active
        locked_events = ["authorized_locked", "authorized_locked"]
        seal_events = [] if outcome == "legacy" else ["sealed"]
        assert events == ["prepared", "authorized", *seal_events, *locked_events]
        return {"generation_id": 2}

    publisher = AsyncMock(side_effect=publish)
    finish = AsyncMock()
    monkeypatch.setattr(execution, "publish_network_candidate", publisher)
    monkeypatch.setattr(execution, "finish_registry_publication_request", finish)
    return connection, publisher, finish, seal


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["legacy", "complete", "failure", "cancel", "lease", "revoked"])
async def test_queued_publication_seals_after_commit_and_authority_before_atomic_finish(monkeypatch, outcome):
    from process import registry_publication_execution as execution

    connection, publisher, finish, seal = _queued_publication_phases(monkeypatch, outcome)
    operation = execution.complete_queued_registry_publication(
        connection,
        UUID(_ID),
        UUID(int=2),
        SimpleNamespace(candidate_id=_ID),
        object(),
        authorize=object(),
        writer_context=replace(
            worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer,
            control_schema="control",
        ),
        seal_candidate=None if outcome == "legacy" else seal,
    )
    if outcome in {"legacy", "complete"}:
        assert (await operation)["serving_generation"] == 2
        assert publisher.await_count == finish.await_count == 1
    else:
        with pytest.raises(asyncio.CancelledError if outcome == "cancel" else ValueError):
            await operation
        publisher.assert_not_awaited()
        finish.assert_not_awaited()
    assert not connection.active


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [False, True])
async def test_source_rollback_seals_before_review_hash_without_modifying_validation(monkeypatch, failure):
    from process import registry_publication_execution as execution

    connection = _CandidateSealConnection()
    events = []
    copy_target, address = object(), object()
    request_by_name = {"request_id": UUID(_ID)}
    command = SimpleNamespace(expected_approved_revision=2, expected_serving_generation=1)
    monkeypatch.setattr(execution, "_request", AsyncMock(return_value=request_by_name))
    monkeypatch.setattr(execution, "_fresh_retained_operation_authority", AsyncMock(return_value=command))
    monkeypatch.setattr(execution, "_source_rollback_pins", AsyncMock(return_value=(object(), object())))
    monkeypatch.setattr(execution, "_source_rollback_address_sources", AsyncMock(return_value=object()))
    monkeypatch.setattr(
        execution, "compose_registry_membership_candidate", AsyncMock(return_value=(copy_target, address))
    )

    async def prepare(*args, **kwargs):
        assert not connection.active
        events.append("prepared")

    monkeypatch.setattr(execution, "prepare_network_candidate", prepare)

    async def seal(actual):
        assert actual is copy_target and not connection.active and events == ["prepared"]
        events.append("sealed")
        if failure:
            raise ValueError("custody_changed")

    async def preview(*args):
        assert connection.active and events == ["prepared", "sealed"]
        return {"candidate_sha256": "c" * 64}

    previewer = AsyncMock(side_effect=preview)
    finish = AsyncMock(return_value={"state": "completed"})
    monkeypatch.setattr(execution, "_source_rollback_preview_result", previewer)
    monkeypatch.setattr(execution, "_finish_source_rollback_preview", finish)
    operation = execution.complete_queued_registry_source_rollback_preview(
        connection,
        UUID(_ID),
        UUID(int=2),
        authorize=object(),
        writer_roles={},
        control_schema="control",
        seal_candidate=seal,
    )
    if failure:
        with pytest.raises(ValueError, match="custody_changed"):
            await operation
        previewer.assert_not_awaited()
        finish.assert_not_awaited()
    else:
        assert await operation == {"state": "completed"}


def _rollback_data_boundary(monkeypatch):
    from process import registry_publication_execution as execution
    from tests.test_named_network_preparation import TARGET, candidate, completed_validation

    candidate_by_field = candidate() | {
        "expected_head": 1,
        "approved_custom_revision": 2,
        "source_recipes_json": [],
    }
    candidate_by_field["validation_json"] = {
        **candidate_by_field["validation_json"],
        "final_validation": completed_validation(),
    }
    monkeypatch.setattr(execution, "_locked_candidate", AsyncMock(return_value=candidate_by_field))
    monkeypatch.setattr(
        execution,
        "_publication_readiness",
        lambda selected: ({"candidate_id": selected["candidate_id"]}, None, {"index_definition_sha256": "b" * 64}),
    )
    monkeypatch.setattr(execution, "_catalog_readiness", AsyncMock())
    indexes = AsyncMock(return_value="b" * 64)
    monkeypatch.setattr(execution, "_index_digest", indexes)
    return execution, TARGET, candidate_by_field, indexes


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", ["source_generation", "accounting"])
async def test_rollback_hash_binds_complete_logical_data_without_changing_validation(monkeypatch, changed):
    execution, target, candidate, indexes = _rollback_data_boundary(monkeypatch)
    command = SimpleNamespace(expected_serving_generation=1, expected_approved_revision=2)
    validation = candidate["validation_json"]
    before = deepcopy(candidate)
    actual, first = await execution._verified_source_rollback_candidate(object(), target, command, {}, "control")
    assert actual["validation_json"] is validation and candidate == before
    if changed == "source_generation":
        candidate["source_generations"] = {"edition": "another-edition"}
        validation["final_validation"]["source_generations"] = dict(candidate["source_generations"])
    else:
        validation["raw_rows"] += 1
        validation["final_validation"]["counts"] = {
            **validation["final_validation"]["counts"],
            "raw_rows": validation["raw_rows"],
        }
    changed_candidate = deepcopy(candidate)
    _, second = await execution._verified_source_rollback_candidate(object(), target, command, {}, "control")
    assert first != second and candidate == changed_candidate
    assert indexes.await_count == execution._catalog_readiness.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", ["missing", "candidate", "generation", "accounting", "index"])
async def test_rollback_refuses_incomplete_data_or_changed_serving_indexes(monkeypatch, changed):
    execution, target, candidate, indexes = _rollback_data_boundary(monkeypatch)
    command = SimpleNamespace(expected_serving_generation=1, expected_approved_revision=2)
    validation = candidate["validation_json"]["final_validation"]
    if changed == "missing":
        candidate["validation_json"].pop("final_validation")
    elif changed == "candidate":
        validation["candidate_id"] = str(UUID(int=99))
    elif changed == "generation":
        validation["source_generations"] = {"edition": "another-edition"}
    elif changed == "accounting":
        validation["counts"] = {**validation["counts"], "raw_rows": 1}
    else:
        indexes.return_value = "c" * 64
    before = deepcopy(candidate)
    with pytest.raises(ValueError):
        await execution._verified_source_rollback_candidate(object(), target, command, {}, "control")
    assert candidate == before
    assert indexes.await_count == int(changed == "index")


def test_publication_custody_callback_is_runtime_only():
    configured = configuration()
    configured["consumer"]["seal_candidate"] = {}
    with pytest.raises(ValueError, match="registry_publication_worker_config_invalid"):
        worker.parse_registry_publication_worker_config(json.dumps(configured))
    cfg = worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer
    callback = AsyncMock()
    assert replace(cfg, seal_candidate=callback).seal_candidate is callback
    assert "AsyncMock" not in repr(replace(cfg, seal_candidate=callback))
    with pytest.raises(ValueError):
        replace(cfg, seal_candidate={})


@pytest.fixture
def rollback_preview_result():
    return {
        "operation": "prepare_source_rollback",
        "candidate_id": _ID,
        "source_generation_id": 3,
        "expected_serving_generation": 4,
        "approved_custom_revision": 2,
        "candidate_sha256": "c" * 64,
        "additions": 0,
        "removals": 0,
        "unresolved_rows": 0,
        "source_selection": {"mapped_rows": 0, "omitted_rows": 0},
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, error_code, manifest_reads",
    [
        (None, None, 2),
        ("request", "registry_queue_request_changed", 0),
        ("revision", "registry_source_rollback_revision_conflict", 0),
        ("retained", "registry_source_rollback_manifest_changed", 1),
        ("serving", "registry_source_rollback_manifest_changed", 2),
        ("candidate", "registry_source_rollback_candidate_changed", 2),
    ],
)
async def test_source_rollback_preview_refuses_changes_under_request_lock(
    monkeypatch, rollback_preview_result, change, error_code, manifest_reads
):
    """Bind preview completion to the request lease, current controls and reviewed data."""
    from process import registry_publication_execution as execution

    connection = _CandidateSealConnection()
    lease = UUID(int=2)
    request_by_name = {"request_id": UUID(_ID), "request_sha256": "a" * 64}
    locked = {**request_by_name, "request_sha256": "b" * 64} if change == "request" else request_by_name
    command = SimpleNamespace(target_generation=3, expected_approved_revision=2, expected_serving_generation=4)
    retained = SimpleNamespace(generation_id=3, schema_name="retained_snapshot")
    serving = SimpleNamespace(generation_id=4, schema_name="serving_snapshot")
    request = AsyncMock(return_value=locked)
    authority = AsyncMock(return_value=command)
    controls = AsyncMock(return_value=(3, 4) if change == "revision" else (2, 4))
    manifests = AsyncMock(
        side_effect=[
            SimpleNamespace(generation_id=3, schema_name="another_snapshot") if change == "retained" else retained,
            SimpleNamespace(generation_id=4, schema_name="another_snapshot") if change == "serving" else serving,
        ]
    )
    verifier = AsyncMock(return_value=({}, ("d" if change == "candidate" else "c") * 64))

    async def complete(*_args, **_kwargs):
        assert connection.active and connection.active_options.get("isolation") == "repeatable_read"
        assert authority.await_count == 2

    finish = AsyncMock(side_effect=complete)
    monkeypatch.setattr(execution, "_request", request)
    monkeypatch.setattr(execution, "_fresh_retained_operation_authority", authority)
    monkeypatch.setattr(execution, "_lock_publication_controls", controls)
    monkeypatch.setattr(execution, "_source_rollback_manifest", manifests)
    monkeypatch.setattr(execution, "_verified_source_rollback_candidate", verifier)
    monkeypatch.setattr(execution, "finish_registry_publication_request", finish)
    operation = execution._finish_source_rollback_preview(
        connection,
        request_by_name,
        lease,
        SimpleNamespace(candidate_id=_ID),
        (retained, serving, rollback_preview_result),
        authorize=object(),
        writer_roles={},
        control_schema="control",
    )
    if error_code:
        expected_error = execution.RegistryApprovalConflict if change in {"request", "revision"} else ValueError
        with pytest.raises(expected_error, match=f"^{error_code}$"):
            await operation
        finish.assert_not_awaited()
    else:
        assert await operation is rollback_preview_result
        finish.assert_awaited_once_with(
            connection, UUID(_ID), lease, state="completed", result=rollback_preview_result, control_schema="control"
        )
    request.assert_awaited_once_with(connection, UUID(_ID), lease, '"control"', lock=True)
    assert manifests.await_count == manifest_reads
    assert verifier.await_count == int(change in {None, "candidate"})
    assert connection.transaction_options == [{"isolation": "repeatable_read"}]
    assert not connection.active


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, is_compact_upgrade, error_code",
    [
        (None, False, None),
        ("missing_metadata", False, None),
        ("missing_metadata", True, "registry_publication_compact_bootstrap_required"),
        (None, True, "registry_publication_compact_bootstrap_required"),
        ("address", False, "registry_source_rollback_address_changed"),
        ("manifest", False, "registry_source_rollback_manifest_changed"),
    ],
)
async def test_source_rollback_recovers_only_the_retained_address_inputs(
    monkeypatch, change, is_compact_upgrade, error_code
):
    from process import registry_publication_execution as execution
    from process.network_address_projection import PinnedAddressSource
    from tests.test_registry_ptg_address_carry import _artifact, _mint

    npi = PinnedAddressSource("npi_fixture", "npi", "retained_edition")
    receipt = _mint(replace(_artifact(), npi_source=npi))
    address_pin = receipt.address_source
    if change == "address":
        address_pin = replace(address_pin, generation_id="a" * 64)
    pin = SimpleNamespace(
        schema_name="retained_snapshot",
        manifest_sha256="b" * 64,
        generation_id=3,
        candidate_id=_ID,
        compact_layout=None,
    )
    candidate_by_name = {"validation_json": {"address_source": asdict(address_pin)}}
    connection = _CandidateSealConnection()
    connection.fetchrow = AsyncMock(return_value=candidate_by_name)
    connection.fetchval = AsyncMock(
        return_value=None if change == "missing_metadata" else json.dumps(receipt.as_dict())
    )
    observed = SimpleNamespace(**{**vars(pin), "manifest_sha256": "c" * 64}) if change == "manifest" else pin
    monkeypatch.setattr(execution, "_source_rollback_manifest", AsyncMock(return_value=observed))
    monkeypatch.setattr(execution, "_publication_readiness", lambda candidate: None)

    async def verify_snapshot(actual, captured):
        assert actual.active_options == {"isolation": "repeatable_read", "readonly": True}
        assert captured == receipt

    verifier = AsyncMock(side_effect=verify_snapshot)
    monkeypatch.setattr(execution, "verify_retained_custom_address_source", verifier)
    operation = execution._source_rollback_address_sources(
        connection, pin, "control", compact_upgrade=is_compact_upgrade
    )
    if error_code:
        with pytest.raises(ValueError, match=f"^{error_code}$"):
            await operation
        verifier.assert_not_awaited()
    else:
        retained_inputs = await operation
        assert retained_inputs.base_source == PinnedAddressSource(
            pin.schema_name, "entity_address_unified", pin.manifest_sha256
        )
        assert retained_inputs.npi_source == (None if change == "missing_metadata" else npi)
        assert retained_inputs.compact is False
        assert verifier.await_count == int(change != "missing_metadata")
    if change == "manifest":
        connection.fetchrow.assert_not_awaited()
        connection.fetchval.assert_not_awaited()
    else:
        assert connection.fetchrow.await_args.args[1] == UUID(_ID)
        assert connection.fetchval.await_args.args[1] == address_pin.schema_name
    assert connection.transaction_options == [{"isolation": "repeatable_read", "readonly": True}]
    assert not connection.active


@pytest.mark.parametrize(
    "changes",
    [
        {"membership_refresh_only": 1},
        {"membership_refresh_only": True},
        {"membership_refresh_runtime": {}, "only_request_id": UUID(int=1)},
        {"only_request_id": UUID(int=0)},
        {"only_request_id": str(UUID(int=1))},
        {"seal_candidate": {}},
        {"prepare_address_sources": {}},
        {"composition_runtime": {}},
        {"reader_roles": []},
    ],
)
def test_consumer_rejects_uninstalled_capabilities_and_ambiguous_request_identity(changes):
    configured = worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer
    with pytest.raises(ValueError, match="consumer_config_invalid"):
        replace(configured, **changes)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["shared_pool", "authority", "source", "configuration"])
async def test_consumer_refuses_invalid_host_context_before_acquiring_a_backend(fault):
    configured = worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer
    lifecycle = SimpleNamespace(acquire=AsyncMock())
    execution = lifecycle if fault == "shared_pool" else SimpleNamespace(acquire=AsyncMock())
    with pytest.raises(ValueError, match="consumer_config_invalid"):
        await consumer.consume_registry_publication_once(
            lifecycle_pool=lifecycle,
            execution_pool=execution,
            authorize=None if fault == "authority" else AsyncMock(),
            config={} if fault == "configuration" else configured,
            initial_address_sources={} if fault == "source" else None,
        )
    lifecycle.acquire.assert_not_called()
    execution.acquire.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["refresh_memberships", "unknown_operation"])
async def test_execution_dispatch_cannot_invent_a_refresh_runtime_or_operation(monkeypatch, operation):
    configured = worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer
    close_events = []

    @asynccontextmanager
    async def acquire():
        try:
            yield object()
        finally:
            close_events.append(True)

    execute = AsyncMock()
    monkeypatch.setattr(consumer, "complete_queued_membership_refresh", execute)
    async with AsyncExitStack() as cleanup:
        with pytest.raises(ValueError, match="refresh_runtime_unavailable|publication_operation_invalid"):
            await consumer._execute_publication_request(
                SimpleNamespace(acquire=acquire),
                configured,
                {"command_json": {"operation": operation}},
                AsyncMock(),
                None,
                cleanup,
            )
    assert close_events == [True]
    execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_address_preparation_cannot_continue_under_a_replaced_queue_request(monkeypatch):
    from process.registry_approval_store import RegistryApprovalConflict

    prepare = AsyncMock()
    configured = replace(
        worker.parse_registry_publication_worker_config(json.dumps(configuration())).consumer,
        prepare_address_sources=prepare,
    )
    monkeypatch.setattr(consumer, "_request", AsyncMock(return_value={"request_sha256": "b" * 64}))
    authorize = AsyncMock()
    with pytest.raises(RegistryApprovalConflict, match="queue_request_changed"):
        await consumer._prepared_address_sources(
            object(),
            configured,
            {"request_id": UUID(int=1), "lease_id": UUID(int=2), "request_sha256": "a" * 64},
            1,
            None,
            None,
            authorize,
        )
    prepare.assert_not_awaited()
    authorize.assert_not_awaited()


@pytest.fixture
async def isolated_ptg_runtime():
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from process.registry_ptg_graph_reader import RegistryPTGGraphReadBudget
    from process.registry_ptg_producer_scope import RegistryPTGProducerScopeStore

    engine = create_async_engine(
        "postgresql+asyncpg://publisher@localhost:1/worker_contract", pool_size=1, max_overflow=0
    )
    try:
        yield ptg_runtime.RegistryPublicationPTGRuntime(
            async_sessionmaker(engine),
            RegistryPTGProducerScopeStore("owner", "approver", "registry"),
            RegistryPTGGraphReadBudget(1048576),
        )
    finally:
        assert engine.pool.checkedout() == 0
        await engine.dispose()


@pytest.mark.parametrize("changes", [{"sql_limits": {}}, {"store": {}}, {"read_budget": {}}])
def test_ptg_runtime_requires_typed_host_limits_and_source_capabilities(isolated_ptg_runtime, changes):
    with pytest.raises(ValueError, match="ptg_runtime_invalid"):
        replace(isolated_ptg_runtime, **changes)


@pytest.mark.asyncio
async def test_ptg_runtime_refuses_nested_preparation_and_untyped_address_sources(isolated_ptg_runtime):
    with pytest.raises(ValueError, match="ptg_runtime_invalid"):
        await isolated_ptg_runtime.compose(
            SimpleNamespace(is_in_transaction=lambda: False), control_schema="registry", address_sources={}
        )
    with pytest.raises(ValueError, match="ptg_runtime_invalid"):
        await isolated_ptg_runtime.prepare(
            SimpleNamespace(is_in_transaction=lambda: True), None, None, writer_roles={}, control_schema="registry"
        )


@pytest.mark.asyncio
async def test_ptg_published_candidate_resume_never_reopens_raw_preparation(monkeypatch, isolated_ptg_runtime):
    from process import network_membership_pipeline as pipeline
    from process.registry_compact_composition import COMPACT_FORMAT, COMPACT_FORMAT_KEY

    candidate_by_field = {"state": "published", "source_generations": {COMPACT_FORMAT_KEY: COMPACT_FORMAT}}
    inspect = AsyncMock(return_value=candidate_by_field)
    prepare = AsyncMock()
    monkeypatch.setattr(pipeline, "_inspect_candidate", inspect)
    monkeypatch.setattr(pipeline, "_prepare_phase_snapshot", prepare)
    assert (
        await isolated_ptg_runtime.prepare(
            SimpleNamespace(is_in_transaction=lambda: False), None, None, writer_roles={}, control_schema="registry"
        )
        is candidate_by_field
    )
    inspect.assert_awaited_once()
    prepare.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("is_fence_available", [True, False])
async def test_ptg_sealed_preparation_requires_fence_before_raw_driver(
    monkeypatch, isolated_ptg_runtime, is_fence_available
):
    """A failed fence must prevent raw preparation, even after the logical transaction begins."""
    from process import network_membership_pipeline as pipeline
    from process.registry_compact_composition import COMPACT_FORMAT, COMPACT_FORMAT_KEY

    events, driver, session = [], object(), SimpleNamespace()
    candidate_by_field = {"state": "sealed", "source_generations": {COMPACT_FORMAT_KEY: COMPACT_FORMAT}}
    prepared_by_field = {**candidate_by_field, "state": "ready"}

    async def require_fence(actual_session, schema):
        assert actual_session is session and schema == "registry"
        events.append("fence")
        if not is_fence_available:
            raise ValueError("registry_ptg_scope_company_fence_unavailable")

    async def raw_connection():
        assert events == ["begin", "fence"]
        events.append("raw")
        return SimpleNamespace(driver_connection=driver)

    session.connection = AsyncMock(return_value=SimpleNamespace(get_raw_connection=raw_connection))

    @asynccontextmanager
    async def transaction(sessions, *, control_schema, phased=False):
        assert sessions is isolated_ptg_runtime.sessions and control_schema == "registry" and phased is True
        events.append("begin")
        yield session

    inspect = AsyncMock(side_effect=[candidate_by_field, prepared_by_field])
    prepare = AsyncMock()
    monkeypatch.setattr(ptg_runtime, "registry_company_approval_transaction", transaction)
    monkeypatch.setattr(ptg_runtime, "require_registry_company_approval_fence", require_fence)
    monkeypatch.setattr(pipeline, "_inspect_candidate", inspect)
    monkeypatch.setattr(pipeline, "_prepare_phase_snapshot", prepare)
    operation = isolated_ptg_runtime.prepare(
        SimpleNamespace(is_in_transaction=lambda: False), None, None, writer_roles={}, control_schema="registry"
    )
    if is_fence_available:
        assert await operation is prepared_by_field
        assert prepare.await_args.args[0] is driver
        assert prepare.await_args.kwargs["office_authority"][0] is session
        assert events == ["begin", "fence", "raw"]
    else:
        with pytest.raises(ValueError, match="company_fence_unavailable"):
            await operation
        session.connection.assert_not_awaited()
        prepare.assert_not_awaited()
