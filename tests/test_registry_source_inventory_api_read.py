# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named inventory reads preserve complete roots, logical scope and bounded payload transfer."""

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import registry_source_inventory_store as store
from process import registry_source_recipe_store as recipes
from tests.test_registry_source_inventory_consumers import CONTROL, _inventory

pytestmark = pytest.mark.asyncio


class _NativeRow(dict):
    def __iter__(self):
        return iter(self.values())


class _InventoryConnection:
    def __init__(self, fixture):
        self.fixture, self.events = fixture, []
        self.modes = ("repeatable read", "on")
        self.registered_candidate = dict(fixture.candidate_by_field)
        self.execute = AsyncMock()
        self.rows = [
            dict(zip(store._COLUMNS, store.source_inventory_record(entry), strict=True)) for entry in fixture.entries
        ]

    def is_in_transaction(self):
        return True

    async def fetchval(self, query, *arguments):
        assert query == "SHOW transaction_isolation" and not arguments
        return self.modes[0]

    async def fetchrow(self, query, *arguments):
        if "transaction_isolation" in query:
            return self.modes
        assert "SELECT dataset_id" in query
        return self.registered_candidate

    async def fetch(self, query, *arguments):
        if "WHERE ordinal>$1" in query:
            self.events.append("page")
            after, limit = arguments
            return [row for row in self.rows if row["ordinal"] > after][:limit]
        self.events.append("rows")
        return list(self.rows)


@pytest.mark.parametrize("count", [0, 1, 101, 1000])
async def test_api_loader_reads_direct_inventory_rows(count):
    fixture = _inventory(count)
    connection = _InventoryConnection(fixture)
    inventory, entries = await store.load_source_inventory_for_api(
        connection, fixture.copy_target, fixture.candidate_by_field, control_schema=CONTROL
    )
    assert inventory == fixture.reference and entries == fixture.entries
    assert connection.events == ["rows"]
    connection.execute.assert_not_awaited()


async def test_missing_inventory_heap_is_a_refusal_not_a_driver_error():
    import asyncpg

    fixture = _inventory()
    connection = _InventoryConnection(fixture)

    async def fetch(query, *arguments):
        raise asyncpg.UndefinedTableError("relation does not exist")

    connection.fetch = fetch
    with pytest.raises(store.RegistrySourceInventoryError, match="relation_invalid"):
        await store.load_source_inventory(
            connection, fixture.copy_target, fixture.candidate_by_field, control_schema=CONTROL
        )


async def test_invalid_ordinal_refuses_before_payload_decode(monkeypatch):
    connection = SimpleNamespace(fetch=AsyncMock(return_value=[{"ordinal": -1}]))
    decoder = Mock(side_effect=AssertionError("invalid payload decoded"))
    monkeypatch.setattr(store, "source_inventory_entry", decoder)
    with pytest.raises(store.RegistrySourceInventoryError, match="stored_ordinals_invalid"):
        await store._read_page(connection, '"candidate".network_source_inventory', 0, 100, 1048576)
    decoder.assert_not_called()
    connection.fetch.assert_awaited_once()


async def test_empty_inventory_has_no_payload_decode(monkeypatch):
    fixture = _inventory(0)
    connection = _InventoryConnection(fixture)
    decoder = Mock(side_effect=AssertionError("empty inventory decoded"))
    monkeypatch.setattr(store, "source_inventory_entry", decoder)
    assert await store.load_source_inventory_for_api(
        connection, fixture.copy_target, fixture.candidate_by_field, control_schema=CONTROL
    ) == (fixture.reference, ())
    assert connection.events == ["rows"]
    decoder.assert_not_called()


@pytest.mark.parametrize("damage", ["mode", "missing", "scope", "root"])
async def test_metadata_refusal_precedes_inventory_data(monkeypatch, damage):
    fixture = _inventory()
    connection = _InventoryConnection(fixture)
    if damage == "mode":
        connection.modes = ("repeatable read", "off")
    elif damage == "missing":
        connection.registered_candidate = None
    elif damage == "scope":
        fixture.candidate_by_field["dataset_id"] = "00000000-0000-0000-0000-000000000001"
    else:
        fixture.candidate_by_field = dict(fixture.candidate_by_field)
        candidate_by_field = dict(fixture.candidate_by_field)
        candidate_by_field["source_recipes_json"] = _inventory(0).reference.as_dict()
        candidate_by_field["source_generations"] = {
            "registry_source_inventory": _inventory(0).reference.root.entries_sha256
        }
        with pytest.raises(store.RegistrySourceInventoryError, match="root_changed"):
            await store.load_source_inventory_for_api(
                connection, fixture.copy_target, candidate_by_field, control_schema=CONTROL
            )
        assert connection.events == []
        return
    with pytest.raises((ValueError, store.RegistrySourceInventoryError)):
        await store.load_source_inventory_for_api(
            connection, fixture.copy_target, fixture.candidate_by_field, control_schema=CONTROL
        )
    assert connection.events == []


async def test_named_read_context_keeps_logical_scope_without_writes():
    fixture = _inventory()
    connection = _InventoryConnection(fixture)
    relation = await store._read_context(connection, fixture.copy_target, CONTROL)
    assert relation == store._relation(fixture.copy_target)
    connection.execute.assert_not_awaited()


@pytest.mark.parametrize("field", ["dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name"])
async def test_changed_logical_candidate_scope_refuses_before_inventory_data(field):
    fixture = _inventory(0)
    connection = _InventoryConnection(fixture)
    connection.registered_candidate[field] = "changed"
    with pytest.raises(store.RegistrySourceInventoryError, match="scope_invalid"):
        await store._read_context(connection, fixture.copy_target, CONTROL)
    assert connection.events == []


@pytest.mark.parametrize("count", [0, 101, 1000])
async def test_retained_api_resolver_selects_authenticated_loader(monkeypatch, count):
    fixture = _inventory(count)
    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchval=AsyncMock(side_effect=["repeatable read", "on"]),
        fetchrow=AsyncMock(return_value=fixture.candidate_by_field),
    )
    resolver = AsyncMock(return_value=fixture.manifest)
    loader = AsyncMock(return_value=(fixture.reference, fixture.entries))
    monkeypatch.setattr(recipes, "resolve_network_serving_manifest", resolver)
    monkeypatch.setattr(store, "load_source_inventory", loader)
    result = await recipes.resolve_retained_registry_source_recipes(
        connection, fixture.manifest, control_schema=CONTROL, api_read=True
    )
    assert result == fixture.selected_recipes
    assert resolver.await_args.kwargs["api_read"] is True
    assert loader.await_args.args[1] == fixture.copy_target


async def test_legacy_api_array_requires_read_only(monkeypatch):
    fixture = _inventory(1, legacy=True)
    connection = SimpleNamespace(
        is_in_transaction=lambda: True, fetchval=AsyncMock(side_effect=["repeatable read", "off"])
    )
    resolver = AsyncMock()
    monkeypatch.setattr(recipes, "resolve_network_serving_manifest", resolver)
    with pytest.raises(recipes.RegistrySourceRecipeError, match="unavailable"):
        await recipes.resolve_retained_registry_source_recipes(
            connection, fixture.manifest, control_schema=CONTROL, api_read=True
        )
    resolver.assert_not_awaited()


@pytest.mark.parametrize("flag", [None, 1, "true"])
async def test_api_mode_is_not_selected_by_truthy_input(flag):
    connection = SimpleNamespace(is_in_transaction=Mock(), fetchval=AsyncMock())
    with pytest.raises(recipes.RegistrySourceRecipeError):
        await recipes.resolve_retained_registry_source_recipes(connection, _inventory().manifest, api_read=flag)
    connection.fetchval.assert_not_awaited()


async def test_short_inventory_page_carries_the_exact_next_ordinal():
    fixture = _inventory(2)
    connection = _InventoryConnection(fixture)
    page = await store._read_page(connection, '"candidate".network_source_inventory', 0, 1, 1048576)
    assert page.entries == fixture.entries[:1] and page.next_after_ordinal == 1
    assert connection.events == ["page"]


async def test_retained_fhir_profile_sources_filters_sql_and_skips_typed_recipe_decode(monkeypatch):
    fixture = _inventory(1)
    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchval=AsyncMock(side_effect=["repeatable read", "on"]),
        fetchrow=AsyncMock(return_value=fixture.candidate_by_field),
        fetch=AsyncMock(
            return_value=[
                {
                    "ordinal": 1,
                    "source_id": "typed-fhir-a",
                    "fhir_scope_key": "source_generation",
                    "recipe_json": None,
                    "contribution_json": None,
                    "office_derivation_json": None,
                },
                {
                    "ordinal": 2,
                    "source_id": "typed-fhir-b",
                    "fhir_scope_key": "source_generation",
                    "recipe_json": None,
                    "contribution_json": None,
                    "office_derivation_json": None,
                },
            ]
        ),
    )
    monkeypatch.setattr(recipes, "resolve_network_serving_manifest", AsyncMock(return_value=fixture.manifest))
    decoder = Mock(side_effect=AssertionError("typed FHIR rows should not decode recipe_json"))
    monkeypatch.setattr(recipes, "_decode_source_inventory_recipes", decoder)
    fhir_recipes, typed_ids = await recipes.resolve_retained_fhir_profile_sources(
        connection, fixture.manifest, control_schema=CONTROL, api_read=True
    )
    assert fhir_recipes == [] and typed_ids == {"typed-fhir-a", "typed-fhir-b"}
    assert "WHERE source_system='fhir'" in connection.fetch.await_args.args[0]
    assert "source_aliases_json" in connection.fetch.await_args.args[0]
    decoder.assert_not_called()


async def test_retained_fhir_profile_sources_includes_typed_source_aliases_and_rejects_malformed(monkeypatch):
    fixture = _inventory(1)
    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchval=AsyncMock(side_effect=["repeatable read", "on"]),
        fetchrow=AsyncMock(return_value=fixture.candidate_by_field),
        fetch=AsyncMock(
            return_value=[
                {
                    "ordinal": 1,
                    "source_id": "pdfhir_00d0fb813f25b5d699a18eaa",
                    "fhir_scope_key": "source_generation",
                    "source_aliases_json": '["pdfhir_00d0fb813f25b5d699a18eaa","pdfhir_6a3912edf33e274c5fbbff7a"]',
                    "recipe_json": None,
                    "contribution_json": None,
                    "office_derivation_json": None,
                },
            ]
        ),
    )
    monkeypatch.setattr(recipes, "resolve_network_serving_manifest", AsyncMock(return_value=fixture.manifest))
    decoder = Mock(side_effect=AssertionError("typed FHIR rows should not decode recipe_json"))
    monkeypatch.setattr(recipes, "_decode_source_inventory_recipes", decoder)
    fhir_recipes, typed_ids = await recipes.resolve_retained_fhir_profile_sources(
        connection, fixture.manifest, control_schema=CONTROL, api_read=True
    )
    assert fhir_recipes == []
    assert typed_ids == {"pdfhir_00d0fb813f25b5d699a18eaa", "pdfhir_6a3912edf33e274c5fbbff7a"}
    decoder.assert_not_called()

    bad_connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchval=AsyncMock(side_effect=["repeatable read", "on"]),
        fetchrow=AsyncMock(return_value=fixture.candidate_by_field),
        fetch=AsyncMock(
            return_value=[
                {
                    "ordinal": 1,
                    "source_id": "pdfhir_00d0fb813f25b5d699a18eaa",
                    "fhir_scope_key": "source_generation",
                    "source_aliases_json": "[123]",
                    "recipe_json": None,
                    "contribution_json": None,
                    "office_derivation_json": None,
                },
            ]
        ),
    )
    with pytest.raises(recipes.RegistrySourceRecipeError, match="registry_source_recipes_unavailable"):
        await recipes.resolve_retained_fhir_profile_sources(
            bad_connection, fixture.manifest, control_schema=CONTROL, api_read=True
        )


async def test_raw_inventory_copy_chunks_preserve_every_closed_entry():
    fixture = _inventory(2)
    connection = SimpleNamespace(copy_records_to_table=AsyncMock())
    await store._copy_inventory(connection, fixture.copy_target, fixture.entries, fixture.reference.root, 1, 1048576)
    copied_records = [
        record for call in connection.copy_records_to_table.await_args_list for record in call.kwargs["records"]
    ]
    assert copied_records == [store.source_inventory_record(entry) for entry in fixture.entries]
    assert connection.copy_records_to_table.await_count == 2
    assert all(
        call.kwargs["schema_name"] == fixture.copy_target.schema_name
        for call in connection.copy_records_to_table.await_args_list
    )


@pytest.mark.parametrize("bound", ["json", "wire"])
async def test_raw_inventory_copy_refuses_an_unrepresentable_entry_before_copy(monkeypatch, bound):
    fixture = _inventory(1)
    connection = SimpleNamespace(copy_records_to_table=AsyncMock())
    if bound == "wire":
        monkeypatch.setattr(store, "MAX_NATIVE_WIRE_BYTES", store._NATIVE_PROTOCOL_RESERVE + 1)
    with pytest.raises(store.RegistrySourceInventoryError, match="page_too_small|unsupported_bound"):
        await store._copy_inventory(
            connection,
            fixture.copy_target,
            fixture.entries,
            fixture.reference.root,
            100,
            1 if bound == "json" else 1048576,
        )
    connection.copy_records_to_table.assert_not_awaited()


async def test_raw_inventory_copy_requires_the_complete_expected_root():
    fixture = _inventory(1)
    connection = SimpleNamespace(copy_records_to_table=AsyncMock())
    with pytest.raises(store.RegistrySourceInventoryError, match="root_changed"):
        await store._copy_inventory(
            connection, fixture.copy_target, fixture.entries, _inventory(0).reference.root, 100, 1048576
        )
    connection.copy_records_to_table.assert_awaited_once()
