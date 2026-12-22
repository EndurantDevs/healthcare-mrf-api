# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Private native inventory roundtrips; metadata rows do not prove admitted Sources or custody."""

import asyncio
import hashlib
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import registry_source_inventory_store as store
from process.network_fhir_source_witness_contract import digest
from process.network_membership_candidate_lifecycle import (
    MembershipCandidateError,
    create_network_candidate,
    seal_network_candidate,
)
from process.network_membership_copy import MembershipCopyTarget
from process.registry_source_inventory_contract import (
    RegistrySourceInventoryError,
    SourceInventoryAccumulator,
    SourceInventoryEntry,
    encode_source_inventory_entry,
    make_source_inventory_entry,
    source_inventory_root,
)
from process.registry_source_inventory_reference import SourceInventoryReference
from process.registry_source_inventory_summaries import contribution_summary_v3
from process.registry_source_recipe_store import (
    RegistrySourceMembershipRecipe,
    canonical_registry_source_recipes,
    decode_registry_source_recipes,
)
from process.registry_typed_source_metadata import typed_contribution_summary
from tests.registry_compact_target_postgres_support import coverage_reader
from tests.registry_source_recipe_support import _capture_recipe, _example
from tests.test_named_fhir_typed_graph import _legacy_typed_recipe
from tests.test_network_custom_address_source_postgres import custom_db as custom_db
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema
from tests.test_registry_ptg_office_membership_recipe import _recipe as _ptg_recipe
from tests.test_registry_source_inventory_contract import _entries
from tests.test_registry_source_inventory_schema_postgres import _migration
from tests.test_registry_source_recipe_store_postgres import _cms_custody_recipe, _cms_epoch_recipe
from tests.test_registry_typed_source_recipe import _metadata


@pytest.mark.parametrize("recipe", [_example(), _cms_epoch_recipe(), _ptg_recipe(), _capture_recipe()])
def test_inventory_store_typed_values_come_only_from_the_existing_recipe_codec(recipe):
    entry = make_source_inventory_entry(1, recipe)
    values = store.source_inventory_record(entry)
    record_by_field = dict(zip(store._COLUMNS, values, strict=True))
    assert store.source_inventory_entry(record_by_field) == entry
    assert (
        record_by_field["recipe_sha256"]
        == hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
    )
    assert tuple(record_by_field[field] for field in store._SCOPE_FIELDS) == recipe.binding_coordinates.sql_parameters
    if recipe.binding_coordinates.source_system != "fhir":
        assert record_by_field["fhir_scope_key"] is record_by_field["fhir_scope_value"] is None
    elif recipe.source_pin.retained_capture is None:
        assert (record_by_field["fhir_scope_key"], record_by_field["fhir_scope_value"]) == (
            "alias_scope",
            recipe.source_pin.alias_scope,
        )
    else:
        assert record_by_field["fhir_scope_key"] == "capture_sha256"
        assert record_by_field["fhir_scope_value"] == recipe.source_pin.retained_capture.capture_sha256
        assert (
            record_by_field["fhir_scope_value"] != recipe.source_pin.retained_successor.retained_capture.capture_sha256
        )


@pytest.mark.asyncio
async def test_async_inventory_entry_adapter_yields_without_prefetching():
    entries = _entries(_example(index) for index in range(101))
    events = []

    async def source_entries():
        for entry in entries:
            await asyncio.sleep(0)
            events.append(("produced", entry.ordinal))
            yield entry

    async for entry in store._inventory_entries(source_entries()):
        events.append(("consumed", entry.ordinal))
    assert events == [
        event for entry in entries for event in (("produced", entry.ordinal), ("consumed", entry.ordinal))
    ]
    assert [entry async for entry in store._inventory_entries(iter(entries))] == list(entries)


@pytest.mark.asyncio
@pytest.mark.parametrize("after,ordinals", [(0, (1, 1)), (1, (2, 2)), (0, (1, 3))])
async def test_raw_page_refuses_duplicate_or_gapped_scalar_lookahead_before_payload(after, ordinals):
    metadata = [dict(ordinal=ordinal, encoded_bytes=800, transfer_bytes=1000) for ordinal in ordinals]
    connection = SimpleNamespace(fetch=AsyncMock(return_value=metadata))
    with pytest.raises(RegistrySourceInventoryError, match="stored_ordinals_invalid"):
        await store._read_page(connection, '"fixture".network_source_inventory', after, 1, 1048576)
    assert connection.fetch.await_count == 1


@pytest.fixture
async def inventory_db(custom_db):
    context = SimpleNamespace(fixture=custom_db, targets=[])
    try:
        await custom_db.connection.execute(_migration()._ddl(custom_db.control_schema))
        async with coverage_reader(context):
            yield context
    finally:
        for copy_target in reversed(context.targets):
            await custom_db.connection.execute(f'DROP SCHEMA IF EXISTS "{copy_target.schema_name}" CASCADE')
            assert await custom_db.connection.fetchval("SELECT to_regnamespace($1)", copy_target.schema_name) is None


async def _new_target(context, entries=(), *, source_contributions=None):
    identity = uuid4()
    root = source_inventory_root(entries)
    copy_target = MembershipCopyTarget(
        *(str(uuid4()) for _ in range(3)), str(identity), "network_candidate_" + identity.hex
    )
    context.targets.append(copy_target)
    async with context.fixture.connection.transaction():
        await create_network_candidate(
            context.fixture.connection,
            copy_target,
            source_generations={},
            approved_custom_revision=0,
            expected_head=0,
            expected_rows=0,
            control_schema=context.fixture.control_schema,
            source_inventory=SourceInventoryReference(root),
            source_contributions=contribution_summary_v3(root, ()) if not entries else source_contributions,
        )
    return copy_target


async def _asynchronous_entries(entries):
    for offset in range(0, len(entries), 7):
        await asyncio.sleep(0)
        for entry in entries[offset : offset + 7]:
            yield entry


async def _write(context, copy_target, entries, **options):
    async with context.fixture.connection.transaction():
        receipt = await store.write_source_inventory(
            context.fixture.connection,
            copy_target,
            _asynchronous_entries(entries),
            expected_root=source_inventory_root(entries),
            control_schema=context.fixture.control_schema,
            **options,
        )
    reader = context.fixture.roles["reader"]
    await context.fixture.connection.execute(f'GRANT USAGE ON SCHEMA "{copy_target.schema_name}" TO "{reader}"')
    await context.fixture.connection.execute(
        f'GRANT SELECT ON "{copy_target.schema_name}".{store.INVENTORY_TABLE} TO "{reader}"'
    )
    return receipt


async def _table_oid(context, copy_target):
    """Observe the named inventory table's catalog entry for native constraint assertions."""
    relation = '"' + copy_target.schema_name + '".' + store.INVENTORY_TABLE
    return await context.fixture.connection.fetchval("SELECT to_regclass($1)::oid::bigint", relation)


async def _load_entries(context, copy_target):
    candidate_record = await context.fixture.connection.fetchrow(
        f'SELECT * FROM "{context.fixture.control_schema}".network_membership_candidate WHERE candidate_id=$1',
        UUID(copy_target.candidate_id),
    )
    async with context.coverage_reader.transaction(isolation="repeatable_read", readonly=True):
        return await store.load_source_inventory_for_api(
            context.coverage_reader,
            copy_target,
            dict(candidate_record),
            control_schema=context.fixture.control_schema,
        )


@pytest.mark.parametrize("count", [0, 101])
async def test_open_inventory_replay_preserves_rows_and_rejects_changed_stream(inventory_db, count):
    context = inventory_db
    entries = _entries(_example(index) for index in range(count))
    copy_target = await _new_target(context, entries)
    receipt = await _write(context, copy_target, entries)
    relation = '"' + copy_target.schema_name + '".' + store.INVENTORY_TABLE
    before = await context.fixture.connection.fetch(
        f"SELECT xmin::text,ctid::text,to_jsonb(item)::text FROM {relation} AS item ORDER BY ordinal"
    )
    assert await _write(context, copy_target, entries) == receipt
    assert (
        await context.fixture.connection.fetch(
            f"SELECT xmin::text,ctid::text,to_jsonb(item)::text FROM {relation} AS item ORDER BY ordinal"
        )
        == before
    )
    assert (receipt.schema_name, receipt.table_name) == (copy_target.schema_name, store.INVENTORY_TABLE)
    candidate_record = await context.fixture.connection.fetchrow(
        f'SELECT * FROM "{context.fixture.control_schema}".network_membership_candidate WHERE candidate_id=$1',
        UUID(copy_target.candidate_id),
    )
    candidate_by_field = dict(candidate_record)
    async with context.fixture.connection.transaction(isolation="repeatable_read"):
        assert (
            await store._registered_inventory_entries(
                context.fixture.connection, copy_target, candidate_record, control_schema=context.fixture.control_schema
            )
            == entries
        )
        loaded, stored_entries = await store.load_source_inventory(
            context.fixture.connection,
            copy_target,
            candidate_by_field,
            control_schema=context.fixture.control_schema,
        )
        assert loaded.root == receipt.root and stored_entries == entries
    if count:
        with pytest.raises(RegistrySourceInventoryError, match="root_changed"):
            async with context.fixture.connection.transaction():
                await store.write_source_inventory(
                    context.fixture.connection,
                    copy_target,
                    iter(entries[:-1]),
                    expected_root=receipt.root,
                    control_schema=context.fixture.control_schema,
                )
        loaded_ref, loaded_entries = await _load_entries(context, copy_target)
        assert loaded_ref.root == receipt.root and loaded_entries == entries


@pytest.mark.asyncio
async def test_native_inventory_preserves_retained_typed_recipe_and_derivation_bytes(inventory_db):
    document, catalog_generation = _legacy_typed_recipe()
    (recipe,) = decode_registry_source_recipes([document])
    raw_recipe = json.dumps(document, sort_keys=True, separators=(",", ":"))
    raw_digest = hashlib.sha256(("[" + raw_recipe + "]").encode()).hexdigest()
    contribution, derivation = _metadata(recipe)
    contribution["recipe_sha256"] = raw_digest
    derivation.update(
        recipe_sha256=raw_digest,
        contribution_sha256=digest(contribution),
        address_identity={"retired": "stored-only"},
    )
    entry = SourceInventoryEntry(
        1,
        raw_recipe,
        json.dumps(contribution, sort_keys=True, separators=(",", ":")),
        json.dumps(derivation, sort_keys=True, separators=(",", ":")),
    )
    summary = typed_contribution_summary(source_inventory_root((entry,)), (contribution,))
    copy_target = await _new_target(inventory_db, (entry,), source_contributions=summary)
    receipt = await _write(inventory_db, copy_target, (entry,))
    async with inventory_db.coverage_reader.transaction(isolation="repeatable_read", readonly=True):
        page = await store.read_source_inventory_page(
            inventory_db.coverage_reader,
            copy_target,
            after_ordinal=0,
            control_schema=inventory_db.fixture.control_schema,
        )
    assert page.entries == (entry,)
    loaded_ref, loaded_entries = await _load_entries(inventory_db, copy_target)
    assert loaded_ref.root == receipt.root and loaded_entries == (entry,)
    assert receipt.root.recipes_sha256 == raw_digest
    assert receipt.root.derivation_count == 1
    assert recipe.source_pin.catalog_generation == catalog_generation
    _, fresh_derivation = _metadata(recipe)
    fresh_derivation["address_identity"] = derivation["address_identity"]
    fresh_entry = make_source_inventory_entry(1, recipe, office_derivation=fresh_derivation)
    assert "address_identity" not in json.loads(fresh_entry.office_derivation_json)


@pytest.mark.asyncio
async def test_native_inventory_copy_and_limited_reader_keysets_preserve_complete_root(inventory_db):
    context = inventory_db
    entries = _entries(
        (*(_example(index) for index in range(98)), _cms_custody_recipe(), _cms_epoch_recipe(), _ptg_recipe())
    )
    copy_target = await _new_target(context, entries)
    receipt = await _write(context, copy_target, entries, row_limit=7, byte_limit=4096)
    loaded_ref, loaded_entries = await _load_entries(context, copy_target)
    assert receipt.root.entry_count == 101 and loaded_ref.root == receipt.root and loaded_entries == entries
    accumulator, after, page_count = SourceInventoryAccumulator(), 0, 0
    async with context.coverage_reader.transaction(isolation="repeatable_read", readonly=True):
        while True:
            page = await store.read_source_inventory_page(
                context.coverage_reader,
                copy_target,
                after_ordinal=after,
                row_limit=17,
                byte_limit=4096,
                control_schema=context.fixture.control_schema,
            )
            assert len(page.payload) <= 4096 and len(page.entries) <= 17
            for entry in page.entries:
                accumulator.accept(entry)
            page_count += 1
            if page.next_after_ordinal is None:
                break
            after = page.next_after_ordinal
    assert page_count > 1 and accumulator.finish() == receipt.root
    async with context.coverage_reader.transaction():
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            async with context.coverage_reader.transaction():
                await context.coverage_reader.execute(
                    f'UPDATE "{copy_target.schema_name}".{store.INVENTORY_TABLE} SET ordinal=ordinal'
                )
    assert (
        await context.fixture.connection.fetchval(
            "SELECT count(*) FROM pg_constraint WHERE conrelid=$1::oid AND contype='f'",
            await _table_oid(context, copy_target),
        )
        == 0
    )
    assert (
        await context.fixture.connection.fetchval(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid=$1::oid AND NOT tgisinternal",
            await _table_oid(context, copy_target),
        )
        == 0
    )


@pytest.mark.asyncio
async def test_native_inventory_duplicate_ordinal_refuses_on_page_read(inventory_db):
    context = inventory_db
    entries = _entries((_example(0), _example(1), _example(2)))
    copy_target = await _new_target(context, entries)
    receipt = await _write(context, copy_target, entries)
    relation = '"' + copy_target.schema_name + '".' + store.INVENTORY_TABLE
    primary_key = await context.fixture.connection.fetchrow(
        "SELECT conname,pg_get_constraintdef(oid) AS definition FROM pg_constraint "
        "WHERE conrelid=$1::oid AND contype='p'",
        await _table_oid(context, copy_target),
    )
    extra = make_source_inventory_entry(2, _example(99))
    extra_record = store.source_inventory_record(extra)
    try:
        await context.fixture.connection.execute(f'ALTER TABLE {relation} DROP CONSTRAINT "{primary_key["conname"]}"')
        await context.fixture.connection.copy_records_to_table(
            store.INVENTORY_TABLE,
            schema_name=copy_target.schema_name,
            columns=store._COLUMNS,
            records=[extra_record],
        )
        async with context.coverage_reader.transaction(isolation="repeatable_read", readonly=True):
            with pytest.raises(RegistrySourceInventoryError, match="stored_ordinals_invalid"):
                await store.read_source_inventory_page(
                    context.coverage_reader,
                    copy_target,
                    after_ordinal=1,
                    row_limit=1,
                    byte_limit=max(len(encode_source_inventory_entry(entry)) for entry in (entries[1], extra)) + 2,
                    control_schema=context.fixture.control_schema,
                )
    finally:
        await context.fixture.connection.execute(f"DELETE FROM {relation} WHERE recipe_sha256=$1", extra_record[4])
        if not await context.fixture.connection.fetchval(
            "SELECT EXISTS(SELECT FROM pg_constraint WHERE conrelid=$1::oid AND conname=$2)",
            await _table_oid(context, copy_target),
            primary_key["conname"],
        ):
            await context.fixture.connection.execute(
                f'ALTER TABLE {relation} ADD CONSTRAINT "{primary_key["conname"]}" {primary_key["definition"]}'
            )
    loaded_ref, loaded_entries = await _load_entries(context, copy_target)
    assert loaded_ref.root == receipt.root and loaded_entries == entries


@pytest.mark.asyncio
async def test_native_inventory_write_savepoint_restores_whole_inventory_after_late_failure(inventory_db):
    context = inventory_db
    entries = _entries(_example(index) for index in range(101))
    copy_target = await _new_target(context, entries)
    expected = source_inventory_root(entries)
    other_entries = _entries(_example(index) for index in (*range(100), 999))

    async def interrupted_entries():
        async for entry in _asynchronous_entries(entries):
            yield entry
            if entry.ordinal == 100:
                raise RuntimeError("synthetic interruption after many native COPY pages")

    for supplied, root, error in (
        (interrupted_entries(), expected, RuntimeError),
        (iter(other_entries), expected, RegistrySourceInventoryError),
    ):
        async with context.fixture.connection.transaction():
            with pytest.raises(error):
                await store.write_source_inventory(
                    context.fixture.connection,
                    copy_target,
                    supplied,
                    expected_root=root,
                    row_limit=1,
                    control_schema=context.fixture.control_schema,
                )
            assert (
                await context.fixture.connection.fetchval(
                    "SELECT to_regclass($1)", copy_target.schema_name + "." + store.INVENTORY_TABLE
                )
                is None
            )
    assert (await _write(context, copy_target, entries)).root == expected


async def _assert_reader_boundaries(context, copy_target, receipt, entries):
    wrong_target = replace(copy_target, producer_id=str(uuid4()))
    async with context.coverage_reader.transaction(isolation="repeatable_read", readonly=True):
        exact_page = await store.read_source_inventory_page(
            context.coverage_reader,
            copy_target,
            byte_limit=len(encode_source_inventory_entry(entries[0])) + 2,
            control_schema=context.fixture.control_schema,
        )
        assert exact_page.entries == entries and len(exact_page.payload) > len(exact_page.payload.decode())
        with pytest.raises(RegistrySourceInventoryError, match="scope_invalid"):
            await store.read_source_inventory_page(
                context.coverage_reader,
                wrong_target,
                control_schema=context.fixture.control_schema,
            )
        with pytest.raises(RegistrySourceInventoryError, match="page_too_small"):
            await store.read_source_inventory_page(
                context.coverage_reader,
                copy_target,
                byte_limit=len(encode_source_inventory_entry(entries[0])) + 1,
                control_schema=context.fixture.control_schema,
            )


@pytest.mark.asyncio
async def test_native_inventory_scope_state_oid_snapshot_and_first_row_bounds(inventory_db):
    context = inventory_db
    original = _example()
    unicode_recipe = RegistrySourceMembershipRecipe(
        replace(original.source_pin, source_id='source-é😀"\\id'),
        replace(original.binding_coordinates, source_id='source-é😀"\\id'),
    )
    entries = _entries((unicode_recipe,))
    copy_target = await _new_target(context, entries)
    wrong_target = replace(copy_target, producer_id=str(uuid4()))
    async with context.fixture.connection.transaction():
        with pytest.raises(MembershipCandidateError, match="scope"):
            await store.write_source_inventory(
                context.fixture.connection,
                wrong_target,
                entries,
                expected_root=source_inventory_root(entries),
                control_schema=context.fixture.control_schema,
            )
    receipt = await _write(context, copy_target, entries)
    await _assert_reader_boundaries(context, copy_target, receipt, entries)
    async with context.coverage_reader.transaction():
        with pytest.raises(RegistrySourceInventoryError, match="snapshot"):
            await store.read_source_inventory_page(
                context.coverage_reader,
                copy_target,
                control_schema=context.fixture.control_schema,
            )
    closed = await _new_target(context)
    await _write(context, closed, ())
    async with context.fixture.connection.transaction(isolation="repeatable_read"):
        await seal_network_candidate(context.fixture.connection, closed, control_schema=context.fixture.control_schema)
        with pytest.raises(MembershipCandidateError, match="closed"):
            await store.write_source_inventory(
                context.fixture.connection,
                closed,
                entries,
                expected_root=source_inventory_root(entries),
                control_schema=context.fixture.control_schema,
            )


async def _publish_typed_inventory_manifest(context, typed_recipe):
    """Seal and mark a single typed FHIR inventory candidate published for read testing."""
    from process.network_compact_layout import CompactAddressRelation
    from process.network_serving_read import PinnedNetworkServingManifest

    contribution, derivation = _metadata(typed_recipe)
    entries = (make_source_inventory_entry(1, typed_recipe, contribution=contribution, office_derivation=derivation),)
    copy_target = await _new_target(
        context,
        entries,
        source_contributions=typed_contribution_summary(source_inventory_root(entries), (contribution,)),
    )
    await _write(context, copy_target, entries)
    async with context.fixture.connection.transaction(isolation="repeatable_read"):
        await seal_network_candidate(
            context.fixture.connection,
            copy_target,
            control_schema=context.fixture.control_schema,
        )
        await context.fixture.connection.execute(
            f'UPDATE "{context.fixture.control_schema}".network_membership_candidate '
            "SET state='published', index_ready=TRUE WHERE candidate_id=$1::uuid",
            copy_target.candidate_id,
        )
        source_generations_raw = await context.fixture.connection.fetchval(
            f'SELECT source_generations::text FROM "{context.fixture.control_schema}".network_membership_candidate '
            "WHERE candidate_id=$1::uuid",
            copy_target.candidate_id,
        )
    return PinnedNetworkServingManifest(
        generation_id=1,
        candidate_id=copy_target.candidate_id,
        schema_name=copy_target.schema_name,
        schema_revision=1,
        source_generations=json.loads(source_generations_raw),
        approved_custom_revision=0,
        manifest_sha256="a" * 64,
        address_relation=CompactAddressRelation(copy_target.schema_name, "entity_address_unified"),
    )


@pytest.mark.asyncio
async def test_retained_fhir_profile_sources_sql_extracts_typed_source_aliases_postgres(inventory_db, monkeypatch):
    """Verify retained typed FHIR source SQL extracts primary IDs and secondary source_aliases."""
    from process import registry_source_recipe_store as recipes
    from tests.test_registry_typed_source_recipe import _recipe as _typed_fhir_recipe

    typed_recipe = _typed_fhir_recipe()
    pinned = await _publish_typed_inventory_manifest(inventory_db, typed_recipe)
    monkeypatch.setattr(recipes, "resolve_network_serving_manifest", AsyncMock(return_value=pinned))
    async with inventory_db.coverage_reader.transaction(isolation="repeatable_read", readonly=True):
        fhir_recipes, typed_ids = await recipes.resolve_retained_fhir_profile_sources(
            inventory_db.coverage_reader,
            pinned,
            control_schema=inventory_db.fixture.control_schema,
            api_read=True,
        )
    assert fhir_recipes == []
    expected_aliases = set(typed_recipe.source_pin.catalog_descriptor["source_aliases"])
    assert expected_aliases >= {"alias-a", "alias-b", typed_recipe.binding_coordinates.source_id}
    assert typed_ids == expected_aliases
