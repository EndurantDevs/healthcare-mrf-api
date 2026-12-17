# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""New publications reuse only independently sealed retained address origins."""

import json
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from api.network_address_scope import (
    network_address_read_session_scope,
)
from api.network_compact_address import compact_address_native_sql
from api.network_read_execution import bounded_network_read_rows
from api.network_serving_api_read import api_catalog_read_snapshot
from api.reference_family_reads import pin_claims_reader
from db.connection import Database, current_session
from process.entity_address_unified import _location_key_expr
from process.network_address_artifact import NetworkAddressArtifactError, verify_network_address_artifact
from process.network_address_projection import PinnedAddressSource
from process.network_compact_address_origin import resolve_compact_address_origin
from process.network_compact_layout import INDEPENDENT_STORAGE, INDEPENDENT_STORAGE_KEY, CompactAddressRelation
from process.network_legacy_membership_source import PinnedACAMembershipSource
from process.network_membership_candidate_lifecycle import create_network_candidate, seal_network_candidate
from process.network_membership_copy import MembershipCopyTarget
from process.network_membership_pipeline import prepare_network_candidate
from process.network_membership_publication import publish_network_candidate
from process.network_membership_validation import validate_network_membership_candidate
from process.network_published_api_pin import published_api_pin_statement
from process.network_serving_read import resolve_network_serving_manifest
from process.registry_candidate_composition import (
    RegistryCompositionAddressSources,
    _record_composition_address,
    compose_registry_membership_candidate,
)
from process.registry_compact_composition import prepare_compact_composition_source
from process.registry_publication_consumer import _publication_address_sources
from process.registry_retained_generation import RegistryRetainedGenerationError
from process.registry_source_recipe_store import RegistrySourceMembershipRecipe
from tests.test_network_address_artifact_postgres import _rotate
from tests.test_network_address_artifact_postgres import address_db as address_db
from tests.test_network_compact_publication_postgres import (
    _bind_offices,
    _candidate,
    _named_compact_runtime,
    _prepare,
    _publish,
    _read,
    _seal,
)
from tests.test_network_compact_publication_postgres import compact_publication_db as compact_publication_db
from tests.test_network_custom_address_source_postgres import _bootstrap_prepare, _bootstrap_specification, _seed
from tests.test_network_custom_address_source_postgres import bootstrap_db as bootstrap_db
from tests.test_network_initial_source_office_bindings_postgres import (
    _archive,
    _cleanup_offices,
    _office_fixture,
    _reviewed_batch,
)
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema

pytestmark = pytest.mark.asyncio


async def test_independent_address_origin_survives_rotation_without_parent_manifest(address_db, monkeypatch):
    candidate_by_field = {
        "source_generations": {
            INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
            "unified_address": address_db.source.generation_id,
            "retained_network_source": "d" * 64,
        },
        "validation_json": {"serving_readiness": {"address_artifact": address_db.descriptor}},
    }
    missing_control = "retired_" + uuid4().hex
    for rotated in (False, True):
        if rotated:
            await _rotate(address_db, monkeypatch)
        async with address_db.reader.transaction(isolation="repeatable_read", readonly=True):
            descriptor, base = await resolve_compact_address_origin(
                address_db.reader, candidate_by_field, address_db.source, control_schema=missing_control
            )
            assert descriptor == address_db.descriptor
            assert base.table_name == (
                descriptor["retained_table"]["table_name"] if rotated else address_db.source.table_name
            )
            assert (
                await address_db.reader.fetchval(f'SELECT location_key FROM "{base.schema_name}"."{base.table_name}"')
                == "old-office"
            )


async def _register_independent_address(fixture):
    connection = fixture.execution_connection
    control = fixture.control_schema
    candidate_id = uuid4()
    copy_target = MembershipCopyTarget(
        fixture.dataset_id,
        fixture.schema_id,
        fixture.producer_id,
        str(candidate_id),
        "network_candidate_" + candidate_id.hex,
    )
    fixture.preparation_ids.append(copy_target.candidate_id)
    async with connection.transaction(isolation="repeatable_read"):
        artifact, _ = await prepare_compact_composition_source(
            connection,
            RegistryCompositionAddressSources(fixture.source, compact=True),
            None,
            fixture.writer_roles,
            (),
            SimpleNamespace(source_manifest=None, control_schema=control),
            independent_storage=True,
        )
        await create_network_candidate(
            connection,
            copy_target,
            source_generations={
                INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
                "unified_address": fixture.source.generation_id,
                "network_address_origin": artifact.address_artifact_sha256,
            },
            approved_custom_revision=0,
            expected_head=0,
            expected_rows=0,
            control_schema=control,
        )
        await _record_composition_address(connection, copy_target, fixture.source, control, artifact.address_artifact)
        await _bind_offices(connection, copy_target, ())
        await seal_network_candidate(connection, copy_target, control_schema=control)
    return copy_target, artifact


async def test_validation_keeps_the_registered_edition_after_address_rotation(compact_publication_db, monkeypatch):
    fixture = compact_publication_db
    connection = fixture.execution_connection
    control = fixture.control_schema
    await fixture.connection.execute(
        f"DELETE FROM \"{fixture.address.schema}\".entity_address_unified WHERE location_key='other-office'"
    )
    copy_target, artifact = await _register_independent_address(fixture)
    await _rotate(fixture.address, monkeypatch)
    async with connection.transaction(isolation="repeatable_read"):
        report = await validate_network_membership_candidate(
            connection, copy_target, fixture.source, control_schema=control
        )
        assert report["serving_readiness"] == {"address_artifact": artifact.address_artifact}
        stored = await connection.fetchrow(
            f'SELECT source_generations,validation_json FROM "{control}".network_membership_candidate WHERE candidate_id=$1',
            UUID(copy_target.candidate_id),
        )
        _, physical = await resolve_compact_address_origin(
            connection, stored, fixture.source, control_schema="retired_" + uuid4().hex
        )
        assert physical.table_name == artifact.address_artifact["retained_table"]["table_name"]
        assert (
            await connection.fetchval(f'SELECT location_key FROM "{physical.schema_name}"."{physical.table_name}"')
            == "old-office"
        )


@asynccontextmanager
async def _approved_aca_origin(fixture):
    source = _office_fixture((fixture.connection, fixture.control_schema, fixture.engine), 1)
    try:
        prepared, validation = await _archive(source)
        source.source = PinnedACAMembershipSource(prepared, validation, **source.source_metadata_by_field)
        source.batch = await _reviewed_batch(source)
        await fixture.connection.execute(f'GRANT "{source.reader}" TO "{fixture.executor_role}"')
        canonical = source.canonical[0]
        await fixture.connection.execute(
            f'''UPDATE "{fixture.address.schema}".entity_address_unified SET first_line=$1,second_line=$2,
            city_name=$3,state_name=$4,postal_code=$5,country_code=$6,address_key=$7,premise_key=$8,
            address_precision='street',zip5=$9,state_code=$10,city_norm=$11 WHERE location_key='old-office' ''',
            *source.raw[0],
            source.sites[0],
            UUID(canonical["premise_key"]),
            canonical["zip5"],
            canonical["state_code"],
            canonical["city_norm"],
        )
        await fixture.connection.execute(
            f"DELETE FROM \"{fixture.address.schema}\".entity_address_unified WHERE location_key='other-office'"
        )
        await fixture.connection.execute(
            f'UPDATE "{fixture.address.schema}".entity_address_unified SET location_key='
            + _location_key_expr({"address_role_id": "4", "source_id": "2", "source_record_id": "NULL::text"})
        )
        yield source
    finally:
        await _cleanup_offices(source)


async def _aca_candidate(fixture, aca_source, expected_head, previous=None):
    approved = aca_source.batch.approved_source
    recipes = () if previous else (RegistrySourceMembershipRecipe(aca_source.source, aca_source.coordinates),)
    copy_target, addresses = await compose_registry_membership_candidate(
        fixture.execution_connection,
        request_id=uuid4(),
        approved_revision=approved.approved_revision,
        expected_head=expected_head,
        address_sources=RegistryCompositionAddressSources(fixture.source, initial_source_recipes=recipes, compact=True),
        writer_roles=fixture.writer_roles,
        source_manifest=previous,
        control_schema=fixture.control_schema,
    )
    assert addresses == fixture.source
    return copy_target


async def test_rotated_aca_successor_preserves_selected_office_and_pinned_reads(compact_publication_db, monkeypatch):
    fixture = compact_publication_db
    async with _approved_aca_origin(fixture) as aca_source:
        first = await _aca_candidate(fixture, aca_source, 0)
        await _prepare(fixture, first)
        await _seal(fixture, first)
        await _publish(fixture, first)
        network_id = json.loads(aca_source.batch.input_bytes)[0]["network_id"]
        previous, original_rows = await _read(fixture, network_ids=(network_id,))
        assert len(original_rows) == aca_source.batch.membership_rows == 1
        await _rotate(fixture.address, monkeypatch)
        previous, retained_rows = await _read(fixture, previous.generation_id, network_ids=(network_id,))
        assert retained_rows == original_rows
        second = await _aca_candidate(fixture, aca_source, previous.generation_id, previous)
        await _prepare(fixture, second)
        await _seal(fixture, second)
        await _publish(fixture, second)
        current, actual_rows = await _read(fixture, network_ids=(network_id,))
        assert actual_rows == original_rows
        assert current.compact_layout.base == previous.compact_layout.base
        assert (await _read(fixture, previous.generation_id, network_ids=(network_id,)))[1] == original_rows
        report = json.loads(
            await fixture.connection.fetchval(
                f'SELECT validation_json FROM "{fixture.control_schema}".network_membership_candidate WHERE candidate_id=$1',
                UUID(second.candidate_id),
            )
        )
        carrier = report["compact_address_carriers"]
        assert carrier["aca_carry_sha256"] is not None and carrier["selected_address_rows"] == 1


async def test_new_generation_reuses_authenticated_retained_heap_after_rotation(compact_publication_db, monkeypatch):
    fixture = compact_publication_db
    await fixture.connection.execute(
        f"DELETE FROM \"{fixture.address.schema}\".entity_address_unified WHERE location_key='other-office'"
    )
    locations = await fixture.connection.fetch(
        f'SELECT location_key,entity_type,entity_id,address_key FROM "{fixture.address.schema}".entity_address_unified'
    )
    first = await _candidate(fixture, (42,), 0)
    await _prepare(fixture, first)
    await _seal(fixture, first)
    await _publish(fixture, first)
    previous, office_rows = await _read(fixture)
    await _rotate(fixture.address, monkeypatch)
    with pytest.raises(NetworkAddressArtifactError, match="source_generation_changed"):
        await _prepare(fixture, await _candidate(fixture, (42,), previous.generation_id))
    second = await _candidate(
        fixture,
        (42,),
        previous.generation_id,
        locations=locations,
        source_manifest=previous,
    )
    await _prepare(fixture, second)
    await _seal(fixture, second)
    await _publish(fixture, second)
    current, actual = await _read(fixture)
    # The earlier generation, read again after rotation, names the same retained heap the successor reuses.
    pinned_previous, _ = await _read(fixture, previous.generation_id)
    assert actual == office_rows and current.compact_layout.base == pinned_previous.compact_layout.base
    assert current.compact_layout.base.table_name.startswith("entity_address_unified_retained_")
    assert current.compact_layout.base != CompactAddressRelation(fixture.source.schema_name, fixture.source.table_name)
    assert (
        await fixture.connection.fetchval("SELECT to_regclass($1)", second.schema_name + ".entity_address_unified")
        is None
    )


async def test_unknown_manifest_locator_cannot_authorize_address_reuse(compact_publication_db):
    fixture = compact_publication_db
    target = await _candidate(fixture, (42, 88), 0)
    await fixture.connection.execute(
        f'UPDATE "{fixture.control_schema}".network_membership_candidate '
        "SET source_generations=source_generations||$2::jsonb WHERE candidate_id=$1",
        UUID(target.candidate_id),
        json.dumps({"retained_network_source": "a" * 64}),
    )
    with pytest.raises(RegistryRetainedGenerationError):
        await _prepare(fixture, target)
    assert (
        await fixture.connection.fetchval("SELECT to_regclass($1)", target.schema_name + ".network_slice_ref") is None
    )


async def _populate_parent_addresses(connection, parent, row_count):
    """Populate the exact synthetic source before its protected bootstrap capture."""
    await connection.execute(
        f'UPDATE "{parent.source_schema}".entity_address_unified SET address_key=$1,lat=40,long=-73, '
        "address_precision='street',taxonomy_array='{17}'",
        uuid4(),
    )
    await connection.execute(f'ALTER TABLE "{parent.source_schema}".npi ALTER COLUMN npi DROP DEFAULT')
    if row_count > 1:
        source_table = f'"{parent.source_schema}".entity_address_unified'
        columns = await connection.fetch(
            "SELECT attname,quote_ident(attname) AS sql FROM pg_attribute "
            "WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped ORDER BY attnum",
            source_table,
        )
        expressions_by_column = {"location_key": "lpad(to_hex(i),64,'0')", "address_key": "md5(i::text)::uuid"}
        selected_columns = ",".join(
            expressions_by_column.get(column["attname"], "a." + column["sql"]) for column in columns
        )
        await connection.execute(
            f"INSERT INTO {source_table} SELECT {selected_columns} "
            f"FROM {source_table} a CROSS JOIN generate_series(1,$1::integer) i",
            row_count - 1,
        )
    assert (
        await connection.fetchval(f'SELECT count(*) FROM "{parent.source_schema}".entity_address_unified') == row_count
    )


async def _open_fixture_actors(fixture, stack, password, monkeypatch):
    """Register and open the existing independent custody and reader fixture actors."""
    connection, control_schema, engine = fixture.connection, fixture.control_schema, fixture.engine
    await _named_compact_runtime(fixture, stack, monkeypatch)
    fixture.runtime_roles = tuple(sorted((fixture.executor_role, fixture.roles["reader"])))
    await connection.execute(f'GRANT USAGE ON SCHEMA "{control_schema}" TO "{fixture.roles["reader"]}"')
    await connection.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{control_schema}" TO "{fixture.roles["reader"]}"')
    await connection.execute(
        f"GRANT INSERT(candidate_id,batch_id,row_count,input_sha256,copy_sha256,input_bytes,copy_bytes) "
        f'ON "{control_schema}".network_membership_batch TO "{fixture.executor_role}"'
    )
    await connection.execute(
        f'INSERT INTO "{control_schema}".network_registry_identity(network_id,allocation_key) '
        "OVERRIDING SYSTEM VALUE VALUES(42,$1),(88,$2),(99,$3)",
        uuid4(),
        uuid4(),
        uuid4(),
    )
    fixture.custodian = await asyncpg.connect(
        fixture.custody_url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    stack.push_async_callback(fixture.custodian.close)
    fixture.reader_engine = create_async_engine(
        engine.url.set(username=fixture.roles["reader"], password=password), poolclass=NullPool
    )
    stack.push_async_callback(fixture.reader_engine.dispose)


async def _publish_unsealed_legacy(fixture):
    """Publish the flat predecessor through the normal named freeze and validation."""
    connection, control_schema = fixture.connection, fixture.control_schema
    identity = uuid4()
    fixture.legacy = MembershipCopyTarget(
        fixture.dataset_id,
        fixture.schema_id,
        fixture.producer_id,
        str(identity),
        "network_candidate_" + identity.hex,
    )
    async with connection.transaction():
        await create_network_candidate(
            connection,
            fixture.legacy,
            source_generations={"unified_address": fixture.source.generation_id},
            approved_custom_revision=0,
            expected_head=0,
            expected_rows=0,
            control_schema=control_schema,
        )
        await _bind_offices(connection, fixture.legacy, [])
        await seal_network_candidate(connection, fixture.legacy, control_schema=control_schema)
    await prepare_network_candidate(
        connection,
        fixture.legacy,
        fixture.source,
        owner_role=fixture.roles["owner"],
        loader_roles=(),
        reader_roles=(fixture.roles["reader"],),
        control_schema=control_schema,
    )
    await _seal(fixture, fixture.legacy)
    async with connection.transaction(isolation="repeatable_read"):
        publication_by_field = await publish_network_candidate(
            connection, fixture.legacy, control_schema=control_schema, preparation_roles=fixture.preparation_roles
        )
    fixture.indexed_source = PinnedAddressSource(
        fixture.legacy.schema_name, "entity_address_unified", publication_by_field["manifest_sha256"]
    )
    return publication_by_field


@pytest.fixture
async def indexed_db(bootstrap_db, serving_schema, request, monkeypatch):
    """Own the actual bootstrap, validated flat predecessor and named compact head."""
    parent = bootstrap_db
    connection, control_schema, engine = serving_schema
    password = uuid4().hex
    await connection.execute(f"ALTER ROLE \"{parent.roles['reader']}\" LOGIN PASSWORD '{password}'")
    await _populate_parent_addresses(connection, parent, getattr(request, "param", 1))
    bootstrap_receipt = await _bootstrap_prepare(
        parent, await _bootstrap_specification(parent), runtime_roles=(parent.roles["reader"],)
    )
    fixture = SimpleNamespace(
        connection=connection,
        engine=engine,
        control_schema=control_schema,
        source_schema=parent.source_schema,
        roles=parent.roles,
        source=bootstrap_receipt.address_source,
        bootstrap=bootstrap_receipt,
        address=SimpleNamespace(schema=bootstrap_receipt.address_source.schema_name),
        dataset_id=str(uuid4()),
        schema_id=str(uuid4()),
        producer_id=str(uuid4()),
    )
    fixture.locations = await connection.fetch(
        f'SELECT location_key,entity_type,entity_id,address_key FROM "{fixture.address.schema}".entity_address_unified '
        "WHERE location_key=$1",
        "a" * 64,
    )
    async with AsyncExitStack() as stack:
        await _open_fixture_actors(fixture, stack, password, monkeypatch)
        publication_by_field = await _publish_unsealed_legacy(fixture)
        fixture.current = await _candidate(
            fixture, (42,), publication_by_field["generation_id"], locations=fixture.locations
        )
        await _prepare(fixture, fixture.current)
        await _seal(fixture, fixture.current)
        await _publish(fixture, fixture.current)
        fixture.previous, fixture.previous_rows = await _read(fixture)
        yield fixture


async def _adopt(fixture):
    from process.registry_composition_addresses import RegistryCompositionAddressSources, _require_source_recipe_phase
    from process.registry_publication_consumer import _publication_address_sources

    previous, sources = await _publication_address_sources(
        fixture.execution_connection,
        fixture.previous.generation_id,
        SimpleNamespace(control_schema=fixture.control_schema),
        RegistryCompositionAddressSources(fixture.indexed_source, compact=True),
    )
    assert previous == fixture.previous and sources.base_source == fixture.indexed_source
    assert sources.npi_source == fixture.bootstrap.npi_source
    fixture.source = sources.base_source
    _require_source_recipe_phase(
        sources,
        previous,
        fixture.previous.generation_id,
    )
    target = await _candidate(
        fixture, (42,), fixture.previous.generation_id, source_manifest=fixture.previous, locations=fixture.locations
    )
    await _prepare(fixture, target)
    return target


async def _address_descriptor(fixture, target):
    report = json.loads(
        await fixture.connection.fetchval(
            f'SELECT validation_json FROM "{fixture.control_schema}".network_membership_candidate WHERE candidate_id=$1',
            UUID(target.candidate_id),
        )
    )
    return report["serving_readiness"]["address_artifact"]


async def test_worker_selected_indexed_base_requires_exact_retained_generation(indexed_db):
    fixture = indexed_db
    fixture.indexed_source = replace(fixture.indexed_source, generation_id="f" * 64)
    with pytest.raises(ValueError, match="Retained network address source is unavailable"):
        await _adopt(fixture)
    current, rows = await _read(fixture)
    assert current == fixture.previous and rows == fixture.previous_rows


async def test_indexed_dependency_keeps_named_scope_and_snapshot(indexed_db):
    from process.registry_publication_execution import _source_rollback_address_sources

    fixture = indexed_db
    candidate = await _adopt(fixture)
    await _seal(fixture, candidate)
    await _publish(fixture, candidate)
    current, _ = await _read(fixture)
    worker_addresses = await _source_rollback_address_sources(
        fixture.execution_connection, current, fixture.control_schema
    )
    assert worker_addresses.base_source == fixture.indexed_source
    assert worker_addresses.npi_source == fixture.bootstrap.npi_source
    descriptor = await _address_descriptor(fixture, candidate)
    async with fixture.execution_connection.transaction(isolation="repeatable_read", readonly=True):
        relation = await verify_network_address_artifact(fixture.execution_connection, descriptor)
        assert relation == CompactAddressRelation(**descriptor["table"])
    with pytest.raises(NetworkAddressArtifactError, match="transaction_required"):
        await verify_network_address_artifact(fixture.execution_connection, descriptor)
    async with fixture.execution_connection.transaction(isolation="repeatable_read", readonly=True):
        relation = await verify_network_address_artifact(fixture.execution_connection, descriptor)
        assert relation == CompactAddressRelation(**descriptor["table"])


async def test_indexed_reader_digest_is_independent_of_public_schema_visibility(address_db):
    from process.network_custom_address_source import _source_columns
    from process.network_membership_serving_indexes import (
        _build_serving_indexes,
        _index_digest,
        _serving_index_records,
        _serving_plan,
    )

    fixture = address_db
    plan = _serving_plan(fixture.schema)
    for extension in ("intarray", "btree_gin", "btree_gist"):
        await fixture.admin.execute("CREATE EXTENSION IF NOT EXISTS " + extension)
    # The named source check admits only the address model's columns, as the compact fixture's table has.
    await fixture.admin.execute(f'ALTER TABLE "{fixture.schema}".entity_address_unified DROP COLUMN postal_address')
    await _build_serving_indexes(fixture.admin, fixture.schema, plan)
    await fixture.admin.execute("REVOKE USAGE ON SCHEMA public FROM PUBLIC")
    await fixture.admin.execute(f'GRANT USAGE ON SCHEMA public TO "{fixture.roles["reader"]}"')
    relation = CompactAddressRelation(fixture.schema, "entity_address_unified")
    observations_by_role = {}
    for name, connection in (("publisher", fixture.publisher), ("reader", fixture.reader)):
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            columns = await _source_columns(connection, relation, address=True)
            canonical = await _index_digest(connection, fixture.schema, plan, qualified_definitions=True)
            legacy = await _index_digest(connection, fixture.schema, plan)
            definitions = [
                index_record["index_definition"]
                for index_record in await _serving_index_records(connection, fixture.schema)
            ]
            observations_by_role[name] = columns, canonical, legacy, definitions
    publisher, reader = observations_by_role["publisher"], observations_by_role["reader"]
    assert publisher[:2] == reader[:2]
    assert publisher[1] == publisher[2] != reader[2]
    assert any("public.st_makepoint" in definition for definition in publisher[3])
    assert any("public.gin__int_ops" in definition for definition in publisher[3])
    assert all("public.st_makepoint" not in definition for definition in reader[3])

    await fixture.admin.execute(
        f'ALTER INDEX "{fixture.schema}".entity_address_unified_idx_geo_idx SET (fillfactor=80)'
    )
    async with fixture.reader.transaction(isolation="repeatable_read", readonly=True):
        assert await _source_columns(fixture.reader, relation, address=True) == reader[0]
        assert await _index_digest(fixture.reader, fixture.schema, plan, qualified_definitions=True) != reader[1]
        assert await _index_digest(fixture.reader, fixture.schema, plan) != reader[2]


async def test_optional_index_settings_preserve_retained_data(indexed_db):
    fixture = indexed_db
    target = await _adopt(fixture)
    await _seal(fixture, target)
    await _publish(fixture, target)
    descriptor = await _address_descriptor(fixture, target)
    index = f'"{fixture.legacy.schema_name}".entity_address_unified_idx_geo_idx'
    await fixture.connection.execute("ALTER INDEX " + index + " SET (fillfactor=80)")
    async with fixture.execution_connection.transaction(isolation="repeatable_read", readonly=True):
        relation = await verify_network_address_artifact(fixture.execution_connection, descriptor)
        assert relation == CompactAddressRelation(**descriptor["table"])


@pytest.mark.parametrize(
    "suffix,definition",
    [
        ("npi", "USING btree (inferred_npi)"),
        ("coalesced_npi", "USING btree (COALESCE(inferred_npi,npi))"),
        ("primary_npi", "USING btree (npi) WHERE type='secondary'"),
        (
            "service_plans_network_array",
            "USING gin (plans_network_array pg_catalog.array_ops) WHERE type IN ('primary','secondary','practice','site')",
        ),
    ],
)
async def test_indexed_lookup_requires_current_recipe(indexed_db, suffix, definition):
    from process.network_membership_serving_indexes import NetworkServingIndexesError

    fixture = indexed_db
    target = await _adopt(fixture)
    descriptor = await _address_descriptor(fixture, target)
    schema = fixture.indexed_source.schema_name
    name = "entity_address_unified_idx_" + suffix
    await fixture.connection.execute(f'DROP INDEX "{schema}"."{name}"')
    await fixture.connection.execute(f'CREATE INDEX "{name}" ON "{schema}".entity_address_unified {definition}')

    async with fixture.execution_connection.transaction(isolation="repeatable_read", readonly=True):
        with pytest.raises(NetworkServingIndexesError, match="required recipe"):
            await verify_network_address_artifact(fixture.execution_connection, descriptor)


async def test_indexed_custom_npi_input_keeps_authenticated_bootstrap_identity(indexed_db):
    from process.network_compact_custom_offices import _capture_inputs

    fixture = indexed_db
    approval = await _seed(fixture, system="npi")
    candidate_by_field = {
        "source_generations": {
            "unified_address": fixture.indexed_source.generation_id,
            "retained_network_source": fixture.previous.manifest_sha256,
        },
        "validation_json": None,
    }
    async with fixture.execution_connection.transaction(isolation="repeatable_read"):
        summary, _, npi, relation = await _capture_inputs(
            fixture.execution_connection,
            fixture.indexed_source,
            approval.revision,
            fixture.writer_roles["reader_roles"],
            None,
            f'"{fixture.control_schema}"',
            candidate_by_field,
        )
    assert summary["npi_pairs"] == 1
    assert npi == PinnedAddressSource(
        fixture.bootstrap.address_source.schema_name, "npi", fixture.bootstrap.generation_sha256
    )
    assert relation == CompactAddressRelation(fixture.indexed_source.schema_name, fixture.indexed_source.table_name)


async def _retained_resolves(fixture):
    from process.network_serving_read import resolve_retained_network_address_source

    async with fixture.connection.transaction(isolation="repeatable_read"):
        return await resolve_retained_network_address_source(
            fixture.connection, fixture.indexed_source, control_schema=fixture.control_schema
        )


async def test_retained_successor_admits_direct_executor_adoption(indexed_db):
    fixture = indexed_db
    assert await fixture.execution_connection.fetchval(
        f'SELECT count(*) FROM "{fixture.legacy.schema_name}".entity_address_unified'
    ) == len(fixture.previous_rows)
    copy_target = await _adopt(fixture)
    await _seal(fixture, copy_target)
    await _publish(fixture, copy_target)
    current, address_rows = await _read(fixture)
    assert address_rows == fixture.previous_rows
    assert current.compact_layout.base.schema_name == fixture.legacy.schema_name
    assert (await _retained_resolves(fixture)).schema_name == fixture.legacy.schema_name


async def _publish_api_candidate(fixture, previous, address_sources):
    target, address_source = await compose_registry_membership_candidate(
        fixture.execution_connection,
        request_id=uuid4(),
        approved_revision=0,
        expected_head=previous.generation_id,
        address_sources=address_sources,
        writer_roles=fixture.writer_roles,
        source_manifest=previous,
        control_schema=fixture.control_schema,
    )
    assert address_source == fixture.source
    await _prepare(fixture, target)
    await _seal(fixture, target)
    await _publish(fixture, target)
    return await _read(fixture)


@pytest.fixture
async def indexed_api_db(indexed_db, monkeypatch):
    """Publish two indexed generations and bind their genuine request Reader."""
    fixture = indexed_db
    previous, address_sources = await _publication_address_sources(
        fixture.execution_connection,
        fixture.previous.generation_id,
        SimpleNamespace(control_schema=fixture.control_schema),
        RegistryCompositionAddressSources(fixture.indexed_source, compact=True),
    )
    assert previous == fixture.previous and address_sources.base_source == fixture.indexed_source
    fixture.source = address_sources.base_source
    retained, address_rows = await _publish_api_candidate(fixture, previous, address_sources)
    current, current_rows = await _publish_api_candidate(fixture, retained, address_sources)
    assert current_rows == address_rows and len(address_rows) == 1
    assert retained.supports_location_lookup and current.supports_location_lookup
    assert current.compact_layout.base == retained.compact_layout.base
    assert len(current.compact_layout.artifacts) == 1
    assert current.compact_layout.artifacts == retained.compact_layout.artifacts
    assert current.compact_layout.artifacts[0].candidate_id not in (retained.candidate_id, current.candidate_id)

    role, url = fixture.roles["reader"], fixture.engine.url
    password = fixture.reader_engine.url.password
    settings_by_name = {
        "DRIVER": "asyncpg",
        "HOST": url.host or url.query.get("host", "127.0.0.1"),
        "PORT": str(url.port or url.query.get("port", 5432)),
        "DATABASE": url.database,
        "READER_USER": role,
        "READER_PASSWORD": password,
        "READER_POOL_MIN_SIZE": "1",
        "READER_POOL_MAX_SIZE": "1",
    }
    for name, setting_value in settings_by_name.items():
        monkeypatch.setenv("HLTHPRT_DB_" + name, setting_value)
    monkeypatch.setenv("HLTHPRT_NETWORK_REGISTRY_SCHEMA", fixture.control_schema)
    database, requests = Database(), []
    database._database_override = url.database
    native_fetchrow = asyncpg.Connection.fetchrow
    control_schema = fixture.control_schema
    metadata_sql = published_api_pin_statement(control_schema)

    async def observe_metadata(connection, statement, *parameters, **options):
        address_entry = await native_fetchrow(connection, statement, *parameters, **options)
        if statement == metadata_sql:
            requests.append((connection, parameters, address_entry))
        return address_entry

    monkeypatch.setattr(asyncpg.Connection, "fetchrow", observe_metadata)
    try:
        yield SimpleNamespace(
            fixture=fixture,
            database=database,
            current=current,
            retained=retained,
            address_rows=address_rows,
            requests=requests,
        )
    finally:
        await database.disconnect()


async def _api_rows(held, generation_id):
    async with held.database.reader_session() as session:
        assert session.info["api_reader_verified"] is True and current_session() is session
        transaction = session.get_transaction()
        await pin_claims_reader(session)
        before = len(held.requests)
        async with api_catalog_read_snapshot(session, generation_id) as (manifest, approved_relation):
            assert len(held.requests) == before + 1
            _driver, parameters, entry = held.requests[-1]
            assert parameters == (generation_id,)
            assert manifest._api_approved_relation == approved_relation
            assert approved_relation == CompactAddressRelation(held.fixture.control_schema, "registry_approved_record")
            assert set(entry.keys()) == {
                "candidate_json",
                "manifest_json",
                "approved_rows",
                "address_heap",
                "geo_search_npi_current",
                "address_columns",
            }
            assert manifest.compact_layout.artifacts == held.current.compact_layout.artifacts
            async with network_address_read_session_scope(session, manifest, (42,)) as scope:
                relation, arguments = compact_address_native_sql(
                    scope.manifest.compact_layout, first_parameter=1, network_ids=scope.network_ids
                )
                address_rows = await bounded_network_read_rows(
                    session,
                    f"SELECT location_key,canonical_network_ids FROM {relation} offices ORDER BY location_key",
                    *arguments,
                )
            assert session.get_transaction() is transaction and session.get_nested_transaction() is None
        return manifest, address_rows


async def test_verified_reader_transaction_is_active_for_a_first_raw_driver_read(indexed_api_db):
    held = indexed_api_db
    async with held.database.reader_session() as session:
        driver = (await (await session.connection()).get_raw_connection()).driver_connection
        assert driver.is_in_transaction()
        manifest = await resolve_network_serving_manifest(
            driver, generation_id=held.current.generation_id, control_schema=held.fixture.control_schema, api_read=True
        )
        assert manifest == held.current


async def test_published_api_pin_one_query_and_retained_reader_parity(indexed_api_db):
    held = indexed_api_db
    expected_rows = [
        {field: address_entry[field] for field in ("location_key", "canonical_network_ids")}
        for address_entry in held.address_rows
    ]
    for generation_id, expected_manifest in (
        (None, held.current),
        (held.current.generation_id, held.current),
        (held.retained.generation_id, held.retained),
    ):
        manifest, address_rows = await _api_rows(held, generation_id)
        assert manifest == expected_manifest and address_rows == expected_rows
    assert len(held.requests) == 3 and not held.database.has_reader_session()


async def _check_copied_address_origin(fixture, descriptor, pin, read_pin):
    """Check local counter changes, locking and ambiguous or mismatched origins."""
    reader = fixture.address.reader
    schema = fixture.address.schema
    live = CompactAddressRelation(**descriptor["table"])
    retained = descriptor["retained_table"]
    namespace, name = retained["schema_name"], retained["table_name"]
    assert await pin() == live
    await fixture.connection.execute(
        f'UPDATE "{schema}".entity_address_result_generation SET local_lineage_id=$1, local_generation=43',
        uuid4(),
    )
    # Adoption preserves the receiver's counter and the original publisher's origin.
    async with reader.transaction(isolation="repeatable_read", readonly=True):
        assert await read_pin() == live
        with pytest.raises(asyncpg.LockNotAvailableError):
            async with fixture.connection.transaction():
                await fixture.connection.execute(
                    f'LOCK TABLE "{schema}"."{live.table_name}" IN ACCESS EXCLUSIVE MODE NOWAIT'
                )
        assert await reader.fetchval(f'SELECT location_key FROM "{schema}"."{live.table_name}"') == "old-office"

    authority = descriptor["authority"]
    await fixture.connection.execute(f'UPDATE "{schema}".entity_address_result_generation SET origin_generation=42')
    with pytest.raises(NetworkAddressArtifactError, match="retained_table_unavailable"):
        await pin()
    await fixture.connection.execute(
        f'UPDATE "{schema}".entity_address_result_generation SET origin_generation=$1', authority["origin_generation"]
    )

    # Both names in the same snapshot are ambiguous even when the portable origin matches.
    await fixture.connection.execute(f'CREATE TABLE "{namespace}"."{name}" (LIKE "{schema}"."{live.table_name}")')
    try:
        await fixture.connection.execute(
            f'GRANT SELECT ON "{namespace}"."{name}" TO "{fixture.address.roles["reader"]}"'
        )
        with pytest.raises(NetworkAddressArtifactError, match="retained_table_unavailable"):
            await pin()
    finally:
        await fixture.connection.execute(f'DROP TABLE "{namespace}"."{name}"')


async def test_copied_address_pin_cannot_fall_back_to_replacement_rows(compact_publication_db, monkeypatch):
    """A saved edition cannot select a newer live heap when its retained name is absent."""
    from process.network_published_api_pin import read_published_api_pin

    fixture = compact_publication_db
    await fixture.connection.execute(
        f"DELETE FROM \"{fixture.address.schema}\".entity_address_unified WHERE location_key='other-office'"
    )
    copy_target = await _candidate(fixture, (42,), 0)
    await _prepare(fixture, copy_target)
    await _seal(fixture, copy_target)
    await _publish(fixture, copy_target)
    descriptor = await _address_descriptor(fixture, copy_target)
    assert descriptor["revision"] == 2

    reader = fixture.address.reader
    retained = descriptor["retained_table"]
    expected = CompactAddressRelation(**retained)
    namespace, name = retained["schema_name"], retained["table_name"]

    async def read_pin():
        manifest, _, _ = await read_published_api_pin(reader, None, fixture.control_schema, approved=False)
        return manifest.compact_layout.base

    async def pin():
        async with reader.transaction(isolation="repeatable_read", readonly=True):
            return await read_pin()

    await _check_copied_address_origin(fixture, descriptor, pin, read_pin)
    async with reader.transaction(isolation="repeatable_read", readonly=True):
        await reader.fetchval("SELECT 1")
        await _rotate(fixture.address, monkeypatch)
        # The request started before the rename and resolved the manifest after it.
        assert await read_pin() == expected
        assert await reader.fetchval(f'SELECT location_key FROM "{namespace}"."{name}"') == "old-office"
    assert await pin() == expected
    alternate = "copied_address_pin_original"
    await fixture.connection.execute(f'ALTER TABLE "{namespace}"."{name}" RENAME TO "{alternate}"')
    try:
        with pytest.raises(NetworkAddressArtifactError, match="retained_table_unavailable"):
            await pin()
    finally:
        await fixture.connection.execute(f'ALTER TABLE "{namespace}"."{alternate}" RENAME TO "{name}"')
    assert await pin() == expected


async def test_published_request_serves_a_copied_candidate_table_by_name(indexed_api_db):
    """An exact published-table copy serves through the recorded qualified name."""
    held = indexed_api_db
    reader = held.fixture.roles["reader"]
    namespace = '"' + held.current.compact_layout.artifacts[0].schema_name + '"'
    expected = await _api_rows(held, None)
    await held.fixture.connection.execute(
        f"ALTER TABLE {namespace}.network_office_edge RENAME TO original_edge_fixture; "
        f"CREATE TABLE {namespace}.network_office_edge (LIKE {namespace}.original_edge_fixture INCLUDING ALL); "
        f"INSERT INTO {namespace}.network_office_edge SELECT * FROM {namespace}.original_edge_fixture; "
        f'GRANT SELECT ON {namespace}.network_office_edge TO "{reader}"'
    )
    try:
        assert await _api_rows(held, None) == expected
    finally:
        await held.fixture.connection.execute(
            f"DROP TABLE {namespace}.network_office_edge; "
            f"ALTER TABLE {namespace}.original_edge_fixture RENAME TO network_office_edge"
        )
    assert await _api_rows(held, None) == expected


@pytest.mark.parametrize("failure", ["permission", "missing_edge"])
async def test_published_request_reports_native_access_and_missing_table_errors(indexed_api_db, failure):
    held = indexed_api_db
    fixture, base = held.fixture, held.current.compact_layout.base
    if failure == "permission":
        table = f'"{base.schema_name}"."{base.table_name}"'
        role = fixture.roles["reader"]
        change, restore = f'REVOKE SELECT ON {table} FROM "{role}"', f'GRANT SELECT ON {table} TO "{role}"'
        expected = "42501"
    else:
        artifact = held.current.compact_layout.artifacts[0]
        namespace = '"' + artifact.schema_name + '"'
        change = f"ALTER TABLE {namespace}.network_office_edge RENAME TO missing_edge_fixture"
        restore = f"ALTER TABLE {namespace}.missing_edge_fixture RENAME TO network_office_edge"
        expected = "42P01"
    await fixture.connection.execute(change)
    try:
        with pytest.raises(asyncpg.PostgresError) as error:
            await _api_rows(held, None)
        assert error.value.sqlstate == expected
    finally:
        await fixture.connection.execute(restore)
    assert (await _api_rows(held, None))[0] == held.current


@pytest.mark.parametrize("force", [False, True])
async def test_published_reader_cannot_enable_row_level_filtering(indexed_api_db, force):
    held = indexed_api_db
    base = held.current.compact_layout.base
    table = f'"{base.schema_name}"."{base.table_name}"'
    change = "ENABLE ROW LEVEL SECURITY" if not force else "FORCE ROW LEVEL SECURITY"
    expected = await _api_rows(held, None)
    with pytest.raises(asyncpg.InsufficientPrivilegeError):
        async with held.fixture.reader_engine.connect() as connection, connection.begin():
            native = (await connection.get_raw_connection()).driver_connection
            await native.execute(f"ALTER TABLE {table} {change}")
    assert await _api_rows(held, None) == expected


async def test_optional_index_preserves_publication_and_retained_reads(indexed_db):
    from tests.network_address_index_additions_postgres_support import (
        check_optional_index_publication_reads,
    )

    await check_optional_index_publication_reads(indexed_db)


@pytest.mark.parametrize("suffix", ["geo_taxonomy", "coalesced_npi"])
async def test_required_native_index_cannot_be_removed(indexed_db, suffix):
    from tests.network_address_index_additions_postgres_support import check_required_index_removal

    await check_required_index_removal(indexed_db, suffix)


async def test_indexed_dependency_survives_cross_database_copy_without_metadata_changes(indexed_db, record_property):
    from tests.network_address_index_additions_postgres_support import (
        check_named_indexed_database_copy,
    )

    await check_named_indexed_database_copy(indexed_db, record_property)


async def test_optional_count_index_concurrent_build_preserves_reads(indexed_db):
    from tests.network_address_index_additions_postgres_support import (
        check_concurrent_count_index_reads,
    )

    await check_concurrent_count_index_reads(indexed_db)
