# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Protected custom office artifacts from actual approved records and full addresses."""

import asyncio
import importlib.util
import json
import os
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import async_sessionmaker

from db.models import EntityAddressUnified, NPIData
from process import network_bootstrap_read_access as bootstrap_access
from process.network_address_projection import PinnedAddressSource
from process.network_bootstrap_sources import (
    NetworkBootstrapSourceError,
    NetworkBootstrapSourceSpecification,
    prepare_network_bootstrap_sources,
    verify_network_bootstrap_sources,
)
from process.network_custom_address_source import (
    NetworkCustomAddressSourceError,
    NetworkCustomAddressUnresolved,
    _approved_identity,
    prepare_custom_address_source,
    verify_custom_address_source,
)
from process.registry_record_store import apply_registry_record_command
from tests.registry_named_preparation_postgres_support import network_publication_lifecycle
from tests.test_manual_location_identity_store_postgres import _create as _location
from tests.test_manual_provider_identity_store_postgres import _create as _provider
from tests.test_network_membership_draft_store_postgres import _command as _membership
from tests.test_network_membership_draft_store_postgres import _member
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema
from tests.test_registry_approval_store_postgres import _actor, _approve, _command, _create

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def custom_db(serving_schema):
    connection, control_schema, engine = serving_schema
    token = uuid4().hex
    source_schema = "custom_source_test_" + token
    role_names_by_kind = {kind: "custom_" + kind + "_" + token for kind in ("owner", "reader", "outsider")}
    composition_ids = []
    created_roles = []
    try:
        for role in role_names_by_kind.values():
            await connection.execute(f'CREATE ROLE "{role}" NOLOGIN')
            created_roles.append(role)
        await connection.execute(f'CREATE SCHEMA "{source_schema}"')
        async with engine.begin() as setup:
            for model in (EntityAddressUnified, NPIData):
                table = model.__table__.to_metadata(MetaData(), schema=source_schema)
                await setup.run_sync(lambda sync, table=table: table.create(sync))
        await connection.execute(
            f"""INSERT INTO "{source_schema}".entity_address_unified
          (location_key,entity_type,entity_id,npi,checksum,type,first_line,city_name,state_name,postal_code,country_code,
            plans_network_array,procedures_array,medications_array,canonical_network_ids)
          VALUES($1,'npi','1000000004',1000000004,42,'practice','123 Example Street','Sample City','CA','90210','US','{{42}}','{{123}}','{{456}}','{{42}}')""",
            "a" * 64,
        )
        await connection.execute(f'INSERT INTO "{source_schema}".npi(npi) VALUES(1000000004)')
        await connection.execute(f'ALTER SCHEMA "{source_schema}" OWNER TO "{role_names_by_kind["owner"]}"')
        for name in ("entity_address_unified", "npi"):
            await connection.execute(f'ALTER TABLE "{source_schema}".{name} OWNER TO "{role_names_by_kind["owner"]}"')
        await connection.execute(f'GRANT USAGE ON SCHEMA "{source_schema}" TO "{role_names_by_kind["reader"]}"')
        await connection.execute(
            f'GRANT SELECT ON ALL TABLES IN SCHEMA "{source_schema}" TO "{role_names_by_kind["reader"]}"'
        )
        fixture = SimpleNamespace(
            connection=connection,
            control_schema=control_schema,
            source_schema=source_schema,
            engine=engine,
            roles=role_names_by_kind,
            composition_ids=composition_ids,
            base=PinnedAddressSource(source_schema, "entity_address_unified", "retained-address-edition-a"),
        )
        async with network_publication_lifecycle(fixture) as lifecycle:
            fixture.seal_candidate, fixture.preparation_roles = lifecycle.seal_candidate, lifecycle.preparation_roles
            yield fixture
    finally:
        await connection.execute("RESET ROLE")
        for identity in composition_ids:
            await connection.execute(f'DROP SCHEMA IF EXISTS "network_composition_{identity.hex}" CASCADE')
            assert (
                await connection.fetchval("SELECT to_regnamespace($1)", "network_composition_" + identity.hex) is None
            )
        await connection.execute(f'DROP SCHEMA IF EXISTS "{source_schema}" CASCADE')
        for role in reversed(created_roles):
            await connection.execute(f'DROP OWNED BY "{role}"')
            await connection.execute(f'DROP ROLE "{role}"')
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=ANY($1::text[]))", created_roles
        )


@asynccontextmanager
async def _restricted_artifact_roles(connection):
    """Own exact artifact actors before any source admits their metadata access."""
    role_suffix = uuid4().hex
    password = uuid4().hex
    role_by_kind = {
        kind: "artifact_" + kind + "_" + role_suffix for kind in ("loading", "execution", "custodian", "custody")
    }
    created_roles = []
    try:
        for kind, role in role_by_kind.items():
            assert not await connection.fetchval("SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=$1)", role)
            options = f" LOGIN PASSWORD '{password}'" if kind in {"execution", "custodian"} else " NOLOGIN"
            async with connection.transaction():
                await connection.execute(f'CREATE ROLE "{role}"{options}')
                created_roles.append(role)
        for target_role, member, inherit, set_role in (
            (role_by_kind["loading"], role_by_kind["execution"], "TRUE", "TRUE"),
            (role_by_kind["execution"], role_by_kind["custodian"], "TRUE", "TRUE"),
            (role_by_kind["custody"], role_by_kind["custodian"], "FALSE", "TRUE"),
        ):
            await connection.execute(
                f'GRANT "{target_role}" TO "{member}" WITH ADMIN FALSE, INHERIT {inherit}, SET {set_role}'
            )
        yield SimpleNamespace(roles=role_by_kind, password=password)
    finally:
        for role in reversed(created_roles):
            if await connection.fetchval("SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=$1)", role):
                await connection.execute(f'DROP OWNED BY "{role}"')
                await connection.execute(f'DROP ROLE "{role}"')
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=ANY($1::text[]))", created_roles
        )


@asynccontextmanager
async def _restricted_artifact_context(fixture, *, actors=None):
    """Use genuine E and K logins with E-to-loading and SET-only K-to-custody edges."""
    from urllib.parse import urlsplit, urlunsplit

    async with AsyncExitStack() as stack:
        if actors is None:
            actors = await stack.enter_async_context(_restricted_artifact_roles(fixture.connection))
        role_by_kind, password = actors.roles, actors.password
        assert set(role_by_kind) == {"loading", "execution", "custodian", "custody"}
        database = await fixture.connection.fetchval("SELECT quote_ident(current_database())")
        await fixture.connection.execute(f'GRANT CREATE ON DATABASE {database} TO "{role_by_kind["loading"]}"')
        await fixture.connection.execute(
            f'GRANT "{fixture.roles["reader"]}" TO "{role_by_kind["execution"]}" '
            "WITH ADMIN FALSE, INHERIT TRUE, SET FALSE"
        )
        await fixture.connection.execute(
            f'GRANT USAGE ON SCHEMA "{fixture.control_schema}" TO "{role_by_kind["execution"]}"'
        )
        await fixture.connection.execute(
            f'GRANT SELECT ON ALL TABLES IN SCHEMA "{fixture.control_schema}" TO "{role_by_kind["execution"]}"'
        )
        await fixture.connection.execute(
            f'GRANT USAGE ON SCHEMA "{fixture.source_schema}" TO "{role_by_kind["loading"]}"'
        )
        await fixture.connection.execute(
            f'GRANT SELECT ON ALL TABLES IN SCHEMA "{fixture.source_schema}" TO "{role_by_kind["loading"]}"'
        )
        parsed = urlsplit(os.environ["NETWORK_REGISTRY_TEST_DSN"].replace("postgresql+asyncpg://", "postgresql://"))
        connections = []
        try:
            for kind in ("custodian", "execution"):
                dsn = urlunsplit(
                    (
                        parsed.scheme,
                        role_by_kind[kind] + "@" + parsed.netloc.split("@")[-1],
                        parsed.path,
                        parsed.query,
                        "",
                    )
                )
                connections.append(await asyncpg.connect(dsn, password=password))
            yield SimpleNamespace(
                base=fixture,
                roles=role_by_kind,
                custodian=connections[0],
                execution=connections[1],
                runtime_roles=tuple(
                    sorted((role_by_kind["execution"], role_by_kind["loading"], fixture.roles["reader"]))
                ),
            )
        finally:
            for connection in connections:
                await connection.close()
            for identity in fixture.composition_ids:
                await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "network_composition_{identity.hex}" CASCADE')


@pytest.fixture
async def restricted_artifact_db(custom_db):
    """Keep generic retained-source read permissions explicit before native preparation."""
    async with _restricted_artifact_context(custom_db) as fixture:
        yield fixture


@pytest.fixture
async def restricted_bootstrap_artifact_db(bootstrap_db, serving_schema):
    """The admitted bootstrap grants only E, while the output requires the complete actor census."""
    base = SimpleNamespace(
        connection=bootstrap_db.connection,
        engine=bootstrap_db.engine,
        control_schema=serving_schema[1],
        source_schema=bootstrap_db.source_schema,
        roles=bootstrap_db.roles,
        composition_ids=[],
    )
    async with _restricted_artifact_context(base) as fixture:
        capture = await _bootstrap_prepare(
            bootstrap_db, await _bootstrap_specification(bootstrap_db), runtime_roles=(fixture.roles["execution"],)
        )
        base.base = capture.address_source
        fixture.bootstrap = capture
        yield fixture


async def _draft(fixture, command, actor):
    async with async_sessionmaker(fixture.engine)() as session, session.begin():
        return await apply_registry_record_command(
            session, command, actor, schema=fixture.control_schema, source_schema=fixture.source_schema
        )


async def _seed(fixture, *, system="manual"):
    actor = _actor()
    network = await _draft(fixture, _create("network"), actor)
    provider = await _draft(fixture, _provider(), actor)
    location_command = _location()
    first = await _draft(fixture, location_command, actor)
    second = await _draft(
        fixture,
        _location(
            fields={
                **location_command.fields,
                "address_json": {**location_command.fields["address_json"], "second_line": "Suite 3"},
            }
        ),
        actor,
    )
    provider_id = provider["record_id"] if system == "manual" else "1000000004"
    membership_command = _membership(
        network["record_id"], [_member(network["record_id"], provider_id, first["record_id"], system=system)]
    )
    membership = await _draft(fixture, membership_command, actor)
    approval = await _approve(
        fixture.connection,
        fixture.control_schema,
        await _command(fixture.connection, fixture.control_schema, network, provider, first, second, membership),
        actor,
    )
    return SimpleNamespace(
        actor=actor,
        network=network,
        provider=provider,
        first=first,
        second=second,
        membership=membership,
        membership_command=membership_command,
        location_command=location_command,
        revision=approval["approved_revision"],
    )


def _arguments(fixture, revision, **changes):
    composition_id = uuid4()
    fixture.composition_ids.append(composition_id)
    return {
        "composition_id": str(composition_id),
        "approved_revision": revision,
        "owner_role": fixture.roles["owner"],
        "runtime_roles": (fixture.roles["reader"],),
        "control_schema": fixture.control_schema,
        **changes,
    }


async def _prepare(fixture, revision, *, base=None, arguments=None):
    arguments = arguments or _arguments(fixture, revision)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        return await prepare_custom_address_source(fixture.connection, base or fixture.base, **arguments)


async def _verify(fixture, receipt):
    async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        return await verify_custom_address_source(fixture.connection, receipt)


async def test_manual_without_npi_selected_office_and_pending_correction(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    pending = replace(
        seed.location_command,
        operation="correct",
        expected_revision=1,
        fields={
            **seed.location_command.fields,
            "address_json": {**seed.location_command.fields["address_json"], "second_line": "Suite 99"},
        },
        idempotency_key=uuid4().hex,
    )
    await _draft(fixture, pending, seed.actor)
    receipt = await _prepare(fixture, seed.revision)
    namespace = '"' + receipt.address_source.schema_name + '"'
    addresses = await fixture.connection.fetch(
        f"SELECT * FROM {namespace}.entity_address_unified WHERE row_origin='network_custom'"
    )
    assert len(addresses) == receipt.custom_pair_count == 1
    address = addresses[0]
    assert (
        address["entity_type"] == "manual"
        and address["entity_id"] == seed.provider["record_id"]
        and address["npi"] is None
    )
    assert address["entity_name"] == seed.provider["record"]["display_name"] and address["type"] == "practice"
    assert address["second_line"] == "Suite 2" and address["address_key"] == UUID(
        seed.first["record"]["canonical_address_json"]["address_key"]
    )
    for column in (
        "address_sources",
        "source_record_ids",
        "aca_plan_array",
        "ptg_plan_array",
        "plans_network_array",
        "procedures_array",
        "medications_array",
        "canonical_network_ids",
        "taxonomy_array",
    ):
        assert address[column] == []
    bindings = await fixture.connection.fetch(f"SELECT * FROM {namespace}.provider_location_binding")
    assert len(bindings) == 1 and str(bindings[0]["location_id"]) == seed.first["record_id"]
    assert seed.second["record_id"] not in json.dumps([dict(binding) for binding in bindings], default=str)
    assert await fixture.connection.fetchval(f"SELECT count(*) FROM {namespace}.entity_address_unified") == 2
    assert await _verify(fixture, receipt) == receipt


@pytest.mark.parametrize("explicit_pin", [False, True])
async def test_known_retained_npi_reuses_exact_site(custom_db, explicit_pin):
    seed = await _seed(custom_db, system="npi")
    arguments = _arguments(custom_db, seed.revision)
    if explicit_pin:
        arguments["npi_source"] = PinnedAddressSource(custom_db.source_schema, "npi", "retained-npi-edition-a")
    receipt = await _prepare(custom_db, seed.revision, arguments=arguments)
    address = await custom_db.connection.fetchrow(
        f"SELECT * FROM \"{receipt.address_source.schema_name}\".entity_address_unified WHERE row_origin='network_custom'"
    )
    assert address["entity_type"] == "npi" and address["entity_id"] == "1000000004" and address["npi"] == 1000000004
    assert address["entity_name"] == "NPI 1000000004" and receipt.npi_source is not None
    assert receipt.npi_source.generation_id == (
        "retained-npi-edition-a" if explicit_pin else custom_db.base.generation_id
    )


async def test_latest_approved_replaces_custom_rows_from_retained_older_base(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    first = await _prepare(fixture, seed.revision)
    clear = replace(
        seed.membership_command,
        operation="correct",
        expected_revision=1,
        fields={"memberships_json": []},
        idempotency_key=uuid4().hex,
    )
    cleared = await _draft(fixture, clear, seed.actor)
    approval = await _approve(
        fixture.connection,
        fixture.control_schema,
        await _command(fixture.connection, fixture.control_schema, cleared),
        seed.actor,
    )
    second = await _prepare(fixture, approval["approved_revision"], base=first.address_source)
    assert second.custom_pair_count == 0
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{second.address_source.schema_name}".entity_address_unified'
        )
        == 1
    )
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{first.address_source.schema_name}".entity_address_unified'
        )
        == 2
    )


async def test_exact_replay_is_read_only_and_changed_recipe_rejected(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    arguments = _arguments(fixture, seed.revision)
    receipt = await _prepare(fixture, seed.revision, arguments=arguments)
    logged_queries = []
    fixture.connection.add_query_logger(logged_queries.append)
    try:
        assert await _prepare(fixture, seed.revision, arguments=arguments) == receipt
        await asyncio.sleep(0)
        assert not any(
            query.query.lstrip()
            .upper()
            .startswith(("CREATE", "ALTER", "INSERT", "DELETE", "UPDATE", "COMMENT", "GRANT", "REVOKE"))
            for query in logged_queries
        )
        with pytest.raises(NetworkCustomAddressSourceError, match="recipe differs"):
            await _prepare(
                fixture,
                seed.revision,
                base=replace(fixture.base, generation_id="different-edition"),
                arguments=arguments,
            )
    finally:
        fixture.connection.remove_query_logger(logged_queries.append)
    assert await _verify(fixture, receipt) == receipt


async def test_named_composition_keeps_fitted_carry_on_an_older_base(custom_db):
    from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout
    from process.network_custom_address_source import CustomAddressSourceArguments, prepare_recipe_address_source
    from process.registry_fhir_serving_preservation import _compact_carry_addresses
    from tests.test_registry_fhir_serving_preservation import receipt as fhir_receipt

    fixture = custom_db
    seed = await _seed(fixture)
    arguments = CustomAddressSourceArguments(**_arguments(fixture, seed.revision))
    base = f'"{fixture.source_schema}".entity_address_unified'
    async with fixture.connection.transaction(isolation="repeatable_read"):
        await fixture.connection.execute(f"CREATE TEMP TABLE carried_office ON COMMIT DROP AS SELECT * FROM {base}")
        await fixture.connection.execute("""ALTER TABLE carried_office ADD COLUMN payer_positive_logits jsonb;
          UPDATE carried_office SET location_key=repeat('b',64), payer_positive_logits='{"payer": 3}'::jsonb""")
        layout = CompactNetworkLayout(
            CompactAddressRelation("pg_temp", "network_slice_ref"),
            CompactAddressRelation(fixture.source_schema, fixture.base.table_name),
            (),
            CompactAddressRelation("pg_temp", "carried_office"),
        )
        logical, parameters = await _compact_carry_addresses(fixture.connection, layout, 1)
        assert not parameters
        assert await fixture.connection.fetchval(
            f"SELECT payer_positive_logits IS NULL FROM {logical} office WHERE location_key=repeat('a',64)"
        )
        proof = SimpleNamespace(
            address_query=f"SELECT * FROM {logical} office WHERE location_key=repeat('b',64)",
            binding_query="""SELECT 'npi'::text AS provider_system, entity_id AS provider_id,
                '11111111-1111-1111-1111-111111111111'::uuid AS location_id, location_key, entity_type, entity_id
                FROM carried_office""",
            address_arguments=(),
            receipt=fhir_receipt(),
        )
        composed = await prepare_recipe_address_source(fixture.connection, fixture.base, arguments, ((), None, proof))
        address_table = f'"{composed.address_source.schema_name}".entity_address_unified'
        assert (
            await fixture.connection.fetchval(
                f"SELECT payer_positive_logits->>'payer' FROM {address_table} WHERE location_key=repeat('b',64)"
            )
            == "3"
        )
        assert not await fixture.connection.fetchval(
            "SELECT EXISTS(SELECT FROM pg_attribute WHERE attrelid=$1::regclass "
            "AND attname='payer_positive_logits' AND NOT attisdropped)",
            base,
        )
        assert (
            await prepare_recipe_address_source(fixture.connection, fixture.base, arguments, ((), None, proof))
            == composed
        )
        await fixture.connection.execute(
            f"""UPDATE {address_table} SET payer_positive_logits='{{"payer": 4}}' WHERE location_key=repeat('b',64)"""
        )
        with pytest.raises(ValueError, match="address_version_conflict"):
            await prepare_recipe_address_source(fixture.connection, fixture.base, arguments, ((), None, proof))


async def test_historical_named_composition_still_verifies_without_weights(custom_db):
    from process.network_custom_address_source import _generation

    seed = await _seed(custom_db)
    arguments = _arguments(custom_db, seed.revision)
    composed = await _prepare(custom_db, seed.revision, arguments=arguments)
    schema = f'"{composed.address_source.schema_name}"'
    await custom_db.connection.execute(f"ALTER TABLE {schema}.entity_address_unified DROP COLUMN payer_positive_logits")
    with pytest.raises(NetworkCustomAddressSourceError, match="address shape differs"):
        await _verify(custom_db, composed)
    legacy = replace(composed, revision=7)
    generation = _generation(legacy)
    legacy = replace(
        legacy, generation_sha256=generation, address_source=replace(legacy.address_source, generation_id=generation)
    )
    document = await custom_db.connection.fetchval("SELECT quote_literal($1::text)", json.dumps(legacy.as_dict()))
    await custom_db.connection.execute(f"COMMENT ON SCHEMA {schema} IS {document}")
    assert await _verify(custom_db, legacy) == legacy
    assert await _prepare(custom_db, seed.revision, arguments=arguments) == legacy


async def _tampered_address_receipt(fixture, receipt, seed, tamper):
    """Apply one selected native corruption before the unchanged refusal assertion."""
    namespace = '"' + receipt.address_source.schema_name + '"'
    statements_by_tamper = {
        "comment": f"COMMENT ON SCHEMA {namespace} IS '{{}}'",
        "shape": f"ALTER TABLE {namespace}.entity_address_unified ADD COLUMN unexpected text",
        "weight_default": f"ALTER TABLE {namespace}.entity_address_unified ALTER COLUMN payer_positive_logits SET DEFAULT '{{}}'::jsonb",
        "manual_weights": f"UPDATE {namespace}.entity_address_unified SET payer_positive_logits='{{}}'::jsonb WHERE row_origin='network_custom'",
        "approved": f"UPDATE \"{fixture.control_schema}\".registry_approved_record SET record_json=jsonb_set(record_json,'{{display_name}}','\"Changed approved\"') WHERE record_kind='provider' AND approved_revision={seed.revision}",
    }
    if tamper.startswith("lookup_"):
        await fixture.connection.execute(f"DROP INDEX {namespace}.entity_address_unified_network_office_lookup")
        if tamper != "lookup_missing":
            columns = "address_key,npi"
            await fixture.connection.execute(
                f"CREATE INDEX entity_address_unified_network_office_lookup ON {namespace}.entity_address_unified({columns})"
            )
        return receipt
    if tamper == "binding_content":
        await fixture.connection.execute(f"UPDATE {namespace}.provider_location_binding SET entity_id='unresolved'")
        return receipt
    if tamper == "replace_heap":
        await fixture.connection.execute(
            f"ALTER TABLE {namespace}.provider_location_binding RENAME TO previous_binding"
        )
        await fixture.connection.execute(
            f"CREATE TABLE {namespace}.provider_location_binding (LIKE {namespace}.previous_binding INCLUDING ALL)"
        )
        return receipt
    if tamper == "address_content":
        await fixture.connection.execute(
            f"UPDATE {namespace}.entity_address_unified SET first_line='Changed' WHERE row_origin='network_custom'"
        )
        return receipt
    if tamper == "extra_binding":
        await fixture.connection.execute(f"""WITH extra AS MATERIALIZED (
          SELECT gen_random_uuid() AS location_id,encode(sha256(convert_to(gen_random_uuid()::text,'UTF8')),'hex') AS location_key
        ), copied AS (
          INSERT INTO {namespace}.entity_address_unified
          SELECT (jsonb_populate_record(NULL::{namespace}.entity_address_unified,
            to_jsonb(address)||jsonb_build_object('location_key',extra.location_key))).*
          FROM {namespace}.entity_address_unified address CROSS JOIN extra
          WHERE address.row_origin='network_custom' LIMIT 1 RETURNING location_key,entity_type,entity_id
        ) INSERT INTO {namespace}.provider_location_binding
          SELECT binding.provider_system,binding.provider_id,extra.location_id,copied.location_key,
            copied.entity_type,copied.entity_id FROM {namespace}.provider_location_binding binding CROSS JOIN extra
          JOIN copied ON (copied.entity_type,copied.entity_id)=(binding.entity_type,binding.entity_id) LIMIT 1""")
        return receipt
    if tamper == "edition":
        receipt = replace(receipt, address_source=replace(receipt.address_source, generation_id="f" * 64))
        return receipt
    await fixture.connection.execute(statements_by_tamper[tamper])
    return receipt


@pytest.mark.parametrize(
    "tamper",
    [
        "binding_content",
        "replace_heap",
        "address_content",
        "extra_binding",
        "edition",
        "comment",
        "shape",
        "weight_default",
        "manual_weights",
        "approved",
        "lookup_missing",
        "lookup_shape",
    ],
)
async def test_native_tampering_rejected(custom_db, tamper):
    fixture = custom_db
    seed = await _seed(fixture)
    receipt = await _prepare(fixture, seed.revision)
    receipt = await _tampered_address_receipt(fixture, receipt, seed, tamper)
    with pytest.raises(NetworkCustomAddressSourceError):
        await _verify(fixture, receipt)


async def test_exact_office_lookup_prepared_before_freeze_uses_native_index(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    await fixture.connection.execute(
        f'''INSERT INTO "{fixture.source_schema}".entity_address_unified
        (location_key,entity_type,entity_id,npi,checksum,type,address_precision,address_key)
        SELECT md5(ordinal::text)||md5(ordinal::text),'npi',(1000000004+ordinal)::text,
        1000000004+ordinal,ordinal,'practice','street',md5(ordinal::text)::uuid
        FROM generate_series(1,10000) ordinal'''
    )
    receipt = await _prepare(fixture, seed.revision)
    from process.network_custom_address_source import _office_lookup_shape

    await _office_lookup_shape(fixture.connection, receipt.address_source.schema_name)
    assert receipt.as_dict()["revision"] == 8
    plan = await fixture.connection.fetchval(
        f'''EXPLAIN(FORMAT JSON) SELECT location_key FROM "{receipt.address_source.schema_name}".entity_address_unified
        WHERE npi=$1 AND address_key=$2 AND entity_type='npi' AND entity_id=$3
          AND type='practice' AND address_precision='street' AND inferred_npi IS NULL''',
        1000004004,
        UUID("1bd69c7df3112fb9a584fbd9edfc6c90"),
        "1000004004",
    )
    assert "entity_address_unified_network_office_lookup" in plan
    assert (
        await fixture.connection.fetchval(
            f'''SELECT location_key FROM "{receipt.address_source.schema_name}".entity_address_unified
        WHERE npi=1000004004 AND address_key='1bd69c7df3112fb9a584fbd9edfc6c90'::uuid'''
        )
        == "1bd69c7df3112fb9a584fbd9edfc6c90" * 2
    )
    assert await _verify(fixture, receipt) == receipt


async def test_named_source_preparation_preserves_caller_rollback(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    arguments = _arguments(fixture, seed.revision)
    transaction = fixture.connection.transaction(isolation="repeatable_read")
    await transaction.start()
    receipt = await prepare_custom_address_source(fixture.connection, fixture.base, **arguments)
    await transaction.rollback()
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1)", receipt.address_source.schema_name) is None


async def test_runtime_role_cannot_write_or_replace(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    receipt = await _prepare(fixture, seed.revision)
    namespace = '"' + receipt.address_source.schema_name + '"'
    await fixture.connection.execute(f'SET ROLE "{fixture.roles["reader"]}"')
    try:
        assert await fixture.connection.fetchval(f"SELECT count(*) FROM {namespace}.entity_address_unified") == 2
        for statement in (
            f"UPDATE {namespace}.entity_address_unified SET first_line='Changed'",
            f"CREATE TABLE {namespace}.extra(id int)",
            f"DROP TABLE {namespace}.provider_location_binding",
        ):
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await fixture.connection.execute(statement)
    finally:
        await fixture.connection.execute("RESET ROLE")


@pytest.mark.parametrize(
    ("field", "value"), [("provider_system", "provider_directory"), ("provider_system", None), ("provider_id", None)]
)
async def test_invalid_custom_pair_is_unresolved(custom_db, field, value):
    fixture = custom_db
    seed = await _seed(fixture)
    await fixture.connection.execute(
        f"""UPDATE "{fixture.control_schema}".registry_approved_record
            SET record_json=jsonb_set(record_json,ARRAY['memberships_json','0',$2::text],$3::jsonb)
            WHERE record_kind='membership' AND approved_revision=$1""",
        seed.revision,
        field,
        json.dumps(value),
    )
    arguments = _arguments(fixture, seed.revision)
    with pytest.raises(NetworkCustomAddressUnresolved):
        await _prepare(fixture, seed.revision, arguments=arguments)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_composition_" + UUID(arguments["composition_id"]).hex
        )
        is None
    )


async def test_retained_bindings_need_one_exact_match(serving_schema):
    connection, schema, _ = serving_schema
    control = f'"{schema}"'
    member_by_field = {
        "provider_system": "provider_directory",
        "provider_id": "1000000004",
        "location_id": str(UUID(int=0xAB)),
    }
    members = [
        member_by_field,
        {**member_by_field, "provider_system": "npi"},
        {**member_by_field, "provider_id": "another-provider"},
        {**member_by_field, "location_id": str(UUID(int=0xCD))},
    ]
    last = members[-1]
    insert = f"""INSERT INTO {control}.registry_approved_record
        (approved_revision,record_kind,record_key,record_revision,custom_revision,record_json) VALUES(7,$1,$2,1,1,$3)"""
    await connection.execute(insert, "membership", "head", json.dumps({"archived": False, "memberships_json": members}))
    bindings = [*members[:-1], {**last, "location_id": last["location_id"].upper()}, {**last, "archived": True}]
    await connection.executemany(
        insert,
        [
            ("site_binding", str(index), json.dumps({"archived": False, **binding}))
            for index, binding in enumerate(bindings)
        ],
    )
    with pytest.raises(NetworkCustomAddressUnresolved):
        await _approved_identity(connection, control, 7, retained=True)
    active = json.dumps({"archived": False, **last})
    await connection.execute(insert, "site_binding", "exact", active)
    summary = await _approved_identity(connection, control, 7, retained=True)
    assert (summary["pairs"], summary["npi_pairs"], summary["unresolved"]) == (4, 0, 0)
    await connection.execute(insert, "site_binding", "duplicate", active)
    with pytest.raises(NetworkCustomAddressUnresolved):
        await _approved_identity(connection, control, 7, retained=True)


async def test_isolation_and_revision_are_explicit(custom_db):
    seed = await _seed(custom_db)
    arguments = _arguments(custom_db, seed.revision)
    with pytest.raises(NetworkCustomAddressSourceError, match="repeatable-read"):
        async with custom_db.connection.transaction():
            await prepare_custom_address_source(custom_db.connection, custom_db.base, **arguments)
    with pytest.raises(NetworkCustomAddressSourceError, match="Approved revision"):
        await _prepare(custom_db, seed.revision, arguments={**arguments, "approved_revision": seed.revision - 1})


async def _logged_prepare(fixture, revision):
    logged_queries = []
    fixture.connection.add_query_logger(logged_queries.append)
    try:
        receipt = await _prepare(fixture, revision)
        await asyncio.sleep(0)
        return receipt, len(logged_queries)
    finally:
        fixture.connection.remove_query_logger(logged_queries.append)


async def test_bulk_approved_pairs_have_fixed_native_query_count(custom_db):
    """Expand the actual approved-map fixture natively; no draft heads participate."""
    fixture = custom_db
    seed = await _seed(fixture)
    # Warm the native driver type cache before comparing application query counts.
    await _prepare(fixture, seed.revision)
    small, small_count = await _logged_prepare(fixture, seed.revision)
    await fixture.connection.execute(
        f'''WITH identities AS (SELECT gen_random_uuid()::text AS provider_id FROM generate_series(1,4999)),
        added AS (INSERT INTO "{fixture.control_schema}".registry_approved_record
          (approved_revision,record_kind,record_key,record_revision,custom_revision,record_json)
          SELECT original.approved_revision,'provider',identities.provider_id,original.record_revision,
                 original.custom_revision,jsonb_set(original.record_json,'{{provider_id}}',to_jsonb(identities.provider_id))
          FROM identities CROSS JOIN "{fixture.control_schema}".registry_approved_record original
          WHERE original.approved_revision=$1 AND original.record_kind='provider' RETURNING record_key)
        UPDATE "{fixture.control_schema}".registry_approved_record membership
        SET record_json=jsonb_set(membership.record_json,'{{memberships_json}}',
          membership.record_json->'memberships_json'||(SELECT jsonb_agg(jsonb_set(
            membership.record_json->'memberships_json'->0,'{{provider_id}}',to_jsonb(record_key))) FROM added))
        WHERE membership.approved_revision=$1 AND membership.record_kind='membership' ''',
        seed.revision,
    )
    large, large_count = await _logged_prepare(fixture, seed.revision)
    assert small.custom_pair_count == 1 and large.custom_pair_count == 5000
    assert small_count == large_count
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{large.address_source.schema_name}".provider_location_binding'
        )
        == 5000
    )


async def test_native_identity_collision_rolls_back_whole_artifact(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    await fixture.connection.execute(
        f'''UPDATE "{fixture.source_schema}".entity_address_unified SET location_key=
        encode(sha256(convert_to(jsonb_build_array('network_custom','manual',$1::text,$2::uuid)::text,'UTF8')),'hex')''',
        seed.provider["record_id"],
        UUID(seed.first["record_id"]),
    )
    arguments = _arguments(fixture, seed.revision)
    with pytest.raises(NetworkCustomAddressSourceError, match="native preparation"):
        await _prepare(fixture, seed.revision, arguments=arguments)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_composition_" + UUID(arguments["composition_id"]).hex
        )
        is None
    )
    assert (
        await fixture.connection.fetchval(f'SELECT count(*) FROM "{fixture.source_schema}".entity_address_unified') == 1
    )


async def test_missing_retained_npi_rolls_back_artifact(custom_db):
    fixture = custom_db
    seed = await _seed(fixture, system="npi")
    await fixture.connection.execute(f'DELETE FROM "{fixture.source_schema}".npi')
    arguments = _arguments(fixture, seed.revision)
    with pytest.raises(NetworkCustomAddressUnresolved, match="source NPI"):
        await _prepare(fixture, seed.revision, arguments=arguments)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_composition_" + UUID(arguments["composition_id"]).hex
        )
        is None
    )


async def _create_bootstrap_parents(engine, source_schema):
    """Apply actual generation migrations before creating the two mutable heaps."""
    async with engine.begin() as setup:
        for filename in (
            "20260914100000_entity_address_result_generation.py",
            "20260914120000_npi_result_generation.py",
            "20261114160000_npi_named_generation.py",
        ):
            migration_path = Path(__file__).parents[1] / "alembic/versions" / filename
            module_spec = importlib.util.spec_from_file_location(filename, migration_path)
            migration = importlib.util.module_from_spec(module_spec)
            module_spec.loader.exec_module(migration)

            def upgrade(sync_connection, migration=migration):
                with Operations.context(MigrationContext.configure(sync_connection)):
                    migration.upgrade()

            await setup.run_sync(upgrade)
        for model in (EntityAddressUnified, NPIData):
            table = model.__table__.to_metadata(MetaData(), schema=source_schema)
            await setup.run_sync(lambda sync, table=table: table.create(sync))


@pytest.fixture
async def bootstrap_db(serving_schema, monkeypatch):
    """Initialize real generation-zero migrations before loading mutable parents."""
    connection, _, engine = serving_schema
    token = uuid4().hex
    source_schema = "bootstrap_parent_" + token
    roles_by_kind = {kind: "bootstrap_" + kind + "_" + token for kind in ("owner", "loader", "reader", "publisher")}
    created_roles, bootstrap_ids = [], []
    try:
        for extension in ("intarray", "btree_gin", "btree_gist", "postgis"):
            await connection.execute(f"CREATE EXTENSION IF NOT EXISTS {extension} WITH SCHEMA public")
        for role_name in roles_by_kind.values():
            created_roles.append(role_name)
            await connection.execute(f'CREATE ROLE "{role_name}" NOLOGIN')
        database_name = await connection.fetchval("SELECT quote_ident(current_database())")
        for kind in ("owner", "publisher"):
            await connection.execute(f'GRANT CREATE ON DATABASE {database_name} TO "{roles_by_kind[kind]}"')
        await connection.execute(
            f'GRANT "{roles_by_kind["loader"]}","{roles_by_kind["owner"]}" TO "{roles_by_kind["publisher"]}"'
        )
        await connection.execute(f'CREATE SCHEMA "{source_schema}"')
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", source_schema)
        monkeypatch.delenv("DB_SCHEMA", raising=False)
        await _create_bootstrap_parents(engine, source_schema)
        await connection.execute(f'ALTER SCHEMA "{source_schema}" OWNER TO "{roles_by_kind["loader"]}"')
        for table_name in (
            "entity_address_unified",
            "npi",
            "entity_address_result_generation",
            "npi_result_generation",
        ):
            await connection.execute(f'ALTER TABLE "{source_schema}".{table_name} OWNER TO "{roles_by_kind["loader"]}"')
        await connection.execute(f'''INSERT INTO "{source_schema}".entity_address_unified
          (location_key,entity_type,entity_id,npi,checksum,type,first_line)
          VALUES(repeat('a',64),'npi','1000000004',1000000004,1,'practice','123 Example Street')''')
        await connection.execute(
            f"INSERT INTO \"{source_schema}\".npi(npi,provider_first_name) VALUES(1000000004,'Example')"
        )
        yield SimpleNamespace(
            connection=connection,
            engine=engine,
            source_schema=source_schema,
            roles=roles_by_kind,
            bootstrap_ids=bootstrap_ids,
        )
    finally:
        await connection.execute("RESET ROLE")
        for identity in bootstrap_ids:
            namespace = "network_bootstrap_" + identity.hex
            await connection.execute(f'DROP SCHEMA IF EXISTS "{namespace}" CASCADE')
            assert await connection.fetchval("SELECT to_regnamespace($1)", namespace) is None
        await connection.execute(f'DROP SCHEMA IF EXISTS "{source_schema}" CASCADE')
        for role_name in reversed(created_roles):
            await connection.execute(f'DROP OWNED BY "{role_name}"')
            await connection.execute(f'DROP ROLE "{role_name}"')
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=ANY($1::text[]))", created_roles
        )


async def _bootstrap_specification(fixture):
    identity = uuid4()
    fixture.bootstrap_ids.append(identity)
    return NetworkBootstrapSourceSpecification(str(identity), fixture.source_schema, fixture.source_schema)


async def _bootstrap_prepare(fixture, specification, *, runtime_roles=None):
    async with fixture.connection.transaction(isolation="repeatable_read"):
        return await prepare_network_bootstrap_sources(
            fixture.connection,
            specification,
            owner_role=fixture.roles["owner"],
            runtime_roles=runtime_roles or tuple(sorted((fixture.roles["loader"], fixture.roles["reader"]))),
        )


async def _assert_bootstrap_read_only(fixture, namespace):
    """The ordinary loader may read, but cannot alter a closed artifact."""
    await fixture.connection.execute(f'SET ROLE "{fixture.roles["loader"]}"')
    try:
        for statement in (
            f"UPDATE {namespace}.npi SET provider_first_name='Forbidden'",
            f"CREATE TABLE {namespace}.extra(id int)",
            f"DROP TABLE {namespace}.npi",
        ):
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await fixture.connection.execute(statement)
    finally:
        await fixture.connection.execute("RESET ROLE")


async def _assert_bootstrap_exact_replay(fixture, specification, receipt):
    """Replay the same receipt without issuing a mutation statement."""
    statements = []
    fixture.connection.add_query_logger(statements.append)
    try:
        assert await _bootstrap_prepare(fixture, specification) == receipt
        await asyncio.sleep(0)
        assert not any(
            query.query.lstrip()
            .upper()
            .startswith(("CREATE", "ALTER", "INSERT", "UPDATE", "COMMENT", "GRANT", "REVOKE"))
            for query in statements
        )
    finally:
        fixture.connection.remove_query_logger(statements.append)


async def test_bootstrap_same_snapshot_allows_concurrent_parent_writes_and_exact_replay(bootstrap_db, monkeypatch):
    """Loader writes commit during capture while both copied heaps retain one old snapshot."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    captured = asyncio.Event()
    written = asyncio.Event()
    original_content = bootstrap._content

    async def capture_content(connection, schema_name, table_name):
        if schema_name == fixture.source_schema and table_name == "entity_address_unified":
            captured.set()
            await asyncio.wait_for(written.wait(), 3)
        return await original_content(connection, schema_name, table_name)

    monkeypatch.setattr(bootstrap, "_content", capture_content)
    prepared = asyncio.create_task(_bootstrap_prepare(fixture, specification))
    await asyncio.wait_for(captured.wait(), 3)
    async with fixture.engine.begin() as writer:
        from sqlalchemy import text

        await writer.execute(text(f'SET LOCAL ROLE "{fixture.roles["loader"]}"'))
        await writer.execute(
            text(f'''UPDATE "{fixture.source_schema}".entity_address_unified SET first_line='Changed Street' ''')
        )
        await writer.execute(text(f'''UPDATE "{fixture.source_schema}".npi SET provider_first_name='Changed' '''))
        assert (
            await writer.execute(
                text("SELECT to_regnamespace(:namespace)"),
                {"namespace": "network_bootstrap_" + UUID(specification.bootstrap_id).hex},
            )
        ).scalar() is None
    written.set()
    receipt = await asyncio.wait_for(prepared, 5)
    namespace = '"' + receipt.address_source.schema_name + '"'
    assert (
        await fixture.connection.fetchval(f"SELECT first_line FROM {namespace}.entity_address_unified")
        == "123 Example Street"
    )
    assert await fixture.connection.fetchval(f"SELECT provider_first_name FROM {namespace}.npi") == "Example"
    assert [(parent.schema_name, parent.table_name) for parent in receipt.parent_receipts] == [
        (fixture.source_schema, "entity_address_unified"),
        (fixture.source_schema, "npi"),
    ]
    await _assert_bootstrap_exact_replay(fixture, specification, receipt)
    async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        await fixture.connection.execute(f'SET LOCAL ROLE "{fixture.roles["reader"]}"')
        assert await verify_network_bootstrap_sources(fixture.connection, receipt) == receipt
    await _assert_bootstrap_read_only(fixture, namespace)


async def test_bootstrap_preserves_appended_network_column_and_exact_native_shape(bootstrap_db):
    """A column appended by an additive migration retains all named payload values."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    parent = f'"{fixture.source_schema}".entity_address_unified'
    await fixture.connection.execute(f"UPDATE {parent} SET canonical_network_ids=ARRAY[7,11]")
    await fixture.connection.execute(f"ALTER TABLE {parent} RENAME COLUMN canonical_network_ids TO prior_network_ids")
    await fixture.connection.execute(
        f"ALTER TABLE {parent} ADD COLUMN canonical_network_ids integer[] NOT NULL DEFAULT '{{}}'::integer[]"
    )
    await fixture.connection.execute(f"UPDATE {parent} SET canonical_network_ids=prior_network_ids")
    await fixture.connection.execute(f"ALTER TABLE {parent} DROP COLUMN prior_network_ids")
    specification = await _bootstrap_specification(fixture)
    parent_shape = await bootstrap._shape(fixture.connection, fixture.source_schema, "entity_address_unified")
    parent_columns = tuple(name for name, _ in parent_shape)
    assert parent_columns[-1] == "canonical_network_ids"
    assert parent_columns != tuple(EntityAddressUnified.__table__.columns.keys())
    parent_index = await fixture.connection.fetchval(
        "SELECT indexrelid::bigint FROM pg_index WHERE indrelid=to_regclass($1) AND indisprimary",
        parent,
    )
    receipt = await _bootstrap_prepare(fixture, specification)
    assert (
        await bootstrap._shape(fixture.connection, receipt.address_source.schema_name, "entity_address_unified")
        == parent_shape
    )
    assert receipt.specification == specification
    assert (
        await fixture.connection.fetchval(
            "SELECT indexrelid::bigint FROM pg_index WHERE indrelid=to_regclass($1) AND indisprimary",
            parent,
        )
        == parent_index
    )
    for table_name in ("entity_address_unified", "npi"):
        assert await fixture.connection.fetchval(f"""SELECT NOT EXISTS(
          (SELECT to_jsonb(original) FROM "{fixture.source_schema}".{table_name} original
           EXCEPT ALL SELECT to_jsonb(retained) FROM "{receipt.address_source.schema_name}".{table_name} retained)
          UNION ALL
          (SELECT to_jsonb(retained) FROM "{receipt.address_source.schema_name}".{table_name} retained
           EXCEPT ALL SELECT to_jsonb(original) FROM "{fixture.source_schema}".{table_name} original))""")
    assert await fixture.connection.fetchval(
        f'SELECT canonical_network_ids FROM "{receipt.address_source.schema_name}".entity_address_unified'
    ) == [7, 11]
    assert await _bootstrap_prepare(fixture, specification) == receipt
    async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        await fixture.connection.execute(f'SET LOCAL ROLE "{fixture.roles["reader"]}"')
        assert await verify_network_bootstrap_sources(fixture.connection, receipt) == receipt
    await _assert_bootstrap_read_only(fixture, '"' + receipt.address_source.schema_name + '"')


@pytest.mark.parametrize("invalid", ["missing", "extra", "type", "array_type", "varchar_typmod", "numeric_typmod"])
async def test_bootstrap_rejects_named_column_or_type_drift_before_capture(bootstrap_db, invalid):
    fixture = bootstrap_db
    parent = f'"{fixture.source_schema}".entity_address_unified'
    statement_by_invalid = {
        "missing": f"ALTER TABLE {parent} DROP COLUMN city_name",
        "extra": f"ALTER TABLE {parent} ADD COLUMN unexpected_column text",
        "type": f"ALTER TABLE {parent} ALTER COLUMN source_count TYPE bigint",
        "array_type": f"ALTER TABLE {parent} ALTER COLUMN canonical_network_ids TYPE bigint[]",
        "varchar_typmod": f"ALTER TABLE {parent} ALTER COLUMN entity_name TYPE varchar(255)",
        "numeric_typmod": f"ALTER TABLE {parent} ALTER COLUMN lat TYPE numeric(12,8)",
    }
    await fixture.connection.execute(statement_by_invalid[invalid])
    specification = await _bootstrap_specification(fixture)
    with pytest.raises(NetworkBootstrapSourceError, match="Parent model (shape|type) differs"):
        await _bootstrap_prepare(fixture, specification)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
        )
        is None
    )


async def test_bootstrap_rejects_duplicate_column_metadata(bootstrap_db, monkeypatch):
    """The admission check rejects duplicate names even in malformed catalog metadata."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    original_shape = bootstrap._shape

    async def duplicate_shape(connection, schema_name, table_name):
        columns = await original_shape(connection, schema_name, table_name)
        return columns[:-1] + (columns[0],) if schema_name == fixture.source_schema else columns

    monkeypatch.setattr(bootstrap, "_shape", duplicate_shape)
    with pytest.raises(NetworkBootstrapSourceError, match="Parent model shape differs"):
        await _bootstrap_prepare(fixture, specification)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
        )
        is None
    )


@pytest.mark.parametrize("tamper", ["content", "missing_heap", "receipt", "receipt_scalar"])
async def test_bootstrap_native_tamper_denied(bootstrap_db, tamper):
    fixture = bootstrap_db
    receipt = await _bootstrap_prepare(fixture, await _bootstrap_specification(fixture))
    namespace = '"' + receipt.address_source.schema_name + '"'
    statements_by_tamper = {
        "content": f"UPDATE {namespace}.npi SET provider_first_name='Tampered'",
        "missing_heap": f"ALTER TABLE {namespace}.npi RENAME TO previous_npi",
        "receipt": f"COMMENT ON SCHEMA {namespace} IS '{{}}'",
        "receipt_scalar": f"COMMENT ON SCHEMA {namespace} IS 'null'",
    }
    await fixture.connection.execute(statements_by_tamper[tamper])
    with pytest.raises(ValueError):
        async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
            await verify_network_bootstrap_sources(fixture.connection, receipt)


async def test_bootstrap_rollback_fault_and_retry(bootstrap_db, monkeypatch):
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    original_content = bootstrap._content

    async def failed_content(connection, schema_name, table_name):
        if schema_name.startswith("network_bootstrap_") and table_name == "npi":
            raise RuntimeError("isolated copy failure")
        return await original_content(connection, schema_name, table_name)

    monkeypatch.setattr(bootstrap, "_content", failed_content)
    with pytest.raises(RuntimeError, match="isolated copy failure"):
        await _bootstrap_prepare(fixture, specification)
    namespace = "network_bootstrap_" + UUID(specification.bootstrap_id).hex
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1)", namespace) is None
    monkeypatch.setattr(bootstrap, "_content", original_content)
    with pytest.raises(RuntimeError, match="caller rollback"):
        async with fixture.connection.transaction(isolation="repeatable_read"):
            receipt = await prepare_network_bootstrap_sources(
                fixture.connection,
                specification,
                owner_role=fixture.roles["owner"],
                runtime_roles=tuple(sorted((fixture.roles["loader"], fixture.roles["reader"]))),
            )
            raise RuntimeError("caller rollback")
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1)", receipt.address_source.schema_name) is None
    assert await _bootstrap_prepare(fixture, specification)


@pytest.mark.parametrize("invalid", ["generation", "lineage", "isolation"])
async def test_bootstrap_parent_admission_rejected_before_capture(bootstrap_db, invalid):
    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    assignment = {
        "generation": "local_generation=1",
        "lineage": "local_lineage_id='00000000-0000-0000-0000-000000000000'",
    }.get(invalid)
    if assignment:
        await fixture.connection.execute(
            f'UPDATE "{fixture.source_schema}".entity_address_result_generation SET {assignment}'
        )
    with pytest.raises((ValueError, RuntimeError)):
        if invalid == "isolation":
            async with fixture.connection.transaction():
                await prepare_network_bootstrap_sources(
                    fixture.connection,
                    specification,
                    owner_role=fixture.roles["owner"],
                    runtime_roles=tuple(sorted((fixture.roles["loader"], fixture.roles["reader"]))),
                )
        else:
            await _bootstrap_prepare(fixture, specification)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
        )
        is None
    )


async def test_bootstrap_bulk_query_count_and_native_content_parity(bootstrap_db):
    from sqlalchemy import text

    fixture = bootstrap_db

    # Initialize asyncpg's native result codecs before comparing application SQL.
    await fixture.connection.fetch(f'SELECT * FROM "{fixture.source_schema}".entity_address_result_generation')
    await fixture.connection.fetch(f'SELECT * FROM "{fixture.source_schema}".npi_result_generation')
    for table_name in ("entity_address_unified", "npi"):
        await fixture.connection.fetch(f'SELECT * FROM "{fixture.source_schema}".{table_name} LIMIT 0')

    async def counted_capture():
        specification = await _bootstrap_specification(fixture)
        statements = []
        fixture.connection.add_query_logger(statements.append)
        try:
            receipt = await _bootstrap_prepare(fixture, specification)
            await asyncio.sleep(0)
            return receipt, [query.query for query in statements]
        finally:
            fixture.connection.remove_query_logger(statements.append)

    small, small_queries = await counted_capture()
    async with fixture.engine.begin() as writer:
        await writer.execute(
            text(f'''INSERT INTO "{fixture.source_schema}".npi(npi,provider_first_name)
            SELECT 2000000000+ordinal,'Synthetic' FROM generate_series(1,999) ordinal''')
        )
        await writer.execute(
            text(f'''INSERT INTO "{fixture.source_schema}".entity_address_unified
            (location_key,entity_type,entity_id,npi,checksum,type,first_line)
            SELECT encode(sha256(convert_to(ordinal::text,'UTF8')),'hex'),'npi',
              (2000000000+ordinal)::text,2000000000+ordinal,ordinal,'practice','Synthetic Street'
            FROM generate_series(1,999) ordinal''')
        )
    large, large_queries = await counted_capture()
    assert [parent.row_count for parent in small.parent_receipts] == [1, 1]
    assert [parent.row_count for parent in large.parent_receipts] == [1000, 1000]
    assert len(small_queries) == len(large_queries), [query for query in small_queries if query not in large_queries]
    assert large.generation_sha256 != small.generation_sha256
    namespace = '"' + large.address_source.schema_name + '"'
    assert await fixture.connection.fetchval(f'''SELECT NOT EXISTS(
      SELECT to_jsonb(parent) FROM "{fixture.source_schema}".npi parent
      EXCEPT ALL SELECT to_jsonb(captured) FROM {namespace}.npi captured)''')


async def test_bootstrap_cancellation_rolls_back_native_copy_and_caller_savepoint_survives(bootstrap_db, monkeypatch):
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    copying = asyncio.Event()
    original_content = bootstrap._content

    async def interrupted_content(connection, schema_name, table_name):
        if schema_name.startswith("network_bootstrap_"):
            copying.set()
            await connection.execute("SELECT pg_sleep(30)")
        return await original_content(connection, schema_name, table_name)

    monkeypatch.setattr(bootstrap, "_content", interrupted_content)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        await fixture.connection.execute("CREATE TEMP TABLE bootstrap_caller_marker(value int) ON COMMIT DROP")
        await fixture.connection.execute("INSERT INTO bootstrap_caller_marker VALUES(9)")
        capture = asyncio.create_task(
            prepare_network_bootstrap_sources(
                fixture.connection,
                specification,
                owner_role=fixture.roles["owner"],
                runtime_roles=tuple(sorted((fixture.roles["loader"], fixture.roles["reader"]))),
            )
        )
        await asyncio.wait_for(copying.wait(), 3)
        capture.cancel()
        with pytest.raises(asyncio.CancelledError):
            await capture
        assert await fixture.connection.fetchval("SELECT value FROM bootstrap_caller_marker") == 9
        assert (
            await fixture.connection.fetchval(
                "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
            )
            is None
        )
    monkeypatch.setattr(bootstrap, "_content", original_content)
    assert await _bootstrap_prepare(fixture, specification)


async def test_bootstrap_closes_applied_default_grants_and_avoids_redundant_fresh_hashes(bootstrap_db, monkeypatch):
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    creator = await fixture.connection.fetchval("SELECT current_user::text")
    await fixture.connection.execute(f'ALTER DEFAULT PRIVILEGES FOR ROLE "{creator}" GRANT UPDATE ON TABLES TO PUBLIC')
    original_content = bootstrap._content
    scanned_tables = []

    async def counted_content(connection, schema_name, table_name):
        scanned_tables.append((schema_name, table_name))
        return await original_content(connection, schema_name, table_name)

    monkeypatch.setattr(bootstrap, "_content", counted_content)
    specification = await _bootstrap_specification(fixture)
    receipt = await _bootstrap_prepare(fixture, specification)
    assert len(scanned_tables) == 4
    assert sum(schema_name == fixture.source_schema for schema_name, _ in scanned_tables) == 2
    scanned_tables.clear()
    assert await _bootstrap_prepare(fixture, specification) == receipt
    assert scanned_tables == [
        (receipt.address_source.schema_name, "entity_address_unified"),
        (receipt.npi_source.schema_name, "npi"),
    ]
    async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        assert await verify_network_bootstrap_sources(fixture.connection, receipt) == receipt
    assert await fixture.connection.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pg_default_acl d CROSS JOIN LATERAL aclexplode(d.defaclacl) a WHERE d.defaclrole=(SELECT oid FROM pg_roles WHERE rolname=$1) AND a.grantee=0 AND a.privilege_type='UPDATE')",
        creator,
    )


class BootstrapCopyConnection:
    """Delegate every database operation while observing actual native COPY calls."""

    def __init__(self, connection, *, failure=None, copying=None):
        self.connection = connection
        self.failure = failure
        self.copying = copying
        self.exports = []
        self.imports = []
        self.import_bytes = []

    def __getattr__(self, name):
        return getattr(self.connection, name)

    async def copy_from_query(self, query, *arguments, **options):
        """Execute binary export before injecting a native accounting failure."""
        status = await self.connection.copy_from_query(query, *arguments, **options)
        self.exports.append((query, status))
        if self.failure == "export_count":
            return "COPY 0"
        if self.failure == "export_error":
            await self.connection.execute("SELECT 1/0")
        return status

    async def copy_to_table(self, table_name, **options):
        """Execute binary import before testing rollback of writes and open spools."""
        copy_file = options["source"]
        start = copy_file.tell()
        copy_file.seek(0, 2)
        self.import_bytes.append(copy_file.tell())
        copy_file.seek(start)
        status = await self.connection.copy_to_table(table_name, **options)
        self.imports.append((table_name, status))
        if self.failure == "import_count":
            return "COPY 0"
        if self.failure == "import_error":
            await self.connection.execute("SELECT 1/0")
        if self.copying is not None:
            self.copying.set()
            await self.connection.execute("SELECT pg_sleep(30)")
        return status


async def _seed_bootstrap_copy_rows(fixture):
    """Load wide strings, full arrays and null fields through actual native columns."""
    namespace = '"' + fixture.source_schema + '"'
    await fixture.connection.execute(f"""INSERT INTO {namespace}.entity_address_unified
      (location_key,entity_type,entity_id,npi,checksum,type,first_line,second_line,
       plans_network_array,procedures_array,medications_array,canonical_network_ids)
      SELECT encode(sha256(convert_to(ordinal::text,'UTF8')),'hex'),'npi',
       (2000000000+ordinal)::text,2000000000+ordinal,ordinal,'practice',repeat('A',1024),
       CASE WHEN ordinal%2=0 THEN NULL ELSE 'Suite 2' END,
       ARRAY[42,73],ARRAY[123,456],ARRAY[789],ARRAY[7,8]
      FROM generate_series(1,5) ordinal""")
    await fixture.connection.execute(f"""INSERT INTO {namespace}.npi
      (npi,provider_organization_name,provider_first_name,search_taxonomy_codes,do_business_as)
      SELECT 2000000000+ordinal,repeat('B',2048),NULL,
       ARRAY['207Q00000X','207R00000X'],ARRAY['Example name','Second name']
      FROM generate_series(1,5) ordinal""")


def _observe_bootstrap_spools(monkeypatch, bootstrap):
    """Retain only file handles so every success and failure can prove closure."""
    original_temporary_file = bootstrap.tempfile.TemporaryFile
    spools = []

    def tracked_temporary_file(*arguments, **options):
        copy_file = original_temporary_file(*arguments, **options)
        spools.append(copy_file)
        return copy_file

    monkeypatch.setattr(bootstrap.tempfile, "TemporaryFile", tracked_temporary_file)
    return spools


async def _bootstrap_copy_proxy_prepare(fixture, specification, proxy):
    """Use the real caller RR transaction and publisher role with an observed driver."""
    async with fixture.connection.transaction(isolation="repeatable_read"):
        return await prepare_network_bootstrap_sources(
            proxy,
            specification,
            owner_role=fixture.roles["owner"],
            runtime_roles=tuple(sorted((fixture.roles["loader"], fixture.roles["reader"]))),
        )


@pytest.mark.parametrize("refusal", [None, "before_import", "after_import", "cancel_after_import"])
async def test_native_binary_copy_import_admission_boundaries(bootstrap_db, monkeypatch, refusal):
    """Real export precedes admission; import failures roll back and close the spool."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    proxy = BootstrapCopyConnection(fixture.connection)
    events = []
    source_relation = '"' + fixture.source_schema + '".npi'
    async with fixture.connection.transaction(isolation="repeatable_read"):
        await fixture.connection.execute(f'SET LOCAL ROLE "{fixture.roles["publisher"]}"')
        await fixture.connection.execute(
            f"CREATE TEMP TABLE bounded_copy_probe (LIKE {source_relation} INCLUDING STORAGE) ON COMMIT DROP"
        )
        expected_count = await fixture.connection.fetchval(f"SELECT count(*) FROM {source_relation}")

        async def admit_import(phase):
            """Observe real target state and refuse only at the chosen native boundary."""
            count = await fixture.connection.fetchval("SELECT count(*) FROM bounded_copy_probe")
            events.append((phase, count))
            assert len(proxy.exports) == 1
            if phase == refusal:
                raise RuntimeError("synthetic import refusal")
            if phase == "after_import" and refusal == "cancel_after_import":
                raise asyncio.CancelledError

        async def copy_with_admission():
            """Use the shared transport on real source/model columns and a bounded spool."""
            await bootstrap._copy_native_batch(
                proxy,
                f"SELECT * FROM {source_relation}",
                (),
                "pg_temp",
                "bounded_copy_probe",
                expected_count,
                byte_limit=64 * 1024**2,
                import_admission=admit_import,
            )

        if refusal is None:
            await copy_with_admission()
            assert events == [("before_import", 0), ("after_import", expected_count)]
        else:
            failure = asyncio.CancelledError if refusal == "cancel_after_import" else RuntimeError
            with pytest.raises(failure):
                await copy_with_admission()
            assert events[0] == ("before_import", 0)
            assert await fixture.connection.fetchval("SELECT count(*) FROM bounded_copy_probe") == 0
            await bootstrap._copy_native_batch(
                fixture.connection,
                f"SELECT * FROM {source_relation}",
                (),
                "pg_temp",
                "bounded_copy_probe",
                expected_count,
            )
        assert await fixture.connection.fetchval("SELECT count(*) FROM bounded_copy_probe") == expected_count
        assert spools and all(copy_file.closed for copy_file in spools)


@pytest.mark.parametrize("byte_bound", [64 * 1024 * 1024, 4096])
async def test_bootstrap_native_multibatch_full_row_parity(bootstrap_db, monkeypatch, byte_bound):
    """Keyset COPY preserves arrays/nulls and halves wide batches without omissions."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    await _seed_bootstrap_copy_rows(fixture)
    monkeypatch.setattr(bootstrap, "_COPY_BATCH_ROWS", 2 if byte_bound > 4096 else 6)
    monkeypatch.setattr(bootstrap, "_COPY_BATCH_BYTES", byte_bound)
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    proxy = BootstrapCopyConnection(fixture.connection)
    receipt = await _bootstrap_copy_proxy_prepare(fixture, await _bootstrap_specification(fixture), proxy)
    assert [parent.row_count for parent in receipt.parent_receipts] == [6, 6]
    assert len(proxy.imports) >= 6
    assert all(0 < byte_count <= byte_bound for byte_count in proxy.import_bytes)
    assert all(copy_file.closed for copy_file in spools)
    assert all("OFFSET" not in query and "ORDER BY" in query for query, _status in proxy.exports)
    for table_name in ("entity_address_unified", "npi"):
        assert await fixture.connection.fetchval(f"""SELECT NOT EXISTS(
          (SELECT to_jsonb(parent) FROM "{fixture.source_schema}".{table_name} parent
           EXCEPT ALL SELECT to_jsonb(captured) FROM "{receipt.address_source.schema_name}".{table_name} captured)
          UNION ALL
          (SELECT to_jsonb(captured) FROM "{receipt.address_source.schema_name}".{table_name} captured
           EXCEPT ALL SELECT to_jsonb(parent) FROM "{fixture.source_schema}".{table_name} parent))""")
    assert await _bootstrap_prepare(fixture, receipt.specification) == receipt
    await _assert_bootstrap_read_only(fixture, '"' + receipt.address_source.schema_name + '"')


@pytest.mark.parametrize("failure", ["export_count", "import_count", "export_error", "import_error"])
async def test_bootstrap_copy_fault_rolls_back_and_closes_spool(bootstrap_db, monkeypatch, failure):
    """A wrong native count or actual database failure retains no partial artifact."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    specification = await _bootstrap_specification(fixture)
    with pytest.raises(NetworkBootstrapSourceError):
        await _bootstrap_copy_proxy_prepare(
            fixture, specification, BootstrapCopyConnection(fixture.connection, failure=failure)
        )
    assert spools and all(copy_file.closed for copy_file in spools)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
        )
        is None
    )
    assert await _bootstrap_prepare(fixture, specification)


async def test_bootstrap_overwide_row_rejects_atomically_then_retries(bootstrap_db, monkeypatch):
    """A row beyond the explicit byte bound fails rather than being omitted."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    monkeypatch.setattr(bootstrap, "_COPY_BATCH_BYTES", 64)
    with pytest.raises(NetworkBootstrapSourceError, match="COPY bound"):
        await _bootstrap_prepare(fixture, specification)
    assert all(copy_file.closed for copy_file in spools)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
        )
        is None
    )
    monkeypatch.setattr(bootstrap, "_COPY_BATCH_BYTES", 64 * 1024 * 1024)
    assert await _bootstrap_prepare(fixture, specification)


async def test_bootstrap_copy_cancel_closes_spool_and_keeps_caller_savepoint(bootstrap_db, monkeypatch):
    """Cancel after real binary import while keeping the outer caller transaction usable."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    copying = asyncio.Event()
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    proxy = BootstrapCopyConnection(fixture.connection, copying=copying)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        await fixture.connection.execute("CREATE TEMP TABLE bootstrap_copy_marker(value int) ON COMMIT DROP")
        await fixture.connection.execute("INSERT INTO bootstrap_copy_marker VALUES(9)")
        capture = asyncio.create_task(
            prepare_network_bootstrap_sources(
                proxy,
                specification,
                owner_role=fixture.roles["owner"],
                runtime_roles=tuple(sorted((fixture.roles["loader"], fixture.roles["reader"]))),
            )
        )
        await asyncio.wait_for(copying.wait(), 3)
        capture.cancel()
        with pytest.raises(asyncio.CancelledError):
            await capture
        assert await fixture.connection.fetchval("SELECT value FROM bootstrap_copy_marker") == 9
        assert (
            await fixture.connection.fetchval(
                "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
            )
            is None
        )
        assert spools and all(copy_file.closed for copy_file in spools)
    assert await _bootstrap_prepare(fixture, specification)


@pytest.mark.parametrize("failure", ["write_error", "short_write", "open_error"])
async def test_bootstrap_spool_write_failure_closes_and_retries(bootstrap_db, monkeypatch, failure):
    """Disk write errors finish export safely and never import a partial binary stream."""
    import process.network_bootstrap_sources as bootstrap

    fixture = bootstrap_db
    specification = await _bootstrap_specification(fixture)
    original_temporary_file = bootstrap.tempfile.TemporaryFile
    spools = []

    def failed_temporary_file(*arguments, **options):
        """Observe the real anonymous file while failing creation or its export writer."""
        if failure == "open_error":
            raise OSError("synthetic spool creation error")
        copy_file = original_temporary_file(*arguments, **options)

        def failed_write(chunk):
            """Exercise short writes and operating-system errors without exposing paths."""
            if failure == "write_error":
                raise OSError("synthetic spool error")
            return len(chunk) - 1

        copy_file.write = failed_write
        spools.append(copy_file)
        return copy_file

    monkeypatch.setattr(bootstrap.tempfile, "TemporaryFile", failed_temporary_file)
    proxy = BootstrapCopyConnection(fixture.connection)
    with pytest.raises(
        NetworkBootstrapSourceError, match="preparation failed" if failure == "open_error" else "spool write"
    ):
        await _bootstrap_copy_proxy_prepare(fixture, specification, proxy)
    assert len(proxy.exports) == (0 if failure == "open_error" else 1) and proxy.imports == []
    assert bool(spools) == (failure != "open_error")
    assert all(copy_file.closed for copy_file in spools)
    assert (
        await fixture.connection.fetchval(
            "SELECT to_regnamespace($1)", "network_bootstrap_" + UUID(specification.bootstrap_id).hex
        )
        is None
    )
    monkeypatch.setattr(bootstrap.tempfile, "TemporaryFile", original_temporary_file)
    assert await _bootstrap_prepare(fixture, specification)


async def test_remove_commands_never_prepare_manual_address_or_binding(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    await fixture.connection.execute(
        f"UPDATE \"{fixture.control_schema}\".registry_approved_record SET record_json=jsonb_set(record_json,'{{memberships_json}}',(record_json->'memberships_json')||jsonb_build_array((record_json#>'{{memberships_json,0}}')||jsonb_build_object('operation','remove','location_id',$1::text))) WHERE record_kind='membership'",
        seed.second["record_id"],
    )
    receipt = await _prepare(fixture, seed.revision)
    namespace = '"' + receipt.address_source.schema_name + '"'
    locations = await fixture.connection.fetch(f"SELECT location_id FROM {namespace}.provider_location_binding")
    assert [str(row["location_id"]) for row in locations] == [seed.first["record_id"]]
    assert (
        await fixture.connection.fetchval(
            f"SELECT count(*) FROM {namespace}.entity_address_unified WHERE row_origin='network_custom'"
        )
        == 1
    )


@pytest.mark.parametrize("byte_bound", [4096, 16384])
async def test_custom_retained_binary_copy_bounds_and_full_row_parity(custom_db, monkeypatch, byte_bound):
    """Keep complete native rows while replacing only the old custom offices."""
    import process.network_bootstrap_sources as bootstrap

    fixture = custom_db
    seed = await _seed(fixture)
    await _seed_bootstrap_copy_rows(fixture)
    await fixture.connection.execute(
        f"""UPDATE "{fixture.source_schema}".entity_address_unified
      SET lat=12.12345678,long=-45.87654321,address_sources=ARRAY['source-a','source-b'],
      source_record_ids=ARRAY['record-a'],date_added='2026-01-02',updated_at='2026-01-02 03:04:05',
      entity_name='Native sample Ω' WHERE location_key<>$1""",
        "a" * 64,
    )
    await fixture.connection.execute(
        f"UPDATE \"{fixture.source_schema}\".entity_address_unified SET row_origin='network_custom' WHERE location_key=$1",
        "a" * 64,
    )
    monkeypatch.setattr(bootstrap, "_COPY_BATCH_ROWS", 6 if byte_bound == 4096 else 2)
    monkeypatch.setattr(bootstrap, "_COPY_BATCH_BYTES", byte_bound)
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    proxy = BootstrapCopyConnection(fixture.connection)
    arguments = _arguments(fixture, seed.revision)
    queries = []
    with fixture.connection.query_logger(queries.append):
        async with fixture.connection.transaction(isolation="repeatable_read"):
            receipt = await prepare_custom_address_source(proxy, fixture.base, **arguments)
    assert not any(
        "EXCEPT ALL" in logged.query and "row_origin<>'network_custom'" in logged.query for logged in queries
    )
    assert len(proxy.imports) >= 3 and all(0 < size <= byte_bound for size in proxy.import_bytes)
    assert all(copy_file.closed for copy_file in spools)
    assert all("OFFSET" not in query and "ORDER BY a.location_key" in query for query, _ in proxy.exports)
    address_table = '"' + receipt.address_source.schema_name + '".entity_address_unified'
    assert await fixture.connection.fetchval(f"""WITH expected AS (
        SELECT old.*,NULL::jsonb AS payer_positive_logits FROM "{fixture.source_schema}".entity_address_unified old
        WHERE row_origin<>'network_custom'), actual AS (SELECT * FROM {address_table} WHERE row_origin<>'network_custom')
      SELECT NOT EXISTS((TABLE expected EXCEPT ALL TABLE actual) UNION ALL (TABLE actual EXCEPT ALL TABLE expected))""")
    assert await fixture.connection.fetchval(f"SELECT count(*) FROM {address_table}") == 6
    assert not await fixture.connection.fetchval(
        f"SELECT EXISTS(SELECT 1 FROM {address_table} WHERE location_key=$1)", "a" * 64
    )
    assert await _prepare(fixture, seed.revision, arguments=arguments) == receipt
    assert await _verify(fixture, receipt) == receipt


@pytest.mark.parametrize("failure", ["export_count", "import_count", "export_error", "import_error"])
async def test_custom_retained_copy_failure_preserves_caller_and_retries(custom_db, monkeypatch, failure):
    """Native count and driver failures leave neither partial heaps nor a broken caller."""
    import process.network_bootstrap_sources as bootstrap

    fixture = custom_db
    seed = await _seed(fixture)
    arguments = _arguments(fixture, seed.revision)
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        await fixture.connection.execute("CREATE TEMP TABLE custom_copy_marker(value int) ON COMMIT DROP")
        await fixture.connection.execute("INSERT INTO custom_copy_marker VALUES(7)")
        with pytest.raises(NetworkCustomAddressSourceError):
            await prepare_custom_address_source(
                BootstrapCopyConnection(fixture.connection, failure=failure), fixture.base, **arguments
            )
        assert await fixture.connection.fetchval("SELECT value FROM custom_copy_marker") == 7
        assert (
            await fixture.connection.fetchval(
                "SELECT to_regnamespace($1)", "network_composition_" + UUID(arguments["composition_id"]).hex
            )
            is None
        )
        assert spools and all(copy_file.closed for copy_file in spools)
        assert await prepare_custom_address_source(fixture.connection, fixture.base, **arguments)


async def test_custom_retained_copy_cancel_closes_spool_and_preserves_caller(custom_db, monkeypatch):
    """Cancellation rolls back imported rows before the same identity can retry."""
    import process.network_bootstrap_sources as bootstrap

    fixture = custom_db
    seed = await _seed(fixture)
    arguments = _arguments(fixture, seed.revision)
    copying = asyncio.Event()
    spools = _observe_bootstrap_spools(monkeypatch, bootstrap)
    proxy = BootstrapCopyConnection(fixture.connection, copying=copying)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        await fixture.connection.execute("CREATE TEMP TABLE custom_cancel_marker(value int) ON COMMIT DROP")
        await fixture.connection.execute("INSERT INTO custom_cancel_marker VALUES(9)")
        task = asyncio.create_task(prepare_custom_address_source(proxy, fixture.base, **arguments))
        await asyncio.wait_for(copying.wait(), timeout=10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await fixture.connection.fetchval("SELECT value FROM custom_cancel_marker") == 9
        assert (
            await fixture.connection.fetchval(
                "SELECT to_regnamespace($1)", "network_composition_" + UUID(arguments["composition_id"]).hex
            )
            is None
        )
        assert spools and all(copy_file.closed for copy_file in spools)
        assert await prepare_custom_address_source(fixture.connection, fixture.base, **arguments)


async def test_custom_retained_copy_requires_existing_key_and_bounded_row(custom_db, monkeypatch):
    """Refuse missing native key before candidate DDL and overwide rows atomically."""
    import process.network_bootstrap_sources as bootstrap

    fixture = custom_db
    seed = await _seed(fixture)
    arguments = _arguments(fixture, seed.revision)
    parent = '"' + fixture.source_schema + '".entity_address_unified'
    await fixture.connection.execute(f"ALTER TABLE {parent} DROP CONSTRAINT entity_address_unified_pkey")
    proxy = BootstrapCopyConnection(fixture.connection)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        with pytest.raises(NetworkCustomAddressSourceError):
            await prepare_custom_address_source(proxy, fixture.base, **arguments)
        assert not proxy.exports
        assert (
            await fixture.connection.fetchval(
                "SELECT to_regnamespace($1)", "network_composition_" + UUID(arguments["composition_id"]).hex
            )
            is None
        )
    await fixture.connection.execute(f"ALTER TABLE {parent} ADD PRIMARY KEY(location_key)")
    with monkeypatch.context() as limited:
        limited.setattr(bootstrap, "_COPY_BATCH_BYTES", 64)
        with pytest.raises(NetworkCustomAddressSourceError):
            await _prepare(fixture, seed.revision, arguments=arguments)
    assert await _prepare(fixture, seed.revision, arguments=arguments)


async def test_custom_only_base_copies_no_old_offices(custom_db):
    fixture = custom_db
    seed = await _seed(fixture)
    await fixture.connection.execute(f"""UPDATE "{fixture.source_schema}".entity_address_unified
        SET row_origin='network_custom'""")
    proxy = BootstrapCopyConnection(fixture.connection)
    async with fixture.connection.transaction(isolation="repeatable_read"):
        receipt = await prepare_custom_address_source(proxy, fixture.base, **_arguments(fixture, seed.revision))
    assert not proxy.exports and not proxy.imports
    rows = await fixture.connection.fetch(
        f'SELECT location_key,row_origin FROM "{receipt.address_source.schema_name}".entity_address_unified'
    )
    assert len(rows) == 1 and rows[0]["location_key"] != "a" * 64 and rows[0]["row_origin"] == "network_custom"


@pytest.fixture
async def aca_office_db(serving_schema, request):
    """Reuse the exact office fixture without a collection-time import cycle."""
    from contextlib import aclosing

    from tests.test_network_initial_source_office_bindings_postgres import office_db

    async with aclosing(office_db.__wrapped__(serving_schema, request)) as fixtures:
        async for fixture in fixtures:
            yield fixture


@pytest.mark.parametrize("aca_office_db", ["typed"], indirect=True)
async def test_aca_carry_adds_only_new_exact_office_and_replays_readonly(aca_office_db):
    from process.network_custom_address_source import CustomAddressSourceArguments, prepare_recipe_address_source
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    fixture = aca_office_db
    namespace = '"' + fixture.address_schema + '"'
    await fixture.connection.execute(
        f"DELETE FROM {namespace}.entity_address_unified WHERE address_key=$1", fixture.sites[1]
    )
    composition_id = str(uuid4())
    target_schema = "network_composition_" + UUID(composition_id).hex
    arguments = CustomAddressSourceArguments(
        composition_id,
        fixture.batch.approved_source.approved_revision,
        fixture.owner,
        (fixture.reader,),
        fixture.control,
    )
    recipes = (RegistrySourceMembershipRecipe(fixture.source, fixture.coordinates),)
    try:
        async with fixture.connection.transaction(isolation="repeatable_read"):
            receipt = await prepare_recipe_address_source(
                fixture.connection, fixture.address_source, arguments, (recipes, None)
            )
            assert receipt.aca_carry_sha256 is not None and receipt.as_dict()["revision"] == 8
            sites = await fixture.connection.fetch(
                f'SELECT npi,address_key,row_origin,type,address_precision FROM "{target_schema}".entity_address_unified'
            )
            assert {site["address_key"] for site in sites} == set(fixture.sites)
            assert all(
                (site["npi"], site["row_origin"], site["type"], site["address_precision"])
                == (1000000491, "base", "practice", "street")
                for site in sites
            )
            assert (
                await fixture.connection.fetchval(f'SELECT count(*) FROM "{target_schema}".provider_location_binding')
                == 2
            )
        async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
            assert (
                await prepare_recipe_address_source(
                    fixture.connection, fixture.address_source, arguments, (recipes, None)
                )
                == receipt
            )
        assert await fixture.connection.fetchval(f"SELECT count(*) FROM {namespace}.entity_address_unified") == 1
    finally:
        await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{target_schema}" CASCADE')


@pytest.mark.parametrize("aca_office_db", ["typed"], indirect=True)
@pytest.mark.parametrize("damage", ["canonical", "collision"])
async def test_aca_carry_invalid_source_or_existing_pair_rolls_back_artifact(aca_office_db, damage):
    from process.network_custom_address_source import CustomAddressSourceArguments, prepare_recipe_address_source
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    fixture = aca_office_db
    composition_id = str(uuid4())
    target_schema = "network_composition_" + UUID(composition_id).hex
    arguments = CustomAddressSourceArguments(
        composition_id,
        fixture.batch.approved_source.approved_revision,
        fixture.owner,
        (fixture.reader,),
        fixture.control,
    )
    if damage == "canonical":
        await fixture.connection.execute(
            f'UPDATE "{fixture.coordinates.dataset_schema}".mrf_canonical_address SET source_bits=0'
        )
    else:
        await fixture.connection.execute(
            f"UPDATE \"{fixture.address_schema}\".entity_address_unified SET entity_id='1000000000' WHERE address_key=$1",
            fixture.sites[1],
        )
    recipes = (RegistrySourceMembershipRecipe(fixture.source, fixture.coordinates),)
    try:
        with pytest.raises(ValueError):
            async with fixture.connection.transaction(isolation="repeatable_read"):
                await prepare_recipe_address_source(
                    fixture.connection, fixture.address_source, arguments, (recipes, None)
                )
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1)", target_schema) is None
    finally:
        await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{target_schema}" CASCADE')


async def test_bootstrap_noninherited_publisher_cannot_replace_administrator_freeze(bootstrap_db):
    fixture, connection = bootstrap_db, bootstrap_db.connection
    owner, publisher = fixture.roles["owner"], fixture.roles["publisher"]
    await connection.execute(f'GRANT "{owner}" TO "{publisher}" WITH INHERIT FALSE, SET TRUE')
    specification = await _bootstrap_specification(fixture)
    async with connection.transaction(isolation="repeatable_read"):
        await connection.execute(f'SET LOCAL ROLE "{publisher}"')
        with pytest.raises(NetworkBootstrapSourceError):
            await prepare_network_bootstrap_sources(
                connection, specification, owner_role=owner, runtime_roles=(fixture.roles["reader"],)
            )
    receipt = await _bootstrap_prepare(fixture, specification)
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        await connection.execute(f'SET LOCAL ROLE "{fixture.roles["reader"]}"')
        assert await verify_network_bootstrap_sources(connection, receipt) == receipt


@pytest.fixture
async def bootstrap_access_fixture(bootstrap_db, request):
    fixture = bootstrap_db
    if getattr(request, "param", "constant") != "serial":
        await fixture.connection.execute(f'ALTER TABLE "{fixture.source_schema}".npi ALTER COLUMN npi DROP DEFAULT')
    receipt = await _bootstrap_prepare(
        fixture, await _bootstrap_specification(fixture), runtime_roles=(fixture.roles["reader"],)
    )
    reader, stranger = "access_reader_" + uuid4().hex, "access_stranger_" + uuid4().hex
    password = uuid4().hex
    try:
        for role in (reader, stranger):
            await fixture.connection.execute(f"CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}'")
        yield SimpleNamespace(fixture=fixture, receipt=receipt, reader=reader, stranger=stranger, password=password)
    finally:
        await fixture.connection.execute("RESET ROLE")
        for role in (stranger, reader):
            await fixture.connection.execute(f'DROP OWNED BY "{role}"')
            await fixture.connection.execute(f'DROP ROLE "{role}"')


async def _change_bootstrap_access(fixture, *, revoke=False, reader=None):
    connection = fixture.fixture.connection
    async with connection.transaction(isolation="repeatable_read"):
        operation = (
            bootstrap_access.revoke_bootstrap_read_access if revoke else bootstrap_access.install_bootstrap_read_access
        )
        return await operation(connection, fixture.receipt, reader_role=reader or fixture.reader)


@asynccontextmanager
async def _bootstrap_access_login(role, password=None):
    dsn = os.environ["NETWORK_REGISTRY_TEST_DSN"].replace("postgresql+asyncpg://", "postgresql://")
    connection = await asyncpg.connect(dsn, user=role, password=password)
    try:
        yield connection
    finally:
        await connection.close()


async def _verify_bootstrap_access(fixture, connection=None):
    connection = connection or fixture.fixture.connection
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        return await verify_network_bootstrap_sources(connection, fixture.receipt)


async def test_bootstrap_access_preserves_receipt_and_original_reader(bootstrap_access_fixture):
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    connection, schema = fixture.fixture.connection, receipt.address_source.schema_name
    query = "SELECT obj_description(oid,'pg_namespace') FROM pg_namespace WHERE nspname=$1"
    stored = await connection.fetchval(query, schema)
    grant = await _change_bootstrap_access(fixture)
    assert grant == {"schema_name": schema, "generation_id": receipt.generation_sha256, "reader_role": fixture.reader}
    assert await connection.fetchval(query, schema) == stored
    assert await _change_bootstrap_access(fixture) == grant
    async with _bootstrap_access_login(fixture.reader, fixture.password) as reader:
        assert await _verify_bootstrap_access(fixture, reader) == receipt
        for statement in (
            f"UPDATE \"{schema}\".npi SET provider_first_name='Forbidden'",
            f'CREATE TABLE "{schema}".unexpected(value int)',
            f'DROP TABLE "{schema}".npi',
        ):
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await reader.execute(statement)
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        await connection.execute(f'SET LOCAL ROLE "{fixture.fixture.roles["reader"]}"')
        assert await verify_network_bootstrap_sources(connection, receipt) == receipt


async def test_bootstrap_access_revoke_preserves_original_reader_and_can_regrant(bootstrap_access_fixture):
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    grant = await _change_bootstrap_access(fixture)
    assert await _change_bootstrap_access(fixture, revoke=True) == grant
    assert await _change_bootstrap_access(fixture, revoke=True) == grant
    async with _bootstrap_access_login(fixture.reader, fixture.password) as reader:
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader.fetchval(f'SELECT count(*) FROM "{receipt.address_source.schema_name}".npi')
    async with fixture.fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        await fixture.fixture.connection.execute(f'SET LOCAL ROLE "{fixture.fixture.roles["reader"]}"')
        assert await verify_network_bootstrap_sources(fixture.fixture.connection, receipt) == receipt
    assert await _change_bootstrap_access(fixture) == grant


@pytest.mark.parametrize("phase", ["install", "revoke"])
async def test_bootstrap_access_cancelled_change_rolls_back_savepoint(bootstrap_access_fixture, monkeypatch, phase):
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    connection = fixture.fixture.connection
    if phase == "revoke":
        await _change_bootstrap_access(fixture)
    relation = f'"{receipt.address_source.schema_name}".npi'
    before = await connection.fetchval("SELECT has_table_privilege($1,$2,'SELECT')", fixture.reader, relation)
    original_grant = bootstrap_access._grant
    entered, release = asyncio.Event(), asyncio.Event()

    async def interrupted(*args, **kwargs):
        await original_grant(*args, **kwargs)
        entered.set()
        await release.wait()

    monkeypatch.setattr(bootstrap_access, "_grant", interrupted)
    async with connection.transaction(isolation="repeatable_read"):
        await connection.execute("CREATE TEMP TABLE access_marker(value int) ON COMMIT DROP")
        operation = (
            bootstrap_access.revoke_bootstrap_read_access
            if phase == "revoke"
            else bootstrap_access.install_bootstrap_read_access
        )
        pending = asyncio.create_task(operation(connection, receipt, reader_role=fixture.reader))
        await asyncio.wait_for(entered.wait(), 5)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert (
            await connection.fetchval("SELECT has_table_privilege($1,$2,'SELECT')", fixture.reader, relation) == before
        )
        await connection.execute("INSERT INTO access_marker VALUES(1)")
        assert await connection.fetchval("SELECT count(*) FROM access_marker") == 1
    assert await _verify_bootstrap_access(fixture) == receipt


async def test_bootstrap_access_untrusted_installer_refused_by_postgresql(bootstrap_access_fixture):
    fixture = bootstrap_access_fixture
    async with _bootstrap_access_login(fixture.stranger, fixture.password) as connection:
        async with connection.transaction(isolation="repeatable_read"):
            with pytest.raises(NetworkBootstrapSourceError):
                await bootstrap_access.install_bootstrap_read_access(
                    connection, fixture.receipt, reader_role=fixture.reader
                )


async def test_bootstrap_access_install_requires_explicit_repeatable_read(bootstrap_access_fixture):
    fixture = bootstrap_access_fixture
    with pytest.raises(NetworkBootstrapSourceError, match="repeatable-read"):
        await bootstrap_access.install_bootstrap_read_access(
            fixture.fixture.connection, fixture.receipt, reader_role=fixture.reader
        )


async def test_bootstrap_access_stale_pin_and_changed_content_refused_before_grant(bootstrap_access_fixture):
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    with pytest.raises(NetworkBootstrapSourceError):
        await _change_bootstrap_access(
            SimpleNamespace(**{**vars(fixture), "receipt": replace(receipt, generation_sha256="f" * 64)})
        )
    connection = fixture.fixture.connection
    await connection.execute(f"UPDATE \"{receipt.address_source.schema_name}\".npi SET provider_first_name='Changed'")
    with pytest.raises(NetworkBootstrapSourceError, match="content"):
        await _change_bootstrap_access(fixture)
    assert not await connection.fetchval(
        "SELECT has_table_privilege($1,$2,'SELECT')", fixture.reader, f'"{receipt.address_source.schema_name}".npi'
    )


async def test_bootstrap_access_grants_are_atomic_and_original_reader_is_uninterrupted(bootstrap_access_fixture):
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    connection, relation = fixture.fixture.connection, f'"{receipt.address_source.schema_name}".npi'
    async with _bootstrap_access_login(fixture.reader, fixture.password) as reader:
        async with connection.transaction(isolation="repeatable_read"):
            await bootstrap_access.install_bootstrap_read_access(connection, receipt, reader_role=fixture.reader)
            # Until commit the reader cannot even resolve the snapshot schema.
            assert not await reader.fetchval(
                "SELECT has_schema_privilege(current_user,$1,'USAGE')", receipt.address_source.schema_name
            )
            administrator = await connection.fetchval("SELECT session_user::text")
            async with _bootstrap_access_login(administrator) as original:
                await original.execute(f'SET ROLE "{fixture.fixture.roles["reader"]}"')
                assert await original.fetchval(f"SELECT count(*) FROM {relation}") == 1
        assert await reader.fetchval(f"SELECT count(*) FROM {relation}") == 1


async def test_reader_added_after_freeze_reads_while_no_role_writes(bootstrap_access_fixture):
    """The frozen owner grants a later reader by name; the snapshot stays closed to every writer."""
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    connection, relation = fixture.fixture.connection, f'"{receipt.address_source.schema_name}".npi'
    await _change_bootstrap_access(fixture)
    async with _bootstrap_access_login(fixture.reader, fixture.password) as reader:
        assert await reader.fetchval(f"SELECT count(*) FROM {relation}") == 1
    writes = (
        f"INSERT INTO {relation} SELECT * FROM {relation}",
        f"UPDATE {relation} SET npi=npi",
        f"DELETE FROM {relation}",
        f"TRUNCATE {relation}",
    )
    for role in (fixture.fixture.roles["owner"], fixture.fixture.roles["reader"], fixture.reader):
        for statement in writes:
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                async with connection.transaction():
                    await connection.execute(f'SET LOCAL ROLE "{role}"')
                    await connection.execute(statement)


async def test_bootstrap_access_recreated_reader_name_uses_native_grants(bootstrap_access_fixture):
    fixture, receipt = bootstrap_access_fixture, bootstrap_access_fixture.receipt
    await _change_bootstrap_access(fixture)
    await _change_bootstrap_access(fixture, revoke=True)
    connection = fixture.fixture.connection
    await connection.execute(f'DROP ROLE "{fixture.reader}"')
    await connection.execute(f"CREATE ROLE \"{fixture.reader}\" LOGIN PASSWORD '{fixture.password}'")
    await _change_bootstrap_access(fixture)
    async with _bootstrap_access_login(fixture.reader, fixture.password) as reader:
        assert await _verify_bootstrap_access(fixture, reader) == receipt
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        await connection.execute(f'SET LOCAL ROLE "{fixture.fixture.roles["reader"]}"')
        assert await verify_network_bootstrap_sources(connection, receipt) == receipt


async def test_bootstrap_access_does_not_require_owner_database_create(bootstrap_access_fixture):
    fixture = bootstrap_access_fixture
    connection, owner = fixture.fixture.connection, fixture.fixture.roles["owner"]
    database = await connection.fetchval("SELECT quote_ident(current_database())")
    await connection.execute(f'REVOKE CREATE ON DATABASE {database} FROM "{owner}"')
    assert not await connection.fetchval("SELECT has_database_privilege($1,current_database(),'CREATE')", owner)
    await _change_bootstrap_access(fixture)
    assert not await connection.fetchval("SELECT has_database_privilege($1,current_database(),'CREATE')", owner)


@pytest.mark.parametrize("matches", [False, None])
async def test_named_custom_data_query_refuses_incomplete_sets(matches):
    from process.network_custom_address_source import _verify_custom_rows

    connection = SimpleNamespace(fetchval=AsyncMock(return_value=matches))
    receipt = SimpleNamespace(
        address_source=PinnedAddressSource("named_composition", "entity_address_unified", "edition"),
        control_schema="control",
        approved_revision=7,
    )
    with pytest.raises(NetworkCustomAddressSourceError, match="bindings or address data"):
        await _verify_custom_rows(connection, receipt)
    query, revision = connection.fetchval.await_args.args
    assert revision == 7
    assert query.count("EXCEPT ALL") == 2
    assert 'FROM "named_composition".provider_location_binding' in query
    assert 'LEFT JOIN "named_composition".entity_address_unified address USING(location_key)' in query
    assert "address.first_line" in query and "expected.first_line" in query
    assert "IS DISTINCT FROM" in query and "address.location_key IS NULL" in query
    assert not any(command in query for command in ("CREATE ", "INSERT ", "UPDATE ", "DELETE ", "pg_roles", "pg_class"))


async def test_custom_insert_and_read_validation_share_the_canonical_projection():
    from process.network_custom_address_source import (
        _CUSTOM_ADDRESS_COLUMNS,
        _CUSTOM_ADDRESS_SELECT,
        _INSERT_ADDRESS_SQL,
    )

    query = _INSERT_ADDRESS_SQL.format(address_table='"candidate".entity_address_unified')
    assert (
        query
        == 'INSERT INTO "candidate".entity_address_unified ('
        + _CUSTOM_ADDRESS_COLUMNS
        + ") "
        + _CUSTOM_ADDRESS_SELECT.format()
    )
    assert "jsonb_build_array" not in _CUSTOM_ADDRESS_SELECT
    assert "location_key,'network_custom','street'" in query


@pytest.mark.parametrize("failure", [RuntimeError("invalid custom data"), asyncio.CancelledError()])
async def test_custom_data_refusal_or_cancel_precedes_receipt_comment(monkeypatch, failure):
    from process import network_custom_address_source as custom

    recipe = custom.CustomAddressSourceReceipt(
        str(UUID(int=1)),
        7,
        "control",
        PinnedAddressSource("base", "entity_address_unified", "base-edition"),
        None,
        1,
        "a" * 64,
        "",
        PinnedAddressSource("network_composition_" + UUID(int=1).hex, "entity_address_unified", "pending"),
    )
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=None), execute=AsyncMock())
    monkeypatch.setattr(custom, "_build_heaps", AsyncMock(return_value=SimpleNamespace(sha256=None)))
    monkeypatch.setattr(custom, "_prepare_office_lookup", AsyncMock())
    monkeypatch.setattr(custom, "_aca_address_carry", AsyncMock(return_value=SimpleNamespace(sha256=None)))
    monkeypatch.setattr(custom, "_fhir_address_carry", AsyncMock(return_value=None))
    monkeypatch.setattr(custom, "_source_alias_layout", AsyncMock(return_value=False))
    validate = AsyncMock(side_effect=failure)
    monkeypatch.setattr(custom, "_verify_custom_rows", validate)
    with pytest.raises(type(failure)) as observed:
        await custom._prepare_artifact(connection, recipe, recipe.address_source.schema_name, '"control"', ((), None))
    assert observed.value is failure
    validate.assert_awaited_once()
    connection.execute.assert_not_awaited()
    assert connection.fetchval.await_count == 1
