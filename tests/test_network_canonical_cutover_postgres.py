# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Genuine membership admission and exact-office canonical serving cutover."""

import asyncio
import hashlib
import json
import logging
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from types import SimpleNamespace
from urllib.parse import urlencode
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from api.endpoint import npi
from api.network_address_scope import current_network_address_scope, network_address_read_scope
from api.provider_profile_snapshot import provider_optional_read
from db.connection import ConnectionProxy
from db.models import NPIData, NPIDataTaxonomy, NUCCTaxonomy
from process.entity_address_cutover_contract import postgres_sqlstate
from process.network_address_projection import PinnedAddressSource
from process.network_approved_membership_source import pin_approved_membership_source
from process.network_membership_candidate_lifecycle import (
    admit_network_membership_batch,
    create_network_candidate,
    seal_network_candidate,
)
from process.network_membership_copy import MembershipCopyTarget
from process.network_membership_pipeline import prepare_network_candidate
from process.network_serving_reactivation import reactivate_network_serving_generation
from process.network_serving_read import resolve_network_serving_manifest
from process.provider_directory_projection_stage import _copy_driver
from tests.test_network_address_read_scope_postgres import _canonical_read_app
from tests.test_network_compact_publication_postgres import (
    _named_compact_runtime,
    _seal,
)
from tests.test_network_compact_publication_postgres import (
    _publish as _publish_prepared,
)
from tests.test_network_custom_address_source_postgres import custom_db as custom_db
from tests.test_network_membership_serving_indexes_postgres import _full_source
from tests.test_network_provider_routes_postgres import inflight_provider_http
from tests.test_network_serving_routes_postgres import _reader_engine, _request_reader_database
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema
from tests.test_registry_approval_store_postgres import _actor, _approve, _command, _create, _draft
from tests.zcta_fixture_support import fixture_zcta5

pytestmark = pytest.mark.asyncio
_NPI = {"a": "1000000491", "b": "1000000491", "c": "1000000004"}


async def _nearby_http_reply(context, query_by_name, headers_by_name):
    _, reply = await context.app.asgi_client.get(
        "/api/v1/npi/near/?" + urlencode(query_by_name), headers=headers_by_name
    )
    return reply


def _assert_nearby_page(reply, *, generation, provider_npi, total_count):
    assert reply.status == 200, (
        f"nearby HTTP status={reply.status}, "
        f"pinned_generation={reply.headers.get('X-Network-Generation')!r}, body={reply.text!r}"
    )
    assert reply.json["total_count"] == total_count
    assert [provider["npi"] for provider in reply.json["items"]] == [provider_npi]
    assert reply.headers["X-Network-Generation"] == str(generation)
    assert reply.headers["Cache-Control"] == "private, no-store"
    assert all("canonical_network_ids" not in provider for provider in reply.json["items"])


async def _source(fixture):
    table = f'"{fixture.control_schema}".retained_addresses'
    await fixture.connection.execute(f"""CREATE TABLE {table}(
      location_key varchar(64) PRIMARY KEY,entity_type varchar(64) NOT NULL,
      entity_id varchar(128) NOT NULL,postal_address text,
      plans_network_array integer[] NOT NULL,canonical_network_ids integer[])""")
    await fixture.connection.copy_records_to_table(
        "retained_addresses",
        schema_name=fixture.control_schema,
        records=[(letter * 64, "npi", value, "Synthetic office", [42], []) for letter, value in _NPI.items()],
    )
    await _full_source(fixture)
    await fixture.connection.execute(f"ALTER TABLE {table} DROP COLUMN postal_address")
    for letter, provider_id in _NPI.items():
        await fixture.connection.execute(
            f"UPDATE {table} SET npi=$1,first_line='123 Example Street',second_line=$2,address_key=$3 WHERE location_key=$4",
            int(provider_id),
            "Office " + letter.upper(),
            fixture.sites[letter],
            letter * 64,
        )


def _membership_input(fixture, office):
    """Encode exact C and selected-office membership input without receipts."""
    membership_records = [
        {
            "network_id": fixture.network_id,
            "provider_system": "npi",
            "provider_id": _NPI[letter],
            "location_id": str(fixture.sites[letter]),
            "evidence_id": "synthetic-office-" + letter,
        }
        for letter in ("c", office)
    ]
    return json.dumps(membership_records, separators=(",", ":")).encode()


async def _bind_offices(fixture, copy_target, office):
    """COPY only the exact selected provider/site/address bindings."""
    await fixture.execution_connection.execute(f"""CREATE TABLE "{copy_target.schema_name}".provider_location_binding(
          provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,
          location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,
          PRIMARY KEY(provider_system,provider_id,location_id))""")
    await fixture.execution_connection.copy_records_to_table(
        "provider_location_binding",
        schema_name=copy_target.schema_name,
        records=[
            (
                "npi",
                _NPI[letter],
                fixture.sites[letter],
                letter * 64,
                "npi",
                _NPI[letter],
            )
            for letter in ("c", office)
        ],
    )


async def _admit(fixture, office, expected_head):
    """Create, genuinely admit and seal two rows in the caller transaction."""
    candidate = uuid4()
    copy_target = MembershipCopyTarget(
        *(str(uuid4()) for _ in range(3)),
        str(candidate),
        "network_candidate_" + candidate.hex,
    )
    fixture.additional_schemas.append(copy_target.schema_name)
    content = _membership_input(fixture, office)
    connection = fixture.execution_connection
    async with connection.transaction(isolation="repeatable_read"):
        approved = await pin_approved_membership_source(
            connection, approved_revision=fixture.approved_revision, control_schema=fixture.control_schema
        )
        await create_network_candidate(
            connection,
            copy_target,
            source_generations={
                "unified_address": fixture.address_source.generation_id,
                "custom_membership": approved.generation_id,
            },
            approved_custom_revision=fixture.approved_revision,
            expected_head=expected_head,
            expected_rows=2,
            control_schema=fixture.control_schema,
        )
        await _bind_offices(fixture, copy_target, office)
        receipt = await admit_network_membership_batch(
            connection,
            copy_target,
            batch_id=uuid4(),
            input_bytes=content,
            expected_input_sha256=hashlib.sha256(content).hexdigest(),
            control_schema=fixture.control_schema,
        )
        assert receipt.row_count == 2 and receipt.input_byte_count == len(content)
        assert receipt.input_sha256 == hashlib.sha256(content).hexdigest() and receipt.copy_byte_count > 21
        sealed = await seal_network_candidate(connection, copy_target, control_schema=fixture.control_schema)
        assert sealed["state"] == "sealed" and sealed["accepted_rows"] == sealed["expected_rows"] == 2
    return copy_target


async def _publish(fixture, copy_target):
    await prepare_network_candidate(
        fixture.execution_connection,
        copy_target,
        fixture.address_source,
        **fixture.writer_roles,
        control_schema=fixture.control_schema,
        compact=False,
    )
    await _seal(fixture, copy_target)
    return await _publish_prepared(fixture, copy_target)


def _http_context(fixture, reader_engine):
    """Use the genuine handler and assert public office fields directly."""
    reader_engine.update_execution_options(isolation_level="REPEATABLE READ", postgresql_readonly=True)
    app = _canonical_read_app(reader_engine, [])
    app.add_route(npi.get_near_npi, "/api/v1/npi/near/", methods=["GET"])
    return SimpleNamespace(app=app, fixture=fixture, reader_engine=reader_engine)


@pytest.fixture
async def admitted_nearby_app(serving_schema, monkeypatch):
    """Own genuine flat admission, administrator freeze and SELECT-only readers."""
    reader_engine, has_identity_schema = None, False
    async with AsyncExitStack() as stack:
        fixture = await stack.enter_async_context(asynccontextmanager(custom_db.__wrapped__)(serving_schema))
        connection, schema, source_engine = fixture.connection, fixture.control_schema, fixture.engine
        await stack.enter_async_context(fixture_zcta5(connection))
        fixture.observer = connection
        fixture.additional_schemas = []
        fixture.sites = {letter: uuid4() for letter in _NPI}
        fixture.address_source = PinnedAddressSource(schema, "retained_addresses", "synthetic-office-edition")
        try:
            await _source(fixture)
            await _named_compact_runtime(fixture, stack, monkeypatch)
            # The execution role validates against the pinned address source, so it may read it.
            await connection.execute(f'GRANT SELECT ON "{schema}".retained_addresses TO "{fixture.executor_role}"')
            assert await connection.fetchval("SELECT to_regnamespace('mrf')") is None
            async with source_engine.begin() as sql_connection:
                await sql_connection.execute(text('CREATE SCHEMA "mrf"'))
                await sql_connection.run_sync(_nearby_identity_metadata().create_all)
                await sql_connection.execute(text('INSERT INTO "mrf".npi(npi) VALUES(1000000004),(1000000491)'))
            has_identity_schema = True
            actor = _actor()
            network = await _draft(source_engine, schema, _create("network"), actor)
            approval = await _approve(connection, schema, await _command(connection, schema, network), actor)
            fixture.network_id, fixture.approved_revision = int(network["record_id"]), approval["approved_revision"]
            assert fixture.approved_revision > network["custom_revision"] > 0
            fixture.copy_target = await _admit(fixture, "a", 0)
            reader_role = fixture.roles["reader"]
            for name in ("npi", "npi_taxonomy", "nucc_taxonomy"):
                await connection.execute(f'GRANT SELECT ON "mrf"."{name}" TO "{reader_role}"')
            await connection.execute(f'GRANT USAGE ON SCHEMA "mrf" TO "{reader_role}"')
            fixture.published_manifest = await _publish(fixture, fixture.copy_target)
            assert fixture.published_manifest["approved_custom_revision"] == fixture.approved_revision
            # The API reader resolves the serving manifest by name, as in the provider route fixture.
            await connection.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{reader_role}"')
            await connection.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{reader_role}"')
            monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "synthetic-network-nearby-token")
            reader_engine = _reader_engine(source_engine, reader_role)
            async with _request_reader_database(source_engine, connection, reader_role, monkeypatch):
                yield _http_context(fixture, reader_engine)
        finally:
            if reader_engine is not None:
                await reader_engine.dispose()
            for candidate_schema in reversed(fixture.additional_schemas):
                await connection.execute(f'DROP SCHEMA IF EXISTS "{candidate_schema}" CASCADE')
                assert await connection.fetchval("SELECT to_regnamespace($1)", candidate_schema) is None
            if has_identity_schema:
                await connection.execute('DROP SCHEMA "mrf" CASCADE')
                assert await connection.fetchval("SELECT to_regnamespace('mrf')") is None


async def _page(context, query_by_name, headers, expected_office, generation):
    first = await _nearby_http_reply(context, query_by_name, headers)
    _assert_nearby_page(first, generation=generation, provider_npi=1000000004, total_count=2)
    assert first.json["has_more"] and first.json["next_cursor"]
    second = await _nearby_http_reply(context, query_by_name | {"cursor": first.json["next_cursor"]}, headers)
    _assert_nearby_page(second, generation=generation, provider_npi=1000000491, total_count=2)
    assert second.json["items"][0]["second_line"] == "Office " + expected_office.upper()
    assert not second.json["has_more"]
    return first.json["next_cursor"]


async def _arrays(fixture, copy_target):
    return await fixture.connection.fetch(
        f'SELECT location_key,plans_network_array,canonical_network_ids FROM "{copy_target.schema_name}".entity_address_unified ORDER BY location_key'
    )


async def _assert_projection_immutability(fixture, successor, old_arrays, source_before):
    """Reread both immutable projections and unchanged source/legacy arrays."""
    new_arrays = await _arrays(fixture, successor)
    assert (
        [identity_object["plans_network_array"] for identity_object in old_arrays]
        == [identity_object["plans_network_array"] for identity_object in new_arrays]
        == [[42], [42], [42]]
    )
    assert [identity_object["canonical_network_ids"] for identity_object in old_arrays] == [
        [fixture.network_id],
        [],
        [fixture.network_id],
    ]
    assert [identity_object["canonical_network_ids"] for identity_object in new_arrays] == [
        [],
        [fixture.network_id],
        [fixture.network_id],
    ]
    assert (
        await fixture.connection.fetch(
            f'SELECT * FROM "{fixture.control_schema}".retained_addresses ORDER BY location_key'
        )
        == source_before
    )
    assert await _arrays(fixture, fixture.copy_target) == old_arrays


async def _reactivate_nearby_generation(fixture, initial, current):
    """Reactivate the incumbent through the same approved transactional publication path."""
    async with fixture.execution_connection.transaction():
        rollback = await reactivate_network_serving_generation(
            fixture.execution_connection,
            generation_id=initial["generation_id"],
            expected_head=current["generation_id"],
            expected_approved_revision=fixture.approved_revision,
            control_schema=fixture.control_schema,
        )
    assert rollback.changed and rollback.generation_id == initial["generation_id"]


async def test_genuine_nearby_cutover_retains_old_office_and_reactivation(
    admitted_nearby_app,
):
    """Switch admitted office membership, retain old reads, then reactivate."""
    context, headers = (
        admitted_nearby_app,
        {
            "Authorization": "Bearer synthetic-network-nearby-token",
            "X-Network-Access-Scope": "a" * 64,
        },
    )
    fixture = context.fixture
    initial = fixture.published_manifest
    query_by_name = {
        "network_ids": str(fixture.network_id),
        "lat": "40.75",
        "long": "-73.98",
        "include_total": "1",
        "limit": "1",
    }
    retained = query_by_name | {"network_generation": str(initial["generation_id"])}
    old_cursor = await _page(context, retained, headers, "a", initial["generation_id"])
    unpinned_cursor = await _page(context, query_by_name, headers, "a", initial["generation_id"])
    source_before = await fixture.connection.fetch(
        f'SELECT * FROM "{fixture.control_schema}".retained_addresses ORDER BY location_key'
    )
    old_arrays = await _arrays(fixture, fixture.copy_target)
    successor = await _admit(fixture, "b", initial["generation_id"])
    sessions = async_sessionmaker(context.reader_engine.execution_options(isolation_level="REPEATABLE READ"))
    async with sessions() as session, session.begin():
        await session.execute(text("SET TRANSACTION READ ONLY"))
        reader = await _copy_driver(session)
        pin = await resolve_network_serving_manifest(reader, control_schema=fixture.control_schema)
        assert pin.generation_id == initial["generation_id"]
        office_sql = f'SELECT second_line FROM "{pin.schema_name}".entity_address_unified WHERE npi=$1 AND canonical_network_ids @> $2::integer[]'
        assert await reader.fetchval(office_sql, 1000000491, [fixture.network_id]) == "Office A"
        current = await _publish(fixture, successor)
        assert await resolve_network_serving_manifest(reader, control_schema=fixture.control_schema) == pin
        assert await reader.fetchval(office_sql, 1000000491, [fixture.network_id]) == "Office A"
    old_second = await _nearby_http_reply(context, retained | {"cursor": old_cursor}, headers)
    _assert_nearby_page(
        old_second,
        generation=initial["generation_id"],
        provider_npi=1000000491,
        total_count=2,
    )
    assert old_second.json["items"][0]["second_line"] == "Office A"
    await _page(context, query_by_name, headers, "b", current["generation_id"])
    refused = await _nearby_http_reply(context, query_by_name | {"cursor": unpinned_cursor}, headers)
    assert refused.status == 400
    new_retained = query_by_name | {"network_generation": str(current["generation_id"])}
    await _page(context, new_retained, headers, "b", current["generation_id"])
    await _reactivate_nearby_generation(fixture, initial, current)
    await _page(context, query_by_name, headers, "a", initial["generation_id"])
    await _page(context, new_retained, headers, "b", current["generation_id"])
    await _assert_projection_immutability(fixture, successor, old_arrays, source_before)


async def test_optional_read_error_preserves_native_membership_reader(admitted_nearby_app, caplog):
    """Recover a real SQL error without replacing the ordinary read-only session."""
    context = admitted_nearby_app
    fixture = context.fixture
    sessions = async_sessionmaker(context.reader_engine.execution_options(isolation_level="REPEATABLE READ"))
    caplog.set_level(logging.DEBUG, logger=__name__)
    assert current_network_address_scope() is None
    async with sessions() as session, session.begin():
        await session.execute(text("SET TRANSACTION READ ONLY"))
        reader = await _copy_driver(session)
        settings_sql = "SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only')"
        assert tuple(await reader.fetchrow(settings_sql)) == ("repeatable read", "on")
        pin = await resolve_network_serving_manifest(reader, control_schema=fixture.control_schema)
        assert pin.generation_id == fixture.published_manifest["generation_id"]
        binding = session.get_bind()
        with network_address_read_scope(pin, (fixture.network_id,)):
            scope = current_network_address_scope()
            async with provider_optional_read(session, logging.getLogger(__name__)):
                await session.execute(text("SELECT 1 / 0"))
            errors = [log_record for log_record in caplog.records if log_record.name == __name__]
            assert len(errors) == 1 and postgres_sqlstate(errors[0].args[-1]) == "22012"
            assert session.in_transaction() and not session.in_nested_transaction()
            assert session.get_bind() is binding and await _copy_driver(session) is reader
            assert current_network_address_scope() is scope
            assert tuple(await reader.fetchrow(settings_sql)) == ("repeatable read", "on")
            membership = f'"{pin.schema_name}".network_membership'
            assert (
                await reader.fetchval(f"SELECT count(*) FROM {membership} WHERE network_id=$1", fixture.network_id) == 2
            )
            membership_rows = await reader.fetch(
                f"SELECT provider_system,provider_id,location_id,evidence_id FROM {membership} "
                "WHERE network_id=$1 ORDER BY provider_id",
                fixture.network_id,
            )
            assert [tuple(membership_row) for membership_row in membership_rows] == [
                ("npi", _NPI[letter], fixture.sites[letter], "synthetic-office-" + letter) for letter in ("c", "a")
            ]
            assert await resolve_network_serving_manifest(reader, control_schema=fixture.control_schema) == pin
        assert current_network_address_scope() is None
    assert not session.in_transaction() and not session.in_nested_transaction()


def _observe_provider_reads(monkeypatch, fixture):
    """Observe successful native reads and hold only the first completed count."""
    counted, release, observed, stages = asyncio.Event(), asyncio.Event(), {}, []
    original_count, original_all = npi._provider_list_count, ConnectionProxy.all

    async def hold_completed_count(connection, statement, parameters, session, *, deadline=None):
        total = await original_count(connection, statement, parameters, session, deadline=deadline)
        if not observed:
            scope = current_network_address_scope()
            observed.update(total=total, session=session, manifest=scope.manifest)
            assert total == 1
            native = await _copy_driver(session)
            settings = await native.fetchrow(
                "SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only')"
            )
            assert tuple(settings) == ("repeatable read", "on")
            counted.set()
            await release.wait()
        return total

    async def observe_native_rows(connection, statement, **parameters):
        rows = await original_all(connection, statement, **parameters)
        sql = str(statement)
        if "page_npis AS (" in sql:
            stage = "page"
        elif "c.location_key = ANY(:location_keys)" in sql:
            stage = "hydration"
        else:
            return rows
        scope = current_network_address_scope()
        stages.append((stage, connection._connection, scope.manifest, [dict(row._mapping) for row in rows]))
        return rows

    monkeypatch.setattr(npi, "_provider_list_count", hold_completed_count)
    monkeypatch.setattr(ConnectionProxy, "all", observe_native_rows)
    return SimpleNamespace(counted=counted, release=release, result=observed, stages=stages)


def _assert_provider_office(reply, generation, office):
    """Require a computed total and the exact public office on the pinned generation."""
    assert reply.status_code == 200, reply.text
    body = reply.json()
    assert body["total_source"] == "computed" and body["total"] == (0 if office is None else 1)
    assert [provider["npi"] for provider in body["rows"]] == ([] if office is None else [1000000491])
    if office is not None:
        assert body["rows"][0]["second_line"] == "Office " + office.upper()
    assert reply.headers["X-Network-Generation"] == str(generation)
    assert reply.headers["Cache-Control"] == "private, no-store"


async def test_inflight_count_retains_office(admitted_nearby_app, monkeypatch):
    """Complete genuine count, page and hydration across an admitted successor publication."""
    context = admitted_nearby_app
    fixture = context.fixture
    context.reader_engine.update_execution_options(isolation_level="REPEATABLE READ", postgresql_readonly=True)
    initial = fixture.published_manifest
    successor = await _admit(fixture, "b", initial["generation_id"])
    context.app.add_route(npi.get_all, "/api/v1/npi/all", methods=["GET"])
    headers_by_name = {"Authorization": "Bearer synthetic-network-nearby-token", "X-Network-Access-Scope": "a" * 64}
    query_by_name = {
        "network_ids": str(fixture.network_id),
        "address_key": str(fixture.sites["a"]),
        "include_total": "1",
        "limit": "1",
    }
    observed = _observe_provider_reads(monkeypatch, fixture)
    listener = inflight_provider_http.__wrapped__(context, monkeypatch)
    held = None
    async with aclosing(listener):
        client = await anext(listener)
        try:
            async with asyncio.timeout(20):
                held = asyncio.create_task(
                    client.get("/api/v1/npi/all?" + urlencode(query_by_name), headers=headers_by_name)
                )
                await asyncio.wait_for(observed.counted.wait(), timeout=5)
                pin = observed.result["manifest"]
                assert observed.result["total"] == 1 and pin.generation_id == initial["generation_id"]
                assert not held.done()
                current = await asyncio.wait_for(_publish(fixture, successor), timeout=8)
                assert not held.done() and not observed.release.is_set()
                observed.release.set()
                retained = await asyncio.wait_for(held, timeout=5)
                _assert_provider_office(retained, initial["generation_id"], "a")
                assert [stage for stage, _, _, _ in observed.stages] == ["page", "hydration"]
                for _, session, manifest, native_rows in observed.stages:
                    assert session is observed.result["session"] and manifest is pin
                    assert len(native_rows) == 1 and native_rows[0]["second_line"] == "Office A"
                absent = await client.get("/api/v1/npi/all?" + urlencode(query_by_name), headers=headers_by_name)
                _assert_provider_office(absent, current["generation_id"], None)
                fresh = await client.get(
                    "/api/v1/npi/all?" + urlencode(query_by_name | {"address_key": str(fixture.sites["b"])}),
                    headers=headers_by_name,
                )
                _assert_provider_office(fresh, current["generation_id"], "b")
        finally:
            observed.release.set()
            if held is not None:
                await asyncio.wait_for(asyncio.gather(held, return_exceptions=True), timeout=5)


def _nearby_identity_metadata():
    """Describe the three task-owned identity tables used by the nearby fixture."""
    identity_metadata = MetaData()
    for model in (NPIData, NPIDataTaxonomy, NUCCTaxonomy):
        model.__table__.to_metadata(identity_metadata, schema="mrf")
    return identity_metadata
