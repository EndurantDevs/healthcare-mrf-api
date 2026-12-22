# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Native cross-query publication, cleanup, and optional legacy-read regressions."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from api import provider_profile_snapshot as snapshot
from api.endpoint import npi
from db.connection import current_session
from tests.npi_near_snapshot_postgres_support import check_near_cleanup, check_near_cutover
from tests.provider_profile_snapshot_postgres_support import (
    create_directory_partitions,
    grant_profile_reader,
    publish_family,
    snapshot_database,
)

NPI = 1000000004


async def test_profile_route_keeps_both_loaders_before_family_rename(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        reached_first_read = asyncio.Event()
        writer_started = asyncio.Event()
        loader_tasks = []

        async def state_loader(_npi):
            loader_tasks.append(asyncio.current_task())
            marker = await database.scalar(f'SELECT medical_school FROM "{schema}".cms_doctor_education')
            reached_first_read.set()
            await writer_started.wait()
            return {"marker": marker}

        async def profile_loader(_npis, **_options):
            loader_tasks.append(asyncio.current_task())
            marker = await database.scalar(f'SELECT marker FROM "{schema}".provider_directory_profile')
            return {NPI: {"profile": {"marker": marker}}}

        def compose(_npi, state, profile, _query):
            return {"generation_id": "a" * 64, "cms": state["marker"], "directory": profile["profile"]["marker"]}

        monkeypatch.setattr(npi, "fetch_provider_profile_projection", state_loader)
        monkeypatch.setattr(npi, "_fetch_provider_directory_profile_map", profile_loader)
        monkeypatch.setattr(npi, "_compose_requested_provider_profile", compose)
        reader = asyncio.create_task(npi.get_provider_profile(SimpleNamespace(args={}), str(NPI)))
        await asyncio.wait_for(reached_first_read.wait(), 3)
        publication = asyncio.create_task(publish_family(database, schema, writer_started))
        try:
            operation_result = await asyncio.wait_for(reader, 3)
            await asyncio.wait_for(publication, 3)
        finally:
            for task in (reader, publication):
                task.cancel()
            await asyncio.gather(reader, publication, return_exceptions=True)
        profile = json.loads(operation_result.body)["provider_profile"]
        assert profile["cms"] == profile["directory"] == "old"
        assert len(set(loader_tasks)) == 1
        next_result = await npi.get_provider_profile(SimpleNamespace(args={}), str(NPI))
        next_profile = json.loads(next_result.body)["provider_profile"]
        assert next_profile["cms"] == next_profile["directory"] == "new"


async def test_snapshot_pins_rows_when_independent_updates_commit(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            assert tuple((await session.execute(text("SELECT session_user,current_user"))).one()) == (
                database._reader_database._reader_login[0],
                database._reader_database._reader_login[0],
            )
            assert await session.scalar(text("SHOW transaction_read_only")) == "on"
            assert await session.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            authority = session.info["provider_profile_native_authorities"]
            assert set(authority) == {"cms-doctors", "entity-address"}
            first = await database.scalar(f'SELECT medical_school FROM "{schema}".cms_doctor_education')
            async with database.session_factory() as writer, writer.begin():
                await writer.execute(text(f"UPDATE \"{schema}\".provider_directory_profile SET marker='changed'"))
            second = await database.scalar(f'SELECT marker FROM "{schema}".provider_directory_profile')
            assert first == second == "old"
        assert snapshot._SNAPSHOT.get() is None and not session.in_transaction()


async def test_detail_snapshot_does_not_require_endpoint_headers(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        endpoint = f'"{schema}".provider_directory_endpoint'
        async with database.engine.begin() as connection:
            await connection.execute(text(f"CREATE TABLE {endpoint} (header jsonb)"))

        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            assert await session.scalar(text(f'SELECT marker FROM "{schema}".provider_directory_profile')) == "old"

        with pytest.raises(DBAPIError) as forbidden:
            async with database.reader_session() as session:
                await session.execute(text(f"SELECT header FROM {endpoint}"))
        assert snapshot.postgres_sqlstate(forbidden.value) == "42501"


async def test_cancelled_read_releases_all_relation_locks(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        await create_directory_partitions(database, schema)
        reached_read = asyncio.Event()
        sessions = []

        async def read():
            async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
                sessions.append(session)
                reached_read.set()
                await asyncio.Future()

        reader = asyncio.create_task(read())
        await asyncio.wait_for(reached_read.wait(), 3)
        reader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reader
        assert not sessions[0].in_transaction()
        async with database.engine.begin() as connection:
            roots = ", ".join(f'"{schema}"."{name}"' for name in sorted(snapshot._DIRECTORY_PARTITION_ROOTS))
            await connection.execute(text(f"LOCK TABLE {roots} IN ACCESS EXCLUSIVE MODE NOWAIT"))
        await asyncio.wait_for(publish_family(database, schema), 3)


async def test_cutover_lock_timeout_releases_snapshot(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        async with database.session_factory() as writer, writer.begin():
            await writer.execute(text(f'LOCK TABLE "{schema}".cms_doctor_education IN ACCESS EXCLUSIVE MODE'))
            with pytest.raises(ServiceUnavailable) as caught:
                async with snapshot.provider_profile_read_snapshot(database, schema) as session:
                    await session.execute(text(f'SELECT medical_school FROM "{schema}".cms_doctor_education'))
                    pytest.fail("A contended family cannot be read")
            assert "cms_doctor_education" not in str(caught.value)
            assert database._transaction_binding() is None and snapshot._SNAPSHOT.get() is None
        async with snapshot.provider_profile_read_snapshot(database, schema):
            assert await database.scalar("SELECT 1") == 1


async def test_cutover_after_setup_cannot_replace_names_before_first_loader_read(monkeypatch):
    """Setup pins qualified names and the logical generation; a cutover waits for the loader reads."""
    async with snapshot_database(monkeypatch) as (database, schema):
        writer_started = asyncio.Event()
        publication = None
        try:
            async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
                generation = session.info["provider_profile_native_authorities"]["cms-doctors"].local_generation
                publication = asyncio.create_task(publish_family(database, schema, writer_started))
                await asyncio.wait_for(writer_started.wait(), 3)
                await asyncio.sleep(0.3)
                assert not publication.done()
                marker = await session.scalar(text(f'SELECT medical_school FROM "{schema}".cms_doctor_education'))
                assert marker == "old"
            await asyncio.wait_for(publication, 3)
        finally:
            if publication is not None:
                publication.cancel()
                await asyncio.gather(publication, return_exceptions=True)
        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            authority = session.info["provider_profile_native_authorities"]["cms-doctors"]
            assert authority.local_generation == generation + 1
            assert await session.scalar(text(f'SELECT medical_school FROM "{schema}".cms_doctor_education')) == "new"


async def test_lock_conflict_retries_a_fresh_snapshot_after_real_publication(monkeypatch):
    """Only an owned setup retries after the failed Reader transaction releases its locks."""
    async with snapshot_database(monkeypatch) as (database, schema):
        entered, release = asyncio.Event(), asyncio.Event()
        sessions = []
        pin_relations = snapshot.lock_reader_relations

        async def publish():
            async with database.session_factory() as writer:
                async with writer.begin():
                    await writer.execute(
                        text(f'LOCK TABLE "{schema}".reference_family_result_generation IN ACCESS EXCLUSIVE MODE')
                    )
                    entered.set()
                    await release.wait()
                await publish_family(database, schema)

        publication = asyncio.create_task(publish())

        async def pin(session, relation_names):
            sessions.append(session)
            try:
                return await pin_relations(session, relation_names)
            except DBAPIError as error:
                assert snapshot.postgres_sqlstate(error) == "55P03" and len(sessions) == 1
                # The failed setup still holds earlier locks; publication proceeds once its transaction ends.
                release.set()
                raise

        connect_reader = database._connect_reader

        async def connect_after_publication():
            if sessions:
                # The Reader takes its snapshot at its first statement, so the retry connects only after the
                # publication released by the first attempt commits; an older snapshot is refused and retried.
                await asyncio.wait_for(publication, 3)
            return await connect_reader()

        monkeypatch.setattr(snapshot, "lock_reader_relations", pin)
        monkeypatch.setattr(database, "_connect_reader", connect_after_publication)
        try:
            await asyncio.wait_for(entered.wait(), 3)
            async with snapshot.provider_profile_read_snapshot(database, schema):
                assert await database.scalar(f'SELECT medical_school FROM "{schema}".cms_doctor_education') == "new"
                assert await database.scalar(f'SELECT marker FROM "{schema}".provider_directory_profile') == "new"
            assert len(sessions) == 2 and sessions[0] is not sessions[1]
            assert all(not session.in_transaction() for session in sessions)
            assert database._transaction_binding() is None and snapshot._SNAPSHOT.get() is None
        finally:
            release.set()
            publication.cancel()
            await asyncio.gather(publication, return_exceptions=True)


async def test_rename_setup_retries_only_a_fresh_owned_snapshot(monkeypatch):
    """A newly present name during genuine publication requires a fresh complete observation."""
    from sqlalchemy import MetaData

    from db.models import AddressAliasStateV1

    async with snapshot_database(monkeypatch) as (database, schema):
        lock_relations = snapshot.lock_reader_relations
        sessions = []

        async def rotate_during_lock(session, relation_names):
            selected_names = tuple(relation_names)
            sessions.append(session)
            if len(sessions) != 1:
                return await lock_relations(session, selected_names)
            first_name = (schema, "address_alias_artifact_state_v1")
            assert selected_names[0] == first_name
            first_lock_by_name = await lock_relations(session, (first_name,))
            assert first_lock_by_name[f"{schema}.address_alias_artifact_state_v1"] is None
            alias_idx = selected_names.index((schema, "address_alias_state_v1"))
            alias_lock_by_name = await lock_relations(session, selected_names[1 : alias_idx + 1])
            assert alias_lock_by_name[f"{schema}.address_alias_state_v1"] is None
            await publish_family(database, schema)
            alias_state = AddressAliasStateV1.__table__.to_metadata(MetaData(), schema=schema)
            async with database.engine.begin() as connection:
                await connection.run_sync(alias_state.create)
            await grant_profile_reader(database, schema, ("address_alias_state_v1",))
            remaining_locks = await lock_relations(session, selected_names[alias_idx + 1 :])
            return {**first_lock_by_name, **alias_lock_by_name, **remaining_locks}

        monkeypatch.setattr(snapshot, "lock_reader_relations", rotate_during_lock)
        async with snapshot.provider_profile_read_snapshot(database, schema) as session:
            assert await database.scalar(f'SELECT medical_school FROM "{schema}".cms_doctor_education') == "new"
            assert await database.scalar(f'SELECT marker FROM "{schema}".provider_directory_profile') == "new"
            assert session.info["provider_profile_native_authorities"]["cms-doctors"].local_generation == 2
        assert len(sessions) == 2 and sessions[0] is not sessions[1]
        assert all(not session.in_transaction() for session in sessions)
        assert database._transaction_binding() is None and snapshot._SNAPSHOT.get() is None


async def test_writer_transaction_cannot_enter_reader_snapshot(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        setup = AsyncMock(wraps=snapshot._inventory_serving_relations)
        monkeypatch.setattr(snapshot, "_inventory_serving_relations", setup)
        async with database.transaction():
            with pytest.raises(RuntimeError, match="Cannot open a Reader inside a Writer transaction"):
                async with snapshot.provider_profile_read_snapshot(database, schema):
                    pytest.fail("A borrowed transaction cannot establish a fresh repeatable-read snapshot")
        setup.assert_not_awaited()
        assert database._transaction_binding() is None


async def test_setup_retry_never_replays_a_yielded_loader(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        loader_calls = 0
        with pytest.raises(snapshot._SnapshotSetupChanged):
            async with snapshot.provider_profile_read_snapshot(database, schema):
                loader_calls += 1
                raise snapshot._SnapshotSetupChanged("synthetic loader failure")
        assert loader_calls == 1 and database._transaction_binding() is None


async def test_missing_legacy_profile_returns_existing_not_found(monkeypatch):
    async with snapshot_database(monkeypatch, populated=False) as (database, schema):
        # A stale process cache must not invent an installed projection.
        monkeypatch.setattr(npi, "_PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN", {f"{schema}.provider_directory_profile"})
        result = await npi.get_provider_profile(SimpleNamespace(args={}), str(NPI))
        assert result.status == 404
        assert json.loads(result.body)["error"] == "provider_profile_not_found"
        assert database._transaction_binding() is None


async def test_legacy_education_without_native_ledger_remains_available(monkeypatch):
    from tests.test_provider_profile_cms import _education_row

    async with snapshot_database(monkeypatch, populated=False) as (database, schema):
        await database.status(f'''CREATE TABLE "{schema}".cms_doctor_education (
            npi bigint,education_key text,medical_school text,graduation_year integer,
            generation_id text,source_json jsonb)''')
        await grant_profile_reader(database, schema, ("cms_doctor_education",))
        education_by_field = _education_row()
        await database.status(
            f'''INSERT INTO "{schema}".cms_doctor_education VALUES
                (:npi,:education_key,:medical_school,:graduation_year,:generation_id,CAST(:source_json AS jsonb))''',
            npi=NPI,
            **{**education_by_field, "source_json": json.dumps(education_by_field["source_json"])},
        )
        result = await npi.get_provider_profile(
            SimpleNamespace(args={"category": "education", "include_sources": "true"}), str(NPI)
        )
        assert result.status == 200
        profile = json.loads(result.body)["provider_profile"]
        assert profile["source_generations"] == {"cms_doctors": education_by_field["generation_id"]}
        assert profile["categories"]["education"]["items"]


@pytest.mark.parametrize("use_request_session", [False, True])
@pytest.mark.parametrize("fail_closed", [False, True])
async def test_optional_status_failure_rolls_back_only_its_savepoint(monkeypatch, use_request_session, fail_closed):
    async with snapshot_database(monkeypatch, populated=False) as (database, schema):
        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            transaction = session.get_transaction()
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            read_snapshot = await session.scalar(text("SELECT pg_catalog.pg_current_snapshot()::text"))
            assert database.has_reader_session() and current_session() is session
            assert await session.scalar(
                text("SELECT current_user=session_user AND current_user::text=:login"),
                {"login": database._reader_database._reader_login[0]},
            )

            lookup = npi._fetch_location_status_by_record_id(
                ["provider_directory_fhir:practitioner_role:example:role:location"],
                session=session,
                use_request_session=use_request_session,
                fail_closed=fail_closed,
            )
            if fail_closed:
                with pytest.raises(DBAPIError) as caught:
                    await lookup
                assert snapshot.postgres_sqlstate(caught.value) == "42P01"
            else:
                assert await lookup == {}

            assert database.has_reader_session() and current_session() is session
            assert session.get_transaction() is transaction and transaction.is_active
            assert session.get_nested_transaction() is None
            assert await session.scalar(text("SELECT pg_backend_pid()")) == pid
            assert await session.scalar(text("SELECT pg_catalog.pg_current_snapshot()::text")) == read_snapshot
            assert (await session.execute(text("SELECT 1"))).scalar_one() == 1


def _detail_loaders(database, schema):
    """Read every response component through the handler's real bound snapshot."""
    marker_reads = []

    async def read_marker(table, session):
        assert database.has_reader_session() and current_session() is session
        column = {"doctor_clinician_address": "city", "cms_doctor_group_site": "org_pac_id"}.get(table, "marker")
        value = await session.scalar(text(f'SELECT {column} FROM "{schema}".{table}'))
        marker_reads.append(value)
        return value

    async def profile_loader(_npis, *, session, **_options):
        marker = await read_marker("provider_directory_profile", session)
        return {NPI: {"profile": {"generation_id": marker}}}

    async def detail_loader(_npi, *, session, **_options):
        await read_marker("doctor_clinician_address", session)
        return {"npi": NPI, "address_list": []}

    async def address_loader(_npi, *, session, **_options):
        marker = await read_marker("entity_address_unified", session)
        return [
            {
                "npi": NPI,
                "checksum": 1,
                "type": "practice",
                "first_line": marker + " Example Street",
                "city_name": "Example",
                "state_name": "IL",
                "postal_code": "60001",
                "lat": None,
                "long": None,
                "address_key": "00000000-0000-0000-0000-000000000001",
            }
        ]

    async def enrichment_loader(_npi, *, session, **_options):
        return {"summary": {"marker": await read_marker("cms_doctor_group_site", session)}}

    async def hydrate(_npi, addresses, **_options):
        return addresses

    return marker_reads, profile_loader, detail_loader, address_loader, enrichment_loader, hydrate


async def test_detail_reads_finish_before_geocoding(monkeypatch):
    async with snapshot_database(monkeypatch) as (database, schema):
        monkeypatch.setenv("HLTHPRT_API_READER_ENABLED", "true")
        pin = AsyncMock()
        monkeypatch.setattr("api.reference_family_reads.pin_claims_reader", pin)
        callbacks_by_kind = {}
        app = SimpleNamespace(
            listener=lambda _name: lambda callback: callback,
            middleware=lambda name: lambda callback: callbacks_by_kind.setdefault(name, callback),
        )
        database.init_app(app)
        geocode_reader_scopes = []
        marker_reads, profile_loader, detail_loader, address_loader, enrichment_loader, hydrate = _detail_loaders(
            database, schema
        )

        async def geocode(*_args, **_options):
            geocode_reader_scopes.append(database.has_reader_session())
            assert not database.has_reader_session() and database._transaction_binding() is None
            assert snapshot._SNAPSHOT.get() is None
            await asyncio.wait_for(publish_family(database, schema), 3)
            return json.dumps({"features": [{"geometry": {"coordinates": [-87, 41]}}]})

        monkeypatch.setattr(npi, "_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS", 0)
        monkeypatch.setattr(npi, "_fetch_provider_directory_profile_map", profile_loader)
        monkeypatch.setattr(npi, "_build_npi_details", detail_loader)
        monkeypatch.setattr(npi, "_fetch_npi_location_candidates", address_loader)
        monkeypatch.setattr(npi, "_fetch_provider_directory_address_overlay", AsyncMock(return_value=[]))
        monkeypatch.setattr(npi, "_hydrate_selected_provider_locations", hydrate)
        monkeypatch.setattr(npi, "_fetch_other_names", AsyncMock(return_value=[]))
        monkeypatch.setattr(npi, "_fetch_provider_enrichment_detail", enrichment_loader)
        monkeypatch.setattr(npi, "download_it", geocode)
        request = SimpleNamespace(
            path=f"/api/v1/npi/id/{NPI}",
            ctx=SimpleNamespace(),
            args={"sync_geocode": "1", "include_profile": "1"},
            app=SimpleNamespace(
                config={
                    "GEOCODE_MAPBOX_STYLE_KEY_PARAM": "token",
                    "GEOCODE_MAPBOX_STYLE_KEY": '["synthetic"]',
                    "GEOCODE_MAPBOX_STYLE_URL": "https://example.invalid/",
                }
            ),
        )
        await callbacks_by_kind["request"](request)
        try:
            operation_result = await npi.get_npi(request, str(NPI))
        finally:
            await callbacks_by_kind["response"](request, SimpleNamespace(status=200))
        pin.assert_not_awaited()
        assert geocode_reader_scopes == [False]
        response_by_field = json.loads(operation_result.body)
        assert marker_reads == ["old"] * 4
        assert response_by_field["provider_directory_profile"]["generation_id"] == "old"
        assert response_by_field["provider_enrichment"]["summary"]["marker"] == "old"
        assert response_by_field["address_list"][0]["lat"] == 41
        assert await database.scalar(f'SELECT marker FROM "{schema}".entity_address_unified') == "new"


async def test_near_read_snapshot_blocks_cutover(monkeypatch):
    """Keep page, count, metadata and encoding on the original serving heap."""
    await check_near_cutover(monkeypatch)


async def test_near_read_failure_releases_snapshot(monkeypatch):
    """A native query error must release the Reader before publication."""
    await check_near_cleanup(monkeypatch, cancelled=False)


async def test_near_cancellation_releases_snapshot(monkeypatch):
    """Cancellation must release the Reader before publication."""
    await check_near_cleanup(monkeypatch, cancelled=True)


@pytest.mark.parametrize(
    "populated,partition_kind", [(False, "single"), (True, "single"), (True, "history"), (True, "default")]
)
async def test_directory_partition_snapshot_reads_native_models(monkeypatch, populated, partition_kind):
    """The actual catalog admits empty roots and ordinary leaves under the same Reader."""
    async with snapshot_database(monkeypatch) as (database, schema):
        await create_directory_partitions(database, schema, populated=populated, partition_kind=partition_kind)
        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            for name in sorted(snapshot._DIRECTORY_PARTITION_ROOTS):
                result = await session.execute(text(f'SELECT count(*) FROM "{schema}"."{name}"'))
                assert result.scalar() == int(populated)
                assert snapshot.snapshot_relation_available(f"{schema}.{name}") is True
            assert await session.scalar(text("SHOW transaction_read_only")) == "on"
            assert await session.scalar(text("SHOW transaction_isolation")) == "repeatable read"
        assert not session.in_transaction() and snapshot._SNAPSHOT.get() is None


@pytest.mark.parametrize("topology", ["wrong-key", "nested", "inheritance"])
async def test_directory_partition_snapshot_refuses_unsupported_shapes(monkeypatch, topology):
    async with snapshot_database(monkeypatch) as (database, schema):
        name = "provider_directory_dataset_resource"
        root = f'"{schema}"."{name}"'
        partitioning = (
            ""
            if topology == "inheritance"
            else f" PARTITION BY LIST ({'marker' if topology == 'wrong-key' else 'dataset_id'})"
        )
        await database.status(f"CREATE TABLE {root} (dataset_id text, marker text){partitioning}")
        if topology == "nested":
            await database.status(
                f"CREATE TABLE \"{schema}\".leaf PARTITION OF {root} FOR VALUES IN ('fixture') PARTITION BY LIST(marker)"
            )
        elif topology == "inheritance":
            await database.status(f'CREATE TABLE "{schema}".leaf () INHERITS ({root})')
        await grant_profile_reader(database, schema, (name,))
        with pytest.raises(ServiceUnavailable):
            async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True):
                pytest.fail("unsupported partition shape reached a loader")
        assert database._transaction_binding() is None and snapshot._SNAPSHOT.get() is None


async def test_directory_partition_snapshot_blocks_leaf_detach(monkeypatch):
    """Legacy recursive locks preserve existing leaf semantics until the Reader exits."""
    async with snapshot_database(monkeypatch) as (database, schema):
        await create_directory_partitions(database, schema)
        root = f'"{schema}".provider_directory_dataset_resource'
        detach = text(f'ALTER TABLE {root} DETACH PARTITION "{schema}".provider_directory_dataset_resource_leaf')
        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            assert (await session.execute(text(f"SELECT count(*) FROM {root}"))).scalar() == 1
            with pytest.raises(DBAPIError) as caught:
                async with database.engine.begin() as writer:
                    await writer.execute(text("SET LOCAL lock_timeout='50ms'"))
                    await writer.execute(detach)
            assert snapshot.postgres_sqlstate(caught.value) == "55P03"
            assert (await session.execute(text(f"SELECT count(*) FROM {root}"))).scalar() == 1
        async with database.engine.begin() as writer:
            await writer.execute(text("SET LOCAL lock_timeout='250ms'"))
            await writer.execute(detach)
        async with snapshot.provider_profile_read_snapshot(database, schema, include_detail=True) as session:
            assert (await session.execute(text(f"SELECT count(*) FROM {root}"))).scalar() == 0


async def test_profile_reader_grants_cover_common_geo_metadata_without_write_permissions(monkeypatch):
    from tests.provider_profile_snapshot_postgres_support import READ_TABLES
    from tests.ptg2_serving_address_evidence_postgres_support import _create_geo_assurance_state_table

    async with snapshot_database(monkeypatch, populated=False) as (database, schema):
        await _create_geo_assurance_state_table(database, schema)
        await grant_profile_reader(database, schema, READ_TABLES)
        qualified = f'"{schema}"."entity_address_geo_assurance_state"'
        async with snapshot.provider_profile_read_snapshot(database, schema) as session:
            assert snapshot.snapshot_relation_available(f"{schema}.entity_address_geo_assurance_state") is True
            assert await session.scalar(text(f"SELECT count(*) FROM {qualified}")) == 1
            assert await session.scalar(text("SHOW transaction_read_only")) == "on"
            assert await session.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            for privilege in ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"):
                assert (
                    await session.scalar(
                        text("SELECT has_table_privilege(current_user,:relation,:privilege)"),
                        {"relation": qualified, "privilege": privilege},
                    )
                    is False
                )
        assert not session.in_transaction() and snapshot._SNAPSHOT.get() is None
