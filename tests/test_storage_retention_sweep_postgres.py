# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration coverage for non-blocking storage retention sweeps."""

from __future__ import annotations

import os
from datetime import timedelta
from uuid import uuid4, uuid5

import asyncpg
import pytest
from sqlalchemy import text

from process import network_address_artifact
from process import storage_retention_sweep as sweep
from process.storage_retention_sweep import _has_retired_superseded_catalog, run_storage_retention_sweep
from tests.provider_directory_source_postgres_support import source_component_database
from tests.test_network_address_artifact_postgres import _rotate
from tests.test_network_address_artifact_postgres import address_db as address_db


async def _seed_control_tables(connection: asyncpg.Connection, control_schema: str) -> None:
    await connection.execute(f'CREATE SCHEMA "{control_schema}"')
    await connection.execute(
        f'CREATE TABLE "{control_schema}".network_serving_control '
        "(id integer PRIMARY KEY, generation_id bigint, metadata_generation text)"
    )
    await connection.execute(
        f'CREATE TABLE "{control_schema}".network_serving_manifest '
        "(generation_id bigint PRIMARY KEY, candidate_id uuid NOT NULL, eligible boolean NOT NULL DEFAULT true)"
    )
    await connection.execute(
        f'CREATE TABLE "{control_schema}".network_membership_candidate '
        "(candidate_id uuid PRIMARY KEY, dataset_id uuid, schema_name text NOT NULL, state text NOT NULL, "
        "source_generations jsonb NOT NULL DEFAULT '{}'::jsonb, "
        "source_recipes_json jsonb NOT NULL DEFAULT '[]'::jsonb, "
        "validation_json jsonb NOT NULL DEFAULT '{}'::jsonb)"
    )
    await connection.execute(
        f'CREATE TABLE "{control_schema}".registry_fhir_catalog_snapshot '
        "(metadata_generation text PRIMARY KEY, schema_name text NOT NULL, network_generation bigint, "
        "custody_json jsonb NOT NULL DEFAULT '{}'::jsonb, published_at timestamptz)"
    )
    await connection.execute(
        f'CREATE TABLE "{control_schema}".registry_publication_request '
        "(request_id uuid PRIMARY KEY, state text NOT NULL, lease_id uuid, lease_expires_at timestamptz, "
        "command_json jsonb, result_json jsonb, updated_at timestamptz)"
    )
    await connection.execute(f'CREATE TABLE "{control_schema}".network_candidate_custody (candidate_id uuid)')


async def _seed_control_rows(connection: asyncpg.Connection, names_by_role: dict[str, str]) -> None:
    control_schema = names_by_role["control"]
    candidate_id = uuid4()
    await connection.execute(f'INSERT INTO "{control_schema}".network_serving_control VALUES (1, 2, $1)', "meta_kept")
    await connection.execute(
        f"""INSERT INTO "{control_schema}".network_membership_candidate
        (candidate_id, schema_name, state, source_generations, validation_json)
        VALUES ($1, $2, 'published', jsonb_build_object('fhir_catalog', $3::text),
                jsonb_build_object('retained_table', $4::text))""",
        candidate_id,
        names_by_role["candidate"],
        "meta_kept",
        names_by_role["kept_addr"],
    )
    await connection.execute(
        f'INSERT INTO "{control_schema}".network_serving_manifest (generation_id, candidate_id, eligible) '
        "VALUES (2, $1, true)",
        candidate_id,
    )
    await connection.execute(
        f"""INSERT INTO "{control_schema}".registry_fhir_catalog_snapshot
        (metadata_generation, schema_name, network_generation, published_at)
        VALUES ($1, $2, 2, now()), ($3, $4, 2, now() - interval '3 days')""",
        "meta_kept",
        names_by_role["kept_catalog"],
        "meta_old",
        names_by_role["superseded_catalog"],
    )


async def _seed_fixture_schemas(connection: asyncpg.Connection) -> dict[str, str]:
    names_by_role = {
        "control": "retention_ctrl_" + uuid4().hex,
        "data": "retention_data_" + uuid4().hex,
        "candidate": "network_candidate_" + uuid4().hex,
        "kept_catalog": "fhir_catalog_" + uuid4().hex,
        "superseded_catalog": "fhir_catalog_" + uuid4().hex,
        "orphan_catalog": "fhir_catalog_" + uuid4().hex,
        "kept_typed": "registry_fhir_typed_" + uuid4().hex,
        "orphan_typed": "registry_fhir_typed_" + uuid4().hex,
        "locked_orphan": "registry_fhir_witness_" + uuid4().hex,
        "kept_addr": "entity_address_unified_retained_" + uuid4().hex[:24],
        "dead_addr": "entity_address_unified_retained_" + uuid4().hex[:24],
    }
    await _seed_control_tables(connection, names_by_role["control"])
    await connection.execute(f'CREATE SCHEMA "{names_by_role["data"]}"')
    for table_name in (
        "openaddresses_geocode",
        "openaddresses_geocode_old",
        names_by_role["kept_addr"],
        names_by_role["dead_addr"],
    ):
        await connection.execute(f'CREATE TABLE "{names_by_role["data"]}"."{table_name}" (id integer PRIMARY KEY)')
    for role in (
        "candidate",
        "kept_catalog",
        "superseded_catalog",
        "orphan_catalog",
        "kept_typed",
        "orphan_typed",
        "locked_orphan",
    ):
        await connection.execute(f'CREATE SCHEMA "{names_by_role[role]}"')
    await connection.execute(f'CREATE TABLE "{names_by_role["candidate"]}".network_source_inventory (recipe_json text)')
    await connection.execute(
        f'INSERT INTO "{names_by_role["candidate"]}".network_source_inventory VALUES ($1)', names_by_role["kept_typed"]
    )
    for role in ("kept_catalog", "superseded_catalog", "orphan_catalog"):
        await connection.execute(
            f'CREATE TABLE "{names_by_role[role]}".registry_fhir_catalog_source (descriptor_json jsonb)'
        )
    await connection.execute(f'CREATE TABLE "{names_by_role["kept_typed"]}".provider_fact (id integer)')
    await connection.execute(f'CREATE TABLE "{names_by_role["orphan_typed"]}".provider_fact (id integer)')
    await connection.execute(
        f'CREATE VIEW "{names_by_role["orphan_typed"]}".provider_fact_v '
        f'AS SELECT id FROM "{names_by_role["orphan_typed"]}".provider_fact'
    )
    await connection.execute(f'CREATE TABLE "{names_by_role["locked_orphan"]}".witness_fact (id integer)')
    await _seed_control_rows(connection, names_by_role)
    return names_by_role


async def _assert_post_sweep_state(connection: asyncpg.Connection, names_by_role: dict[str, str]) -> None:
    data_schema = names_by_role["data"]
    assert await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}"."{names_by_role["kept_addr"]}"')
    assert (
        await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}"."{names_by_role["dead_addr"]}"') is None
    )
    assert await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}".openaddresses_geocode')
    assert await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}".openaddresses_geocode_old') is None
    assert await connection.fetchval("SELECT to_regnamespace($1)", names_by_role["kept_typed"])
    assert await connection.fetchval("SELECT to_regnamespace($1)", names_by_role["orphan_typed"]) is None
    assert await connection.fetchval("SELECT to_regnamespace($1)", names_by_role["superseded_catalog"]) is None
    assert await connection.fetchval("SELECT to_regnamespace($1)", names_by_role["orphan_catalog"]) is None
    assert await connection.fetchval("SELECT to_regnamespace($1)", names_by_role["locked_orphan"])


def _assert_dry_run_report(dry_report: dict, names_by_role: dict[str, str]) -> None:
    assert dry_report["state"] == "dry_run"
    assert dry_report["steps"]["superseded_published_catalogs"]["schemas"] == [names_by_role["superseded_catalog"]]
    assert names_by_role["orphan_catalog"] in dry_report["steps"]["orphaned_fhir_catalogs"]["schemas"]
    assert names_by_role["kept_catalog"] not in dry_report["steps"]["orphaned_fhir_catalogs"]["schemas"]
    assert dry_report["steps"]["retained_address_tables"]["tables"] == [names_by_role["dead_addr"]]
    assert dry_report["steps"]["openaddresses_old_table"]["tables"] == ["openaddresses_geocode_old"]
    assert names_by_role["orphan_typed"] in dry_report["steps"]["orphaned_capture_schemas"]["schemas"]
    assert names_by_role["kept_typed"] not in dry_report["steps"]["orphaned_capture_schemas"]["schemas"]


async def _drop_fixture_schemas(connection: asyncpg.Connection, names_by_role: dict[str, str]) -> None:
    for role in (
        "control",
        "data",
        "candidate",
        "kept_catalog",
        "superseded_catalog",
        "orphan_catalog",
        "kept_typed",
        "orphan_typed",
        "locked_orphan",
    ):
        if role in names_by_role:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{names_by_role[role]}" CASCADE')


@pytest.mark.asyncio
async def test_storage_retention_sweep_postgres_end_to_end():
    """Verify dry run, live execution, and lock deferral end to end against PostgreSQL."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://")
    connection = await asyncpg.connect(pg_url)
    locker = await asyncpg.connect(pg_url)
    names_by_role: dict[str, str] = {}
    try:
        names_by_role = await _seed_fixture_schemas(connection)
        dry_report = await run_storage_retention_sweep(
            connection,
            data_schema=names_by_role["data"],
            control_schema=names_by_role["control"],
            stale_after=timedelta(hours=24),
            should_execute=False,
        )
        _assert_dry_run_report(dry_report, names_by_role)
        async with locker.transaction():
            await locker.execute(f'LOCK TABLE "{names_by_role["locked_orphan"]}".witness_fact IN ACCESS SHARE MODE')
            exec_report = await run_storage_retention_sweep(
                connection,
                data_schema=names_by_role["data"],
                control_schema=names_by_role["control"],
                stale_after=timedelta(hours=24),
                should_execute=True,
            )
        assert exec_report["state"] == "executed"
        assert exec_report["steps"]["superseded_published_catalogs"]["schemas"] == [names_by_role["superseded_catalog"]]
        assert names_by_role["orphan_catalog"] in exec_report["steps"]["orphaned_fhir_catalogs"]["schemas"]
        assert exec_report["steps"]["retained_address_tables"]["tables"] == [names_by_role["dead_addr"]]
        assert exec_report["steps"]["openaddresses_old_table"]["tables"] == ["openaddresses_geocode_old"]
        assert names_by_role["orphan_typed"] in exec_report["steps"]["orphaned_capture_schemas"]["schemas"]
        assert names_by_role["locked_orphan"] in exec_report["steps"]["orphaned_capture_schemas"]["deferred"]
        await _assert_post_sweep_state(connection, names_by_role)
    finally:
        await _drop_fixture_schemas(connection, names_by_role)
        await locker.close()
        await connection.close()


@pytest.mark.asyncio
async def test_superseded_catalog_lock_timeout_rolls_back_metadata_and_retries():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://")
    connection = await asyncpg.connect(pg_url)
    locker = await asyncpg.connect(pg_url)
    control_schema = "retention_retry_" + uuid4().hex
    retry_cat = "fhir_catalog_" + uuid4().hex
    try:
        await _seed_control_tables(connection, control_schema)
        await connection.execute(f'CREATE SCHEMA "{retry_cat}"')
        await connection.execute(f'CREATE TABLE "{retry_cat}".registry_fhir_catalog_source (descriptor_json jsonb)')
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_serving_control VALUES (1, 2, $1)', "meta_head"
        )
        await connection.execute(
            f'INSERT INTO "{control_schema}".registry_fhir_catalog_snapshot '
            "(metadata_generation, schema_name, network_generation, published_at) "
            "VALUES ('meta_retry', $1, 2, now() - interval '3 days')",
            retry_cat,
        )
        async with locker.transaction():
            await locker.execute(f'LOCK TABLE "{retry_cat}".registry_fhir_catalog_source IN ACCESS SHARE MODE')
            is_retired = await _has_retired_superseded_catalog(
                connection, f'"{control_schema}"', "meta_retry", retry_cat
            )
        assert is_retired is False
        remaining = await connection.fetchval(
            f'SELECT count(*) FROM "{control_schema}".registry_fhir_catalog_snapshot '
            "WHERE metadata_generation='meta_retry'"
        )
        assert remaining == 1
        assert await connection.fetchval("SELECT to_regnamespace($1)", retry_cat) is not None

        retry_report = await run_storage_retention_sweep(
            connection, data_schema=control_schema, control_schema=control_schema, should_execute=True
        )
        assert retry_report["steps"]["superseded_published_catalogs"]["schemas"] == [retry_cat]
        assert await connection.fetchval("SELECT to_regnamespace($1)", retry_cat) is None
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{retry_cat}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{control_schema}" CASCADE')
        await locker.close()
        await connection.close()


@pytest.mark.asyncio
async def test_storage_retention_sweep_protects_real_snapshot_retention_relations(monkeypatch):
    """Verify retention sweep reads relation_name from hp_snapshot_retention.relation."""
    async with source_component_database(monkeypatch) as component:
        kept_addr = "entity_address_unified_retained_" + uuid4().hex[:24]
        dead_addr = "entity_address_unified_retained_" + uuid4().hex[:24]
        data_schema = "retention_real_" + uuid4().hex
        control_schema = "retention_ctrl_" + uuid4().hex
        async with component.admin_engine.begin() as admin:
            await admin.execute(text(f'CREATE SCHEMA "{data_schema}"'))
            await admin.execute(text(f'CREATE TABLE "{data_schema}"."{kept_addr}" (id integer PRIMARY KEY)'))
            await admin.execute(text(f'CREATE TABLE "{data_schema}"."{dead_addr}" (id integer PRIMARY KEY)'))
            await admin.execute(
                text(
                    "INSERT INTO hp_snapshot_retention.relation (schema_name,relation_name,generation_id) "
                    "VALUES (:schema,:relation,:generation)"
                ),
                {"schema": data_schema, "relation": kept_addr, "generation": uuid4()},
            )
        pg_url = component.admin_engine.url.render_as_string(hide_password=False).replace(
            "postgresql+asyncpg://", "postgresql://"
        )
        connection = await asyncpg.connect(pg_url)
        try:
            await _seed_control_tables(connection, control_schema)
            report = await run_storage_retention_sweep(
                connection, data_schema=data_schema, control_schema=control_schema, should_execute=False
            )
            assert report["steps"]["retained_address_tables"]["tables"] == [dead_addr]
        finally:
            await connection.execute("DELETE FROM hp_snapshot_retention.relation WHERE schema_name=$1", data_schema)
            await connection.execute(f'DROP SCHEMA IF EXISTS "{data_schema}" CASCADE')
            await connection.execute(f'DROP SCHEMA IF EXISTS "{control_schema}" CASCADE')
            await connection.close()


@pytest.mark.asyncio
async def test_orphan_catalog_sweep_defers_when_peer_registry_lock_is_active():
    """Orphan catalog sweep preserves an unregistered catalog while a peer registry holds its lock."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://")
    connection = await asyncpg.connect(pg_url)
    peer = await asyncpg.connect(pg_url)
    primary_ctrl = "retention_primary_" + uuid4().hex
    peer_ctrl = "retention_peer_" + uuid4().hex
    peer_cat = "fhir_catalog_" + uuid4().hex
    try:
        await _seed_control_tables(connection, primary_ctrl)
        await _seed_control_tables(connection, peer_ctrl)
        await connection.execute(f'CREATE SCHEMA "{peer_cat}"')
        assert await peer.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1,0))", "registry-fhir-catalog:" + peer_ctrl
        )
        report = await run_storage_retention_sweep(
            connection, data_schema=primary_ctrl, control_schema=primary_ctrl, should_execute=True
        )
        assert report["steps"]["orphaned_fhir_catalogs"] == {"state": "catalog_run_active", "schemas": []}
        assert await connection.fetchval("SELECT to_regnamespace($1)", peer_cat) is not None
    finally:
        await peer.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", "registry-fhir-catalog:" + peer_ctrl)
        await connection.execute(f'DROP SCHEMA IF EXISTS "{peer_cat}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{peer_ctrl}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{primary_ctrl}" CASCADE')
        await peer.close()
        await connection.close()


@pytest.mark.asyncio
async def test_orphan_catalog_sweep_aborts_on_mid_sweep_peer_registry(monkeypatch):
    """Abort orphan catalog drop if a peer registry creates a catalog after initial lock recheck."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://")
    connection = await asyncpg.connect(pg_url)
    peer = await asyncpg.connect(pg_url)
    primary_ctrl = "retention_primary_" + uuid4().hex
    peer_ctrl = "retention_peer_" + uuid4().hex
    peer_cat = "fhir_catalog_" + uuid4().hex
    original_candidates = sweep._orphan_catalog_candidates

    async def _discover_after_peer_creation(conn, control_schemas, referenced_tokens):
        await _seed_control_tables(peer, peer_ctrl)
        await peer.execute(f'CREATE SCHEMA "{peer_cat}"')
        return await original_candidates(conn, control_schemas, referenced_tokens)

    try:
        await _seed_control_tables(connection, primary_ctrl)
        monkeypatch.setattr(sweep, "_orphan_catalog_candidates", _discover_after_peer_creation)
        report = await run_storage_retention_sweep(
            connection, data_schema=primary_ctrl, control_schema=primary_ctrl, should_execute=True
        )
        assert report["steps"]["orphaned_fhir_catalogs"] == {"state": "catalog_run_active", "schemas": []}
        assert await connection.fetchval("SELECT to_regnamespace($1)", peer_cat) is not None
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{peer_cat}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{peer_ctrl}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{primary_ctrl}" CASCADE')
        await peer.close()
        await connection.close()


@pytest.mark.asyncio
async def test_stale_request_rejects_only_its_own_unfinished_build():
    """A rejected request takes its unfinished build with it; live, served and unrelated builds keep their state."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    control = "retention_ctrl_" + uuid4().hex
    request_ids_by_name = {name: uuid4() for name in ("stale", "earlier", "live", "served")}
    request_states_by_name = {
        "stale": ("running", "3 days"),
        "earlier": ("rejected", None),
        "live": ("running", "-5 minutes"),
        "served": ("rejected", None),
    }
    try:
        await _seed_control_tables(connection, control)
        await connection.execute(f'INSERT INTO "{control}".network_serving_control VALUES (1, 2, $1)', "meta_head")
        for name, request_id in request_ids_by_name.items():
            state, lease_age = request_states_by_name[name]
            await connection.execute(
                f'INSERT INTO "{control}".registry_publication_request '
                "(request_id, state, lease_expires_at, command_json) "
                "VALUES ($1, $2, now() - $3::text::interval, '{\"expected_serving_generation\": 1}')",
                request_id,
                state,
                lease_age,
            )
            await connection.execute(
                f'INSERT INTO "{control}".network_membership_candidate '
                "(candidate_id, dataset_id, schema_name, state) VALUES ($1, $2, $3, $4)",
                uuid4(),
                uuid5(request_id, "dataset"),
                name,
                "published" if name == "served" else "validated",
            )
        report = await sweep._sweep_expired_publication_requests(
            connection, control, timedelta(hours=48), should_execute=True
        )
        assert report == {
            "state": "retired",
            "request_ids": [str(request_ids_by_name["stale"])],
            "rejected_candidate_schemas": ["earlier", "stale"],
        }
        candidate_entries = await connection.fetch(
            f'SELECT schema_name, state FROM "{control}".network_membership_candidate'
        )
        assert {entry["schema_name"]: entry["state"] for entry in candidate_entries} == {
            "stale": "rejected",
            "earlier": "rejected",
            "live": "validated",
            "served": "published",
        }
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{control}" CASCADE')
        await connection.close()


async def _seed_geo_search_generation(
    connection: asyncpg.Connection,
    data_schema: str,
    generation: int,
    *,
    age_hours: int | None,
    is_current: bool,
    previous_generation: int | None = None,
    record_lineage: bool = True,
) -> None:
    await connection.execute(f'CREATE TABLE "{data_schema}".provider_geo_search_g{generation} (id integer)')
    if is_current:
        await connection.execute(
            f'UPDATE "{data_schema}".provider_geo_search_state SET is_current = false WHERE is_current'
        )
    published_sql = "NULL" if age_hours is None else "clock_timestamp() - $4::interval"
    params = (
        (generation, f"provider_geo_search_g{generation}", is_current)
        if age_hours is None
        else (generation, f"provider_geo_search_g{generation}", is_current, timedelta(hours=age_hours))
    )
    await connection.execute(
        f'INSERT INTO "{data_schema}".provider_geo_search_state '
        "(generation, table_name, address_input, npi_input, include_service_locations, row_count, identity_unique, "
        "published_at, is_current) "
        f"VALUES ($1, $2, '[]', '[]', true, 1, true, {published_sql}, $3)",
        *params,
    )
    if record_lineage and age_hours is not None:
        await connection.execute(
            f'INSERT INTO "{data_schema}".provider_geo_search_lineage (generation, previous_generation) '
            "VALUES ($1, $2) ON CONFLICT (generation) DO UPDATE SET previous_generation = EXCLUDED.previous_generation",
            generation,
            previous_generation,
        )


async def _run_geo_sweep_step(
    connection: asyncpg.Connection,
    data_schema: str,
    control_schema: str,
    *,
    should_execute: bool,
) -> dict[str, object]:
    report_by_field = await run_storage_retention_sweep(
        connection,
        data_schema=data_schema,
        control_schema=control_schema,
        keep_recent=1,
        should_execute=should_execute,
    )
    return report_by_field["steps"]["provider_geo_search_generations"]


async def _seed_geo_search_fixture(connection: asyncpg.Connection, data_schema: str, control_schema: str) -> None:
    from process import provider_geo_search as geo_builder

    await _seed_control_tables(connection, control_schema)
    await connection.execute(f'CREATE SCHEMA "{data_schema}"')
    await geo_builder._ensure_state_table(connection, data_schema)
    for generation, age_hours, is_current, prev_gen in (
        (9, None, False, None),
        (10, 3, False, None),
        (11, 2, False, 10),
        (12, 1, True, 11),
    ):
        await _seed_geo_search_generation(
            connection,
            data_schema,
            generation,
            age_hours=age_hours,
            is_current=is_current,
            previous_generation=prev_gen,
        )


@pytest.mark.asyncio
async def test_storage_retention_sweep_retires_geo_search_preserving_rollback_and_high_water():
    """Verify sweep reclaims retired/abandoned geo tables, protects both rollback slots & high-water ID, and skips BUILD_LOCK_ID."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://")
    connection, locker = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema, control_schema = "retention_geo_data_" + uuid4().hex, "retention_geo_ctrl_" + uuid4().hex
    try:
        from process import provider_geo_search as geo_builder

        await _seed_geo_search_fixture(connection, data_schema, control_schema)
        assert await geo_builder.rollback_provider_geo_search(connection, schema=data_schema) == {
            "status": "rolled_back",
            "from": 12,
            "to": 11,
        }
        await locker.execute("SELECT pg_advisory_lock($1)", geo_builder.BUILD_LOCK_ID)
        try:
            assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True) == {
                "state": "deferred",
                "reason": "build_in_progress",
                "tables": [],
            }
        finally:
            await locker.execute("SELECT pg_advisory_unlock($1)", geo_builder.BUILD_LOCK_ID)
        assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True) == {
            "state": "retired",
            "tables": ["provider_geo_search_g9"],
            "deferred": [],
        }
        await _seed_geo_search_generation(
            connection, data_schema, 13, age_hours=0, is_current=True, previous_generation=11
        )
        async with locker.transaction():
            await locker.execute(f'LOCK TABLE "{data_schema}".provider_geo_search_g12 IN ACCESS SHARE MODE')
            locked_step = await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True)
        assert locked_step == {
            "state": "retired",
            "tables": ["provider_geo_search_g10"],
            "deferred": ["provider_geo_search_g12"],
        }
        assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=False) == {
            "state": "listed",
            "tables": ["provider_geo_search_g12"],
        }
        assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True) == {
            "state": "retired",
            "tables": ["provider_geo_search_g12"],
            "deferred": [],
        }
        remaining_rows = await connection.fetch(
            f'SELECT generation, is_current FROM "{data_schema}".provider_geo_search_state ORDER BY generation'
        )
        assert [(entry["generation"], entry["is_current"]) for entry in remaining_rows] == [(11, False), (13, True)]
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{data_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{control_schema}" CASCADE')
        await locker.close()
        await connection.close()


async def _seed_pre_upgrade_geo_fixture(connection: asyncpg.Connection, data_schema: str, control_schema: str) -> None:
    from process import provider_geo_search as geo_builder

    await _seed_control_tables(connection, control_schema)
    await connection.execute(f'CREATE SCHEMA "{data_schema}"')
    await geo_builder._ensure_state_table(connection, data_schema)
    # Pre-upgrade / legacy-writer rows G10, G11, G12 have no destination-local lineage rows yet.
    for generation, age_hours, is_current in (
        (8, 5, False),
        (9, None, False),
        (10, 4, False),
        (11, 2, False),
        (12, 1, True),
    ):
        await _seed_geo_search_generation(
            connection, data_schema, generation, age_hours=age_hours, is_current=is_current, record_lineage=False
        )


async def _assert_missing_tracking_fallback(
    connection: asyncpg.Connection, data_schema: str, control_schema: str
) -> None:
    from process import provider_geo_search as geo_builder

    await connection.execute(
        f'DROP TABLE "{data_schema}".provider_geo_search_lineage, "{data_schema}".provider_geo_search_hold'
    )
    assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True) == {
        "state": "retired",
        "tables": ["provider_geo_search_g9"],
        "deferred": [],
    }
    with pytest.raises(geo_builder.ProviderGeoSearchError, match="ambiguous"):
        await geo_builder.rollback_provider_geo_search(connection, schema=data_schema)
    await geo_builder._ensure_state_table(connection, data_schema)


@pytest.mark.asyncio
async def test_geo_sweep_protects_pre_upgrade_rollback_target():
    """Untracked predecessor defers published retirement; holds and local lineage keep stacked rollbacks safe."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    data_schema, control_schema = "retention_geo_pre_" + uuid4().hex, "retention_geo_pre_ctrl_" + uuid4().hex
    try:
        from process import provider_geo_search as geo_builder

        await _seed_pre_upgrade_geo_fixture(connection, data_schema, control_schema)
        await _assert_missing_tracking_fallback(connection, data_schema, control_schema)
        await _seed_geo_search_generation(
            connection, data_schema, 13, age_hours=0, is_current=True, previous_generation=12, record_lineage=True
        )
        assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True) == {
            "state": "retired",
            "tables": [],
            "deferred": [],
        }
        await connection.execute(
            f'INSERT INTO "{data_schema}".provider_geo_search_lineage (generation, previous_generation) VALUES (12, 10)'
        )
        await connection.execute(
            f'INSERT INTO "{data_schema}".provider_geo_search_hold (hold_key, generation) VALUES ($1, $2)',
            "external_rollback",
            10,
        )
        assert await _run_geo_sweep_step(connection, data_schema, control_schema, should_execute=True) == {
            "state": "retired",
            "tables": ["provider_geo_search_g8", "provider_geo_search_g11"],
            "deferred": [],
        }
        assert await geo_builder.rollback_provider_geo_search(connection, schema=data_schema) == {
            "status": "rolled_back",
            "from": 13,
            "to": 12,
        }
        assert await geo_builder.rollback_provider_geo_search(connection, schema=data_schema) == {
            "status": "rolled_back",
            "from": 12,
            "to": 10,
        }
        with pytest.raises(geo_builder.ProviderGeoSearchError, match="ambiguous"):
            await geo_builder.rollback_provider_geo_search(connection, schema=data_schema)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{data_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{control_schema}" CASCADE')
        await connection.close()


async def _swept_address_tables(connection, data_schema, control, artifact_sha256, state="running"):
    """Sweep while one publication request in state names artifact_sha256; return the address step's report."""
    await connection.execute(f'DELETE FROM "{control}".registry_publication_request')
    await connection.execute(
        f'INSERT INTO "{control}".registry_publication_request (request_id, state, lease_expires_at, command_json) '
        "VALUES ($1, $2, now() + interval '5 minutes', jsonb_build_object('address_artifact_sha256', $3::text))",
        uuid4(),
        state,
        artifact_sha256,
    )
    report = await run_storage_retention_sweep(
        connection, data_schema=data_schema, control_schema=control, should_execute=True
    )
    if state == "running":
        assert report["steps"]["orphaned_capture_schemas"]["reason"] == "publication_request_active"
    return report["steps"]["retained_address_tables"]


@pytest.mark.asyncio
async def test_active_publication_keeps_only_the_address_edition_it_chose(address_db, monkeypatch):
    """An unfinished build must not stop cleanup of address editions that no build needs."""
    connection, data_schema, control = address_db.admin, address_db.schema, "retention_ctrl_" + uuid4().hex
    superseded = "entity_address_unified_retained_" + "d" * 24
    await _seed_control_tables(connection, control)
    chosen = (await _rotate(address_db, monkeypatch))["relation_name"]
    current = await network_address_artifact.current_address_descriptor(connection, data_schema)

    async def sweep_with(artifact_sha256, **options):
        await connection.execute(f'CREATE TABLE IF NOT EXISTS "{data_schema}"."{superseded}" (id integer)')
        return await _swept_address_tables(connection, data_schema, control, artifact_sha256, **options)

    # Nothing tells which edition this request needs, so every table stays.
    for unknown in ("0" * 64, None):
        assert (await sweep_with(unknown))["reason"] == "publication_request_active"
    assert (await sweep_with(address_db.descriptor["descriptor_sha256"]))["tables"] == [superseded]
    assert await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}"."{chosen}"')
    # The published build names its edition on its own record, which outlives the request.
    await connection.execute(
        f'INSERT INTO "{control}".network_membership_candidate (candidate_id, schema_name, state, validation_json) '
        "VALUES ($1, $2, 'published', jsonb_build_object('retained_table', $3::text))",
        uuid4(),
        "network_candidate_" + uuid4().hex,
        chosen,
    )
    assert (await sweep_with(current["descriptor_sha256"]))["tables"] == [superseded]
    await connection.execute(f'DELETE FROM "{control}".network_membership_candidate')
    assert (await sweep_with(current["descriptor_sha256"]))["tables"] == sorted([chosen, superseded])
    assert await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}"."{chosen}"') is None
    assert await connection.fetchval("SELECT to_regclass($1)", f'"{data_schema}".entity_address_unified')


async def _seed_directory_transfer_fixture(
    connection: asyncpg.Connection,
    data_schema: str,
    copied_schema: str,
    live_schema: str,
) -> None:
    """Create two stale-timestamp directory editions with only one referenced by current_edition."""
    await connection.execute("CREATE SCHEMA IF NOT EXISTS provider_directory_editions")
    await connection.execute(
        "CREATE TABLE IF NOT EXISTS provider_directory_editions.current_edition "
        "(catalog_schema text NOT NULL, endpoint_id text NOT NULL, dataset_id text NOT NULL, "
        "schema_name text NOT NULL, previous_dataset_id text, previous_schema_name text, "
        "PRIMARY KEY (catalog_schema, endpoint_id))"
    )
    for edition_schema in (copied_schema, live_schema):
        await connection.execute(f'CREATE SCHEMA "{edition_schema}"')
        await connection.execute(
            f'CREATE TABLE "{edition_schema}".provider_directory_endpoint_dataset '
            "(dataset_id text PRIMARY KEY, status text NOT NULL, published_at timestamptz)"
        )
        await connection.execute(
            f'INSERT INTO "{edition_schema}".provider_directory_endpoint_dataset '
            "VALUES ($1, 'published', now() - interval '5 days')",
            edition_schema,
        )
    await connection.execute(
        "INSERT INTO provider_directory_editions.current_edition "
        "(catalog_schema, endpoint_id, dataset_id, schema_name) VALUES ($1, $2, $3, $3)",
        data_schema,
        "ep-" + uuid4().hex[:8],
        live_schema,
    )


@pytest.mark.asyncio
async def test_active_snapshot_transfer_protects_copied_directory_edition_postgres(address_db):
    """Holding the shared active-transfer advisory lock prevents sweeping copied directory editions."""
    connection, data_schema, control = address_db.admin, address_db.schema, "retention_ctrl_" + uuid4().hex
    copied_schema = "directory_edition_" + uuid4().hex
    live_schema = "directory_edition_" + uuid4().hex
    await _seed_control_tables(connection, control)
    transfer_dsn = address_db.url.render_as_string(hide_password=False).replace(
        "postgresql+asyncpg://", "postgresql://"
    )
    transfer_conn = await asyncpg.connect(transfer_dsn)
    try:
        await _seed_directory_transfer_fixture(connection, data_schema, copied_schema, live_schema)
        await transfer_conn.execute(
            "SELECT pg_advisory_lock_shared(hashtextextended($1, 0))", sweep.ACTIVE_TRANSFER_LOCK_KEY
        )
        deferred_report = await run_storage_retention_sweep(
            connection, data_schema=data_schema, control_schema=control, should_execute=True
        )
        assert deferred_report["steps"]["superseded_directory_editions"] == {
            "state": "deferred",
            "reason": "snapshot_transfer_active",
            "schemas": [],
        }
        assert await connection.fetchval("SELECT to_regnamespace($1)", f'"{copied_schema}"') is not None

        await transfer_conn.execute(
            "SELECT pg_advisory_unlock_shared(hashtextextended($1, 0))", sweep.ACTIVE_TRANSFER_LOCK_KEY
        )
        retired_report = await run_storage_retention_sweep(
            connection, data_schema=data_schema, control_schema=control, should_execute=True
        )
        assert copied_schema in retired_report["steps"]["superseded_directory_editions"]["schemas"]
        assert await connection.fetchval("SELECT to_regnamespace($1)", f'"{copied_schema}"') is None
        assert await connection.fetchval("SELECT to_regnamespace($1)", f'"{live_schema}"') is not None
    finally:
        await transfer_conn.close()
        await connection.execute(
            "DELETE FROM provider_directory_editions.current_edition WHERE schema_name = $1", live_schema
        )
        await connection.execute(f'DROP SCHEMA IF EXISTS "{copied_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{live_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{control}" CASCADE')
