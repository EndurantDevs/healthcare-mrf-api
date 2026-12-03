# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration coverage for non-blocking storage retention sweeps."""

from __future__ import annotations

import os
from datetime import timedelta
from uuid import uuid4

import asyncpg
import pytest

from process.storage_retention_sweep import _has_retired_superseded_catalog, run_storage_retention_sweep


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
        "(candidate_id uuid PRIMARY KEY, schema_name text NOT NULL, state text NOT NULL, "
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
        "(request_id uuid PRIMARY KEY, state text NOT NULL, lease_expires_at timestamptz)"
    )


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
    for role in ("candidate", "kept_catalog", "superseded_catalog", "kept_typed", "orphan_typed", "locked_orphan"):
        await connection.execute(f'CREATE SCHEMA "{names_by_role[role]}"')
    await connection.execute(f'CREATE TABLE "{names_by_role["candidate"]}".network_source_inventory (recipe_json text)')
    await connection.execute(
        f'INSERT INTO "{names_by_role["candidate"]}".network_source_inventory VALUES ($1)', names_by_role["kept_typed"]
    )
    for role in ("kept_catalog", "superseded_catalog"):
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
    assert await connection.fetchval("SELECT to_regnamespace($1)", names_by_role["locked_orphan"])


@pytest.mark.asyncio
async def test_storage_retention_sweep_postgres_end_to_end():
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
        assert dry_report["state"] == "dry_run"
        assert dry_report["steps"]["superseded_published_catalogs"]["schemas"] == [names_by_role["superseded_catalog"]]
        assert dry_report["steps"]["retained_address_tables"]["tables"] == [names_by_role["dead_addr"]]
        assert dry_report["steps"]["openaddresses_old_table"]["tables"] == ["openaddresses_geocode_old"]
        assert names_by_role["orphan_typed"] in dry_report["steps"]["orphaned_capture_schemas"]["schemas"]
        assert names_by_role["kept_typed"] not in dry_report["steps"]["orphaned_capture_schemas"]["schemas"]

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
        assert exec_report["steps"]["retained_address_tables"]["tables"] == [names_by_role["dead_addr"]]
        assert exec_report["steps"]["openaddresses_old_table"]["tables"] == ["openaddresses_geocode_old"]
        assert names_by_role["orphan_typed"] in exec_report["steps"]["orphaned_capture_schemas"]["schemas"]
        assert names_by_role["locked_orphan"] in exec_report["steps"]["orphaned_capture_schemas"]["deferred"]
        await _assert_post_sweep_state(connection, names_by_role)
    finally:
        for role in (
            "control",
            "data",
            "candidate",
            "kept_catalog",
            "superseded_catalog",
            "kept_typed",
            "orphan_typed",
            "locked_orphan",
        ):
            if role in names_by_role:
                await connection.execute(f'DROP SCHEMA IF EXISTS "{names_by_role[role]}" CASCADE')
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
