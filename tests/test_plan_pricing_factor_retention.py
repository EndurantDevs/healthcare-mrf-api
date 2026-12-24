# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL integration coverage for factorized pricing generation retention."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from api.plan_pricing_build_admission import require_live_factor_replay
from api.plan_pricing_projection_contract import FACTOR_CONTRACT
from api.plan_pricing_projection_factor_build import build_factor_generation
from api.plan_pricing_projection_factor_generation import COUNT_FIELDS, TABLES, identifier
from api.plan_pricing_projection_factor_storage import factor_schema
from process import plan_pricing_factor_retention as retention
from process.plan_pricing_control import pricing_generation_lock_key
from process.storage_retention_sweep import run_storage_retention_sweep


def _test_pg_url() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PLAN_PRICING_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _sqlalchemy_async_dsn(pg_url: str) -> str:
    if pg_url.startswith("postgresql://"):
        return pg_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    if pg_url.startswith("postgres://"):
        return pg_url.replace("postgres://", "postgresql+asyncpg://", 1)
    return pg_url


async def _create_pricing_control_schema(connection: asyncpg.Connection, data_schema: str) -> None:
    await connection.execute(f'CREATE SCHEMA "{data_schema}"')
    await connection.execute(
        f'CREATE TABLE "{data_schema}".plan_pricing_factor_generation ('
        "projection_id text PRIMARY KEY, "
        "contract_version text NOT NULL, "
        "state text NOT NULL, "
        "binding_manifest_digest text NOT NULL, "
        "binding_manifest jsonb NOT NULL, "
        "provider_signature text NOT NULL, "
        "content_digest text NOT NULL, "
        "counts jsonb NOT NULL, "
        "build_seconds double precision NOT NULL)"
    )
    await connection.execute(
        f'CREATE TABLE "{data_schema}".plan_release_serving_revision ('
        "serving_revision_id text PRIMARY KEY, "
        "is_current boolean NOT NULL DEFAULT false, "
        "serving_status text NOT NULL, "
        "release_status text NOT NULL DEFAULT 'published', "
        "binding_set_digest text NOT NULL, "
        "source_manifest jsonb NOT NULL DEFAULT '{}'::jsonb)"
    )
    await connection.execute(
        f'CREATE TABLE "{data_schema}".import_run ('
        "run_id text PRIMARY KEY, "
        "importer text NOT NULL, "
        "status text NOT NULL, "
        "phase_detail text, "
        "finished_at timestamp without time zone, "
        "heartbeat_at timestamp without time zone, "
        "params json NOT NULL DEFAULT '{}'::json, "
        "metrics json NOT NULL DEFAULT '{}'::json)"
    )


async def _seed_pricing_generation(
    connection: asyncpg.Connection,
    data_schema: str,
    binding_digest: str,
    provider_sig: str,
    *,
    create_schema: bool = True,
    extra_table: str | None = None,
    build_seconds: float = 1.0,
) -> tuple[str, str]:
    projection_id = identifier(binding_digest, provider_sig)
    schema_name = factor_schema(projection_id)
    counts_json = "{" + ",".join(f'"{field}": 1' for field in COUNT_FIELDS) + "}"
    await connection.execute(
        f"""INSERT INTO "{data_schema}".plan_pricing_factor_generation
        (projection_id, contract_version, state, binding_manifest_digest, binding_manifest,
         provider_signature, content_digest, counts, build_seconds)
        VALUES ($1, $2, 'ready', $3, '[]'::jsonb, $4, $5, $6::jsonb, $7)""",
        projection_id,
        FACTOR_CONTRACT,
        binding_digest,
        provider_sig,
        "f" * 64,
        counts_json,
        build_seconds,
    )
    if create_schema:
        await connection.execute(f'CREATE SCHEMA "{schema_name}"')
        for table_name in TABLES:
            await connection.execute(f'CREATE TABLE "{schema_name}"."{table_name}" (id integer PRIMARY KEY)')
        if extra_table:
            await connection.execute(f'CREATE TABLE "{schema_name}"."{extra_table}" (id integer PRIMARY KEY)')
    return projection_id, schema_name


def _full_receipt_metrics(
    projection_id: str, binding_digest: str, provider_sig: str, *, build_seconds: float = 1.0
) -> dict[str, object]:
    return {
        "contract": FACTOR_CONTRACT,
        "projection_id": projection_id,
        "binding_manifest_digest": binding_digest,
        "provider_signature": provider_sig,
        "content_digest": "f" * 64,
        "build_seconds": build_seconds,
        "state": "ready",
        **dict.fromkeys(COUNT_FIELDS, 1),
    }


async def _insert_pricing_run(
    connection: asyncpg.Connection,
    data_schema: str,
    *,
    importer: str = "plan-pricing-projection",
    status: str = "succeeded",
    finished_at: datetime | None,
    params_json: str,
    metrics_json: str = "{}",
) -> str:
    naive_finished = (
        finished_at.astimezone(timezone.utc).replace(tzinfo=None)
        if finished_at is not None and finished_at.tzinfo is not None
        else finished_at
    )
    resolved_id = "run_" + uuid4().hex
    await connection.execute(
        f"""INSERT INTO "{data_schema}".import_run
        (run_id, importer, status, finished_at, heartbeat_at, params, metrics)
        VALUES ($1, $2, $3, $4, $4, $5::json, $6::json)""",
        resolved_id,
        importer,
        status,
        naive_finished,
        params_json,
        metrics_json,
    )
    return resolved_id


async def _insert_v5_succeeded_run(
    connection: asyncpg.Connection,
    data_schema: str,
    binding_digest: str,
    projection_id: str,
    *,
    finished_at: datetime,
) -> str:
    return await _insert_pricing_run(
        connection,
        data_schema,
        finished_at=finished_at,
        params_json=f'{{"binding_manifest_digest": "{binding_digest}", "projection_contract": "{FACTOR_CONTRACT}"}}',
        metrics_json=f'{{"projection_id": "{projection_id}"}}',
    )


async def _drop_schemas(connection: asyncpg.Connection, schema_names: list[str]) -> None:
    for schema_name in schema_names:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


async def _assert_generation_exists(
    connection: asyncpg.Connection, data_schema: str, projection_id: str, schema_name: str, *, expected: bool
) -> None:
    assert (await connection.fetchval("SELECT to_regnamespace($1)", schema_name) is not None) is expected
    if projection_id:
        row_count = await connection.fetchval(
            f'SELECT count(*) FROM "{data_schema}".plan_pricing_factor_generation WHERE projection_id = $1',
            projection_id,
        )
        assert row_count == (1 if expected else 0)


async def _seed_classification_fixture(
    connection: asyncpg.Connection, data_schema: str
) -> tuple[dict[str, tuple[str, str]], list[str]]:
    """Seed live, retired, recent, digest-only unknown-age, extra-table, and orphan schemas."""
    now_utc = datetime.now(timezone.utc)
    old_finished = now_utc - timedelta(hours=72)
    recent_finished = now_utc - timedelta(hours=2)
    await _create_pricing_control_schema(connection, data_schema)
    digests_by_key = {key: uuid4().hex + uuid4().hex for key in ("active", "retired", "recent", "extra")}
    entries_by_key: dict[str, tuple[str, str]] = {
        "current": await _seed_pricing_generation(connection, data_schema, digests_by_key["active"], "1" * 64),
        "dead": await _seed_pricing_generation(connection, data_schema, digests_by_key["active"], "2" * 64),
        "busy": await _seed_pricing_generation(connection, data_schema, digests_by_key["active"], "3" * 64),
        "same_digest_unknown": await _seed_pricing_generation(
            connection, data_schema, digests_by_key["active"], "8" * 64
        ),
        "retired": await _seed_pricing_generation(connection, data_schema, digests_by_key["retired"], "4" * 64),
        "recent": await _seed_pricing_generation(connection, data_schema, digests_by_key["recent"], "5" * 64),
        "extra": await _seed_pricing_generation(
            connection, data_schema, digests_by_key["extra"], "7" * 64, extra_table="unexpected_extra"
        ),
    }
    orphan_schema = "pricing_v5_" + uuid4().hex + uuid4().hex[:16]
    await connection.execute(f'CREATE SCHEMA "{orphan_schema}"')
    entries_by_key["orphan"] = ("", orphan_schema)
    await connection.execute(
        f"""INSERT INTO "{data_schema}".plan_release_serving_revision
        (serving_revision_id, is_current, serving_status, binding_set_digest, source_manifest)
        VALUES ('rev_cur', true, 'published', $1,
                jsonb_build_object('pricing_projection', jsonb_build_object('contract', $5::text, 'projection_id', $2::text))),
               ('rev_ret', false, 'retired', $3,
                jsonb_build_object('pricing_projection', jsonb_build_object('contract', $5::text, 'projection_id', $4::text)))""",
        digests_by_key["active"],
        entries_by_key["current"][0],
        digests_by_key["retired"],
        entries_by_key["retired"][0],
        FACTOR_CONTRACT,
    )
    for role_key, digest_key, finished_at in (
        ("current", "active", old_finished),
        ("dead", "active", old_finished),
        ("busy", "active", old_finished),
        ("retired", "retired", old_finished),
        ("recent", "recent", recent_finished),
        ("extra", "extra", old_finished),
    ):
        await _insert_v5_succeeded_run(
            connection,
            data_schema,
            digests_by_key[digest_key],
            entries_by_key[role_key][0],
            finished_at=finished_at,
        )
    return entries_by_key, [data_schema, *(pair[1] for pair in entries_by_key.values())]


@pytest.mark.asyncio
async def test_pricing_factor_retention_protects_live_retired_recent_and_anomalies():
    """Verify live, retired-rollback, active/recent run, exact-id age_unknown, and anomaly protections."""
    pg_url = _test_pg_url()
    connection, locker = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_ret_data_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        entries_by_key, created_schemas = await _seed_classification_fixture(connection, data_schema)
        dry_report = await retention.retire_superseded_pricing_factor_generations(
            connection, data_schema=data_schema, stale_after=timedelta(hours=48), should_execute=False
        )
        assert dry_report["state"] == "listed"
        assert dry_report["schemas"] == sorted([entries_by_key["dead"][1], entries_by_key["busy"][1]])
        assert dry_report["retired_only"] == [entries_by_key["retired"][1]]
        assert entries_by_key["orphan"][1] in dry_report["anomalies"]["orphan_schemas"]
        assert entries_by_key["same_digest_unknown"][1] in dry_report["anomalies"]["age_unknown"]
        assert entries_by_key["extra"][1] in dry_report["anomalies"]["unexpected_inventory"]

        disabled_report = await retention.retire_superseded_pricing_factor_generations(
            connection, data_schema=data_schema, stale_after=timedelta(hours=48), should_execute=True
        )
        assert disabled_report["state"] == "listed"
        assert disabled_report["reason"] == "destructive_drop_disabled"
        assert disabled_report["schemas"] == sorted([entries_by_key["dead"][1], entries_by_key["busy"][1]])

        async with locker.transaction():
            await locker.execute(
                f'LOCK TABLE "{entries_by_key["busy"][1]}".plan_pricing_factor_code_pack IN ACCESS SHARE MODE'
            )
            exec_report = await retention.retire_superseded_pricing_factor_generations(
                connection,
                data_schema=data_schema,
                stale_after=timedelta(hours=48),
                should_execute=True,
                allow_destructive_drop=True,
            )
        assert exec_report["state"] == "retired"
        assert exec_report["schemas"] == [entries_by_key["dead"][1]]
        assert exec_report["deferred"] == [entries_by_key["busy"][1]]
        await _assert_generation_exists(connection, data_schema, *entries_by_key["dead"], expected=False)
        for key in ("current", "busy", "same_digest_unknown", "retired", "recent", "extra", "orphan"):
            await _assert_generation_exists(connection, data_schema, *entries_by_key[key], expected=True)

        retry_report = await retention.retire_superseded_pricing_factor_generations(
            connection,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
            allow_destructive_drop=True,
        )
        assert retry_report["schemas"] == [entries_by_key["busy"][1]]
        await _assert_generation_exists(connection, data_schema, *entries_by_key["busy"], expected=False)
    finally:
        await _drop_schemas(connection, created_schemas)
        await locker.close()
        await connection.close()


async def _assert_race_guards(
    connection: asyncpg.Connection,
    peer_conn: asyncpg.Connection,
    data_schema: str,
    candidate: retention._PricingCandidate,
) -> None:
    await peer_conn.execute(f"SET application_name = '{retention.PRICING_BUILDER_APP_PREFIX}deadbeef'")
    active_report = await retention.retire_superseded_pricing_factor_generations(
        connection,
        data_schema=data_schema,
        stale_after=timedelta(hours=48),
        should_execute=True,
        allow_destructive_drop=True,
    )
    assert active_report["state"] == "deferred" and active_report["reason"] == "factor_build_active"
    await peer_conn.execute("RESET application_name")

    async with peer_conn.transaction():
        assert await peer_conn.fetchval(
            "SELECT pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended($1, 0))",
            pricing_generation_lock_key(candidate.projection_id),
        )
        assert (
            await retention._retire_single_pricing_generation(connection, data_schema, candidate, timedelta(hours=48))
            == "deferred"
        )

    async with peer_conn.transaction():
        await peer_conn.execute(
            f"""INSERT INTO "{data_schema}".plan_release_serving_revision
            (serving_revision_id, is_current, serving_status, binding_set_digest, source_manifest)
            VALUES ('rev_uncommitted', true, 'published', $1,
                    jsonb_build_object('pricing_projection', jsonb_build_object('contract', $3::text, 'projection_id', $2::text)))""",
            candidate.binding_manifest_digest,
            candidate.projection_id,
            FACTOR_CONTRACT,
        )
        assert (
            await retention._retire_single_pricing_generation(connection, data_schema, candidate, timedelta(hours=48))
            == "deferred"
        )


@pytest.mark.asyncio
async def test_pricing_factor_retention_races_builder_writer_and_attachment():
    """Active builder, uncommitted revision writer, held generation lock, and attachment all prevent retirement."""
    pg_url = _test_pg_url()
    connection, peer_conn = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_race_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        await _create_pricing_control_schema(connection, data_schema)
        digest_race = uuid4().hex + uuid4().hex
        race_id, race_schema = await _seed_pricing_generation(connection, data_schema, digest_race, "a" * 64)
        created_schemas.append(race_schema)
        await _insert_v5_succeeded_run(
            connection, data_schema, digest_race, race_id, finished_at=datetime.now(timezone.utc) - timedelta(hours=72)
        )
        candidate = retention._PricingCandidate(race_id, digest_race, "a" * 64, race_schema)
        await _assert_race_guards(connection, peer_conn, data_schema, candidate)
        assert (
            await retention._retire_single_pricing_generation(connection, data_schema, candidate, timedelta(hours=48))
            == "skipped"
        )
        await _assert_generation_exists(connection, data_schema, race_id, race_schema, expected=True)
    finally:
        await _drop_schemas(connection, created_schemas)
        await peer_conn.close()
        await connection.close()


async def _schema_and_table_acls(
    connection: asyncpg.Connection, schema_name: str
) -> tuple[str | None, list[tuple[str, str | None]]]:
    schema_acl = await connection.fetchval(
        "SELECT nspacl::text FROM pg_catalog.pg_namespace WHERE nspname = $1", schema_name
    )
    table_acls = await connection.fetch(
        """SELECT c.relname, c.relacl::text AS relacl
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relkind = 'r'
        ORDER BY c.relname""",
        schema_name,
    )
    return schema_acl, [(entry["relname"], entry["relacl"]) for entry in table_acls]


async def _freeze_schema_for_owner_member(
    admin_conn: asyncpg.Connection, data_schema: str, denied_schema: str, owner_role: str, ro_role: str
) -> None:
    """Apply production-faithful frozen ACLs: revoke owner privileges, grant read-only back, inherit without SET."""
    await admin_conn.execute(f'ALTER TABLE "{data_schema}".plan_pricing_factor_generation OWNER TO "{owner_role}"')
    await admin_conn.execute(
        f'REVOKE ALL ON TABLE "{data_schema}".plan_pricing_factor_generation FROM PUBLIC, "{owner_role}"'
    )
    await admin_conn.execute(f'GRANT SELECT ON TABLE "{data_schema}".plan_pricing_factor_generation TO "{owner_role}"')
    await admin_conn.execute(f'ALTER SCHEMA "{denied_schema}" OWNER TO "{owner_role}"')
    for table_name in TABLES:
        await admin_conn.execute(f'ALTER TABLE "{denied_schema}"."{table_name}" OWNER TO "{owner_role}"')
    await admin_conn.execute(f'REVOKE ALL ON SCHEMA "{denied_schema}" FROM PUBLIC, "{owner_role}", "{ro_role}"')
    await admin_conn.execute(
        f'REVOKE ALL ON ALL TABLES IN SCHEMA "{denied_schema}" FROM PUBLIC, "{owner_role}", "{ro_role}"'
    )
    await admin_conn.execute(f'GRANT USAGE ON SCHEMA "{denied_schema}" TO "{owner_role}"')
    await admin_conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{denied_schema}" TO "{owner_role}"')
    await admin_conn.execute(f'GRANT "{owner_role}" TO "{ro_role}" WITH INHERIT TRUE, SET FALSE, ADMIN FALSE')


async def _assert_frozen_role_contention_and_drop(
    admin_conn: asyncpg.Connection,
    role_conn: asyncpg.Connection,
    data_schema: str,
    candidate: retention._PricingCandidate,
) -> None:
    acls_before = await _schema_and_table_acls(admin_conn, candidate.schema_name)
    async with admin_conn.transaction():
        await admin_conn.execute(f'SELECT 1 FROM "{data_schema}".plan_release_serving_revision FOR UPDATE')
        rowshare_report = await retention.retire_superseded_pricing_factor_generations(
            role_conn,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
            allow_destructive_drop=True,
        )
    assert rowshare_report["state"] == "deferred" and rowshare_report["deferred"] == [candidate.schema_name]
    assert await _schema_and_table_acls(admin_conn, candidate.schema_name) == acls_before

    # Reader contention during Phase 2 rolls back in-tx GRANT USAGE / GRANT MAINTAIN without persisting ACL drift.
    async with admin_conn.transaction():
        await admin_conn.execute(
            f'LOCK TABLE "{candidate.schema_name}".plan_pricing_factor_code_pack IN ACCESS SHARE MODE'
        )
        assert (
            await retention._retire_single_pricing_generation(role_conn, data_schema, candidate, timedelta(hours=48))
            == "deferred"
        )
    assert await _schema_and_table_acls(admin_conn, candidate.schema_name) == acls_before

    drop_report = await retention.retire_superseded_pricing_factor_generations(
        role_conn,
        data_schema=data_schema,
        stale_after=timedelta(hours=48),
        should_execute=True,
        allow_destructive_drop=True,
    )
    assert drop_report["state"] == "retired" and drop_report["schemas"] == [candidate.schema_name]


async def _seed_role_separation_fixture(
    admin_conn: asyncpg.Connection,
    data_schema: str,
    control_schema: str,
    owner_role: str,
    ro_role: str,
) -> tuple[str, str, str]:
    await _create_pricing_control_schema(admin_conn, data_schema)
    await admin_conn.execute(f'CREATE SCHEMA "{control_schema}"')
    digest_denied = uuid4().hex + uuid4().hex
    denied_id, denied_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_denied, "b" * 64)
    await _insert_v5_succeeded_run(
        admin_conn,
        data_schema,
        digest_denied,
        denied_id,
        finished_at=datetime.now(timezone.utc) - timedelta(hours=72),
    )
    await admin_conn.execute(f'CREATE ROLE "{owner_role}" NOLOGIN')
    await admin_conn.execute(f'CREATE ROLE "{ro_role}" NOLOGIN')
    await admin_conn.execute(
        f'GRANT USAGE ON SCHEMA "{control_schema}", "{data_schema}", "{denied_schema}" TO "{ro_role}"'
    )
    await admin_conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{data_schema}" TO "{ro_role}"')
    await admin_conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{denied_schema}" TO "{ro_role}"')
    return digest_denied, denied_id, denied_schema


@pytest.mark.asyncio
async def test_pricing_factor_retention_role_separation_and_frozen_drop(monkeypatch):
    """Verify frozen-ACL owner-member drop, RowShareLock/reader rollback of ACL grants, and grant_missing isolation."""
    pg_url = _test_pg_url()
    admin_conn, role_conn = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema, control_schema = "pricing_grant_" + uuid4().hex, "pricing_ctrl_" + uuid4().hex
    ro_role, owner_role = "pricing_ro_" + uuid4().hex[:14], "pricing_own_" + uuid4().hex[:14]
    created_schemas = [data_schema, control_schema]
    try:
        digest_denied, denied_id, denied_schema = await _seed_role_separation_fixture(
            admin_conn, data_schema, control_schema, owner_role, ro_role
        )
        created_schemas.append(denied_schema)
        await role_conn.execute(f'SET ROLE "{ro_role}"')

        monkeypatch.delenv(retention.ALLOW_PRICING_FACTOR_DROP_ENV, raising=False)
        gated_sweep = await run_storage_retention_sweep(
            role_conn,
            data_schema=data_schema,
            control_schema=control_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
        )
        assert gated_sweep["steps"]["pricing_factor_generations"]["reason"] == "destructive_drop_disabled"

        monkeypatch.setenv(retention.ALLOW_PRICING_FACTOR_DROP_ENV, "1")
        sweep_report = await run_storage_retention_sweep(
            role_conn,
            data_schema=data_schema,
            control_schema=control_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
        )
        assert sweep_report["state"] == "executed" and "orphaned_capture_schemas" in sweep_report["steps"]
        assert sweep_report["steps"]["pricing_factor_generations"]["reason"] == "grant_missing"

        await _freeze_schema_for_owner_member(admin_conn, data_schema, denied_schema, owner_role, ro_role)
        no_delete_report = await retention.retire_superseded_pricing_factor_generations(
            role_conn,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
            allow_destructive_drop=True,
        )
        assert no_delete_report["reason"] == "grant_missing"

        await admin_conn.execute(f'GRANT DELETE ON TABLE "{data_schema}".plan_pricing_factor_generation TO "{ro_role}"')
        candidate = retention._PricingCandidate(denied_id, digest_denied, "b" * 64, denied_schema)
        await _assert_frozen_role_contention_and_drop(admin_conn, role_conn, data_schema, candidate)
        await _assert_generation_exists(admin_conn, data_schema, denied_id, denied_schema, expected=False)
    finally:
        await role_conn.execute("RESET ROLE")
        await role_conn.close()
        await _drop_schemas(admin_conn, created_schemas)
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{ro_role}", "{owner_role}"')
        await admin_conn.close()


async def _configure_reuse_env(monkeypatch, data_schema: str) -> None:
    from api import plan_pricing_projection_build as projection_build
    from api import plan_pricing_projection_contract as projection_contract

    monkeypatch.setattr(projection_contract, "SCHEMA", data_schema)
    monkeypatch.setenv(
        "HLTHPRT_PLAN_PRICING_FACTOR_LIMITS",
        '{"source_occurrences": 100, "factor_edges": 100, "candidate_bytes": 1048576, "prewarm_edges": 100}',
    )

    async def fake_binding_sources(*_args, **_kwargs):
        return []

    monkeypatch.setattr(projection_build, "_binding_sources", fake_binding_sources)


@pytest.mark.asyncio
async def test_build_reuse_fences_missing_locked_and_reader_role(monkeypatch):
    """Reuse and idempotent replay enforce reader locks, reject retired schemas, and refresh heartbeat_at."""
    pg_url = _test_pg_url()
    admin_conn = await asyncpg.connect(pg_url)
    data_schema, reader_role = "pricing_reuse_" + uuid4().hex, "pricing_rdr_" + uuid4().hex[:14]
    created_schemas = [data_schema]
    engine = create_async_engine(_sqlalchemy_async_dsn(pg_url))
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        digest_reuse, provider_sig = uuid4().hex + uuid4().hex, "e" * 64
        reuse_id, reuse_schema = await _seed_pricing_generation(
            admin_conn, data_schema, digest_reuse, provider_sig, create_schema=False
        )
        created_schemas.append(reuse_schema)
        await _configure_reuse_env(monkeypatch, data_schema)

        async with AsyncSession(bind=engine) as session:
            with pytest.raises(Exception, match="does not exist"):
                await build_factor_generation(session, [], digest_reuse, provider_sig)
            await session.rollback()

        await admin_conn.execute(f'CREATE SCHEMA "{reuse_schema}"')
        for table_name in TABLES:
            await admin_conn.execute(f'CREATE TABLE "{reuse_schema}"."{table_name}" (id integer PRIMARY KEY)')
        await admin_conn.execute(f'CREATE ROLE "{reader_role}" NOLOGIN')
        await admin_conn.execute(f'GRANT USAGE ON SCHEMA "{data_schema}", "{reuse_schema}" TO "{reader_role}"')
        await admin_conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{data_schema}" TO "{reader_role}"')
        await admin_conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{reuse_schema}" TO "{reader_role}"')

        # Non-owner reader role succeeds on reuse lock; exclusive lock fails NOWAIT cleanly.
        async with AsyncSession(bind=engine) as session:
            await session.execute(text(f'SET LOCAL ROLE "{reader_role}"'))
            receipt = await build_factor_generation(session, [], digest_reuse, provider_sig)
            assert receipt["projection_id"] == reuse_id and receipt["state"] == "ready"
            await session.rollback()

        async with admin_conn.transaction():
            await admin_conn.execute(
                f'LOCK TABLE "{reuse_schema}".plan_pricing_factor_code_pack IN ACCESS EXCLUSIVE MODE'
            )
            async with AsyncSession(bind=engine) as session:
                with pytest.raises(ValueError, match="currently retiring"):
                    await build_factor_generation(session, [], digest_reuse, provider_sig)
                await session.rollback()
    finally:
        await engine.dispose()
        await _drop_schemas(admin_conn, created_schemas)
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{reader_role}"')
        await admin_conn.close()


def _bind_replay_engine(monkeypatch, engine, data_schema: str):
    from contextlib import asynccontextmanager

    from api import plan_pricing_build_admission as admission
    from api import plan_pricing_projection_contract as projection_contract

    @asynccontextmanager
    async def _tx():
        async with AsyncSession(bind=engine) as session:
            async with session.begin():
                yield session

    monkeypatch.setattr(projection_contract, "SCHEMA", data_schema)
    monkeypatch.setattr(admission, "db", type("_DB", (), {"transaction": staticmethod(_tx)})())


async def _assert_replay_lock_and_retire_guards(
    admin_conn: asyncpg.Connection,
    data_schema: str,
    replayed_by_field: dict[str, object],
    old_finished: datetime,
) -> None:
    from api import control_imports

    metrics = replayed_by_field["metrics"]
    assert isinstance(metrics, dict)
    rep_id = str(metrics["projection_id"])
    rep_schema = factor_schema(rep_id)
    run_id = str(replayed_by_field["run_id"])
    with pytest.raises(ValueError, match="pricing_factor_receipt_missing"):
        await require_live_factor_replay({**replayed_by_field, "metrics": {}})

    async with admin_conn.transaction():
        assert await admin_conn.fetchval(
            "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))",
            pricing_generation_lock_key(rep_id),
        )
        with pytest.raises(ServiceUnavailable):
            await require_live_factor_replay(replayed_by_field)

    # Row lock on import_run triggers 55P03 during heartbeat refresh and maps to retryable 503.
    async with admin_conn.transaction():
        await admin_conn.execute(f'SELECT 1 FROM "{data_schema}".import_run WHERE run_id = $1 FOR UPDATE', run_id)
        with pytest.raises(ServiceUnavailable):
            await require_live_factor_replay(replayed_by_field)

    await require_live_factor_replay(replayed_by_field)
    protected = await retention.retire_superseded_pricing_factor_generations(
        admin_conn, data_schema=data_schema, stale_after=timedelta(hours=48), should_execute=False
    )
    assert protected["schemas"] == []

    await admin_conn.execute(
        f'UPDATE "{data_schema}".import_run SET heartbeat_at = $1 WHERE run_id = $2',
        old_finished.replace(tzinfo=None),
        run_id,
    )
    retired = await retention.retire_superseded_pricing_factor_generations(
        admin_conn,
        data_schema=data_schema,
        stale_after=timedelta(hours=48),
        should_execute=True,
        allow_destructive_drop=True,
    )
    assert retired["schemas"] == [rep_schema]
    with pytest.raises(ValueError, match="pricing_factor_generation_retired"):
        await control_imports._import_replay_response(
            replayed_by_field, {"idempotency_key": replayed_by_field["idempotency_key"]}
        )


async def _assert_replay_reuse_vs_rebuild(
    admin_conn: asyncpg.Connection,
    data_schema: str,
    digest_rep: str,
    rep_id: str,
    provider_sig: str,
    replayed_by_field: dict[str, object],
) -> None:
    import json

    from api.plan_pricing_build_admission import require_live_factor_replay
    from api.plan_pricing_projection_completion import REBUILT_SUCCESS_PHASE, REUSED_SUCCESS_PHASE

    reused_run_id = await _insert_v5_succeeded_run(
        admin_conn, data_schema, digest_rep, rep_id, finished_at=datetime.now(timezone.utc)
    )
    await admin_conn.execute(
        f'UPDATE "{data_schema}".import_run SET phase_detail = $2, metrics = $3::jsonb WHERE run_id = $1',
        reused_run_id,
        REUSED_SUCCESS_PHASE,
        json.dumps(_full_receipt_metrics(rep_id, digest_rep, provider_sig, build_seconds=2.5)),
    )
    with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
        await require_live_factor_replay(replayed_by_field)
    await admin_conn.execute(
        f'UPDATE "{data_schema}".import_run SET phase_detail = $2 WHERE run_id = $1',
        reused_run_id,
        REBUILT_SUCCESS_PHASE,
    )
    with pytest.raises(ValueError, match="pricing_factor_generation_retired"):
        await require_live_factor_replay(replayed_by_field)


@pytest.mark.asyncio
async def test_idempotent_replay_refreshes_heartbeat_and_rejects_retired_generation(monkeypatch):
    """Live replay refreshes heartbeat_at; missing receipt, lock contention, retirement, and rebuild fail closed."""
    from db.models import ImportRun

    pg_url = _test_pg_url()
    admin_conn = await asyncpg.connect(pg_url)
    data_schema = "pricing_replay_" + uuid4().hex
    created_schemas = [data_schema]
    engine = create_async_engine(
        _sqlalchemy_async_dsn(pg_url),
        execution_options={"schema_translate_map": {ImportRun.__table__.schema: data_schema}},
    )
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        digest_rep, provider_sig = uuid4().hex + uuid4().hex, "c" * 64
        rep_id, rep_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_rep, provider_sig)
        created_schemas.append(rep_schema)
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        run_id = await _insert_v5_succeeded_run(admin_conn, data_schema, digest_rep, rep_id, finished_at=old_finished)
        _bind_replay_engine(monkeypatch, engine, data_schema)
        replayed_by_field: dict[str, object] = {
            "run_id": run_id,
            "importer": "plan-pricing-projection",
            "idempotency_key": "plan-pricing-projection:" + "a" * 64,
            "status": "succeeded",
            "params": {"projection_contract": FACTOR_CONTRACT, "binding_manifest_digest": digest_rep},
            "metrics": _full_receipt_metrics(rep_id, digest_rep, provider_sig, build_seconds=1.0),
        }
        await _assert_replay_lock_and_retire_guards(admin_conn, data_schema, replayed_by_field, old_finished)
        await _seed_pricing_generation(admin_conn, data_schema, digest_rep, provider_sig, build_seconds=2.5)
        with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
            await require_live_factor_replay(replayed_by_field)
        await admin_conn.execute(f'DROP TABLE "{rep_schema}".plan_pricing_prewarm_shape')
        with pytest.raises(ValueError, match="pricing_factor_storage_missing"):
            await require_live_factor_replay(replayed_by_field)
        await admin_conn.execute(f'CREATE TABLE "{rep_schema}".plan_pricing_prewarm_shape (id int PRIMARY KEY)')
        await _assert_replay_reuse_vs_rebuild(
            admin_conn, data_schema, digest_rep, rep_id, provider_sig, replayed_by_field
        )
    finally:
        await engine.dispose()
        await _drop_schemas(admin_conn, created_schemas)
        await admin_conn.close()


async def _seed_edge_protection_fixture(
    connection: asyncpg.Connection, data_schema: str
) -> tuple[dict[str, str], list[str]]:
    """Seed 6h floor, prewarm params.projection_id, em_distance building, awaiting-v5, dead_letter, and contention."""
    now_utc = datetime.now(timezone.utc)
    old_finished = now_utc - timedelta(hours=72)
    await _create_pricing_control_schema(connection, data_schema)
    await connection.execute(
        f'CREATE TABLE "{data_schema}".plan_pricing_em_distance_candidate '
        "(binding_set_digest text PRIMARY KEY, state text NOT NULL)"
    )
    keys = ("floor", "prewarm", "em_build", "awaiting", "dead_old", "dead_recent", "contended")
    digests_by_key = {key: uuid4().hex + uuid4().hex for key in keys}
    ids_by_key = {
        key: await _seed_pricing_generation(connection, data_schema, digests_by_key[key], str(idx) * 64)
        for idx, key in enumerate(keys, start=1)
    }
    for key in keys:
        finished = now_utc - timedelta(hours=3) if key == "floor" else old_finished
        await _insert_v5_succeeded_run(
            connection, data_schema, digests_by_key[key], ids_by_key[key][0], finished_at=finished
        )
    await _insert_pricing_run(
        connection,
        data_schema,
        importer="plan-pricing-prewarm",
        status="running",
        finished_at=None,
        params_json=f'{{"projection_id": "{ids_by_key["prewarm"][0]}"}}',
    )
    for key, finished in (("dead_old", old_finished), ("dead_recent", now_utc - timedelta(hours=2))):
        await _insert_pricing_run(
            connection,
            data_schema,
            status="dead_letter",
            finished_at=finished,
            params_json=f'{{"binding_manifest_digest": "{digests_by_key[key]}"}}',
        )
    await connection.execute(
        f"INSERT INTO \"{data_schema}\".plan_pricing_em_distance_candidate VALUES ($1, 'building')",
        digests_by_key["em_build"],
    )
    await connection.execute(
        f"""INSERT INTO "{data_schema}".plan_release_serving_revision
        (serving_revision_id, is_current, serving_status, binding_set_digest, source_manifest)
        VALUES ('rev_await', true, 'published', $1, '{{}}'::jsonb)""",
        digests_by_key["awaiting"],
    )
    schemas_by_role = {key: pair[1] for key, pair in ids_by_key.items()}
    return schemas_by_role, [data_schema, *schemas_by_role.values()]


@pytest.mark.asyncio
async def test_pricing_factor_retention_protects_floor_prewarm_and_dead_letter():
    """Verify 6h floor, prewarm params.projection_id, em_distance building, awaiting-v5, dead_letter, and contention."""
    pg_url = _test_pg_url()
    connection, contender = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_edges_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        schemas_by_role, created_schemas = await _seed_edge_protection_fixture(connection, data_schema)
        dry_report = await retention.retire_superseded_pricing_factor_generations(
            connection, data_schema=data_schema, stale_after=timedelta(hours=1), should_execute=False
        )
        assert dry_report["schemas"] == sorted([schemas_by_role["dead_old"], schemas_by_role["contended"]])

        # ACCESS EXCLUSIVE on registry during classification defers cleanly via 500ms lock_timeout without crashing.
        async with contender.transaction():
            await contender.execute(
                f'LOCK TABLE "{data_schema}".plan_pricing_factor_generation IN ACCESS EXCLUSIVE MODE'
            )
            blocked_report = await retention.retire_superseded_pricing_factor_generations(
                connection, data_schema=data_schema, stale_after=timedelta(hours=48), should_execute=False
            )
        assert blocked_report["state"] == "deferred" and blocked_report["reason"] == "lock_or_timeout_busy"

        # SHARE ROW EXCLUSIVE contention during execute defers cleanly.
        async with contender.transaction():
            await contender.execute(
                f'LOCK TABLE "{data_schema}".plan_pricing_factor_generation IN SHARE ROW EXCLUSIVE MODE'
            )
            contended_report = await retention.retire_superseded_pricing_factor_generations(
                connection,
                data_schema=data_schema,
                stale_after=timedelta(hours=48),
                should_execute=True,
                allow_destructive_drop=True,
            )
        assert contended_report["state"] == "deferred" and contended_report["schemas"] == []
        assert contended_report["deferred"] == sorted([schemas_by_role["dead_old"], schemas_by_role["contended"]])
    finally:
        await _drop_schemas(connection, created_schemas)
        await contender.close()
        await connection.close()


async def _insert_retention_pin_row(
    connection: asyncpg.Connection, table_name: str, pinned_schema: str, relation_name: str
) -> None:
    col_entries = await connection.fetch(
        """SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'hp_snapshot_retention' AND table_name = $1""",
        table_name,
    )
    cols = {entry["column_name"] for entry in col_entries}
    if "preparation_id" in cols:
        await connection.execute(
            f"INSERT INTO hp_snapshot_retention.{table_name} (preparation_id, schema_name, relation_name) "
            "VALUES ($1, $2, $3)",
            uuid4(),
            pinned_schema,
            relation_name,
        )
    elif "generation_id" in cols:
        await connection.execute(
            f"INSERT INTO hp_snapshot_retention.{table_name} (generation_id, schema_name, relation_name) "
            "VALUES ($1, $2, $3)",
            uuid4(),
            pinned_schema,
            relation_name,
        )
    else:
        await connection.execute(
            f"INSERT INTO hp_snapshot_retention.{table_name} (schema_name, relation_name) VALUES ($1, $2)",
            pinned_schema,
            relation_name,
        )


async def _setup_retention_pin_tables(
    connection: asyncpg.Connection, prep_pinned_schema: str, rel_pinned_schema: str
) -> tuple[bool, list[str]]:
    is_created_schema = await connection.fetchval("SELECT to_regnamespace('hp_snapshot_retention')") is None
    if is_created_schema:
        await connection.execute("CREATE SCHEMA hp_snapshot_retention")
    created_tables: list[str] = []
    for table_name, id_col in (("relation", "generation_id"), ("preparation_relation", "preparation_id")):
        qualified = f"hp_snapshot_retention.{table_name}"
        if await connection.fetchval("SELECT to_regclass($1)", qualified) is None:
            await connection.execute(
                f"CREATE TABLE {qualified} ("
                f"schema_name varchar(63) NOT NULL, relation_name varchar(63) NOT NULL, {id_col} uuid NOT NULL, "
                "PRIMARY KEY (schema_name, relation_name))"
            )
            created_tables.append(qualified)
    await _insert_retention_pin_row(connection, "preparation_relation", prep_pinned_schema, TABLES[0])
    await _insert_retention_pin_row(connection, "relation", rel_pinned_schema, TABLES[0])
    return is_created_schema, created_tables


async def _assert_pin_and_lock_deferrals(
    connection: asyncpg.Connection, locker: asyncpg.Connection, data_schema: str, sch_adv: str
) -> None:
    lock_key = retention.PRICING_SWEEP_LOCK_PREFIX + data_schema
    assert await locker.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock_key) is True
    try:
        busy = await retention.retire_superseded_pricing_factor_generations(
            connection, data_schema=data_schema, should_execute=True, allow_destructive_drop=True
        )
        assert busy["state"] == "deferred" and busy["reason"] == "sweep_lock_busy"
    finally:
        await locker.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", lock_key)

    async with locker.transaction():
        assert await locker.fetchval(
            "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))",
            f"snapshot-retention:relation:{sch_adv}.{TABLES[0]}",
        )
        pin_report = await retention.retire_superseded_pricing_factor_generations(
            connection,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
            allow_destructive_drop=True,
        )
    assert pin_report["state"] == "deferred" and pin_report["schemas"] == [] and pin_report["deferred"] == [sch_adv]


@pytest.mark.asyncio
async def test_pricing_factor_retention_real_snapshot_pins_and_advisory_lock():
    """Verify missing tables skip, busy sweep lock defers, and real hp_snapshot_retention SQL + relation locks protect."""
    pg_url = _test_pg_url()
    connection, locker = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    empty_schema, data_schema = "pricing_empty_" + uuid4().hex, "pricing_pin_" + uuid4().hex
    created_schemas = [empty_schema, data_schema]
    has_created_retention_schema, sch_prep, sch_rel = False, "", ""
    created_pin_tables: list[str] = []
    try:
        await connection.execute(f'CREATE SCHEMA "{empty_schema}"')
        missing = await retention.retire_superseded_pricing_factor_generations(
            connection, data_schema=empty_schema, should_execute=True, allow_destructive_drop=True
        )
        assert missing["reason"] == "pricing_tables_missing"

        await _create_pricing_control_schema(connection, data_schema)
        d_prep, d_rel, d_adv = uuid4().hex + uuid4().hex, uuid4().hex + uuid4().hex, uuid4().hex + uuid4().hex
        pid_prep, sch_prep = await _seed_pricing_generation(connection, data_schema, d_prep, "9" * 64)
        pid_rel, sch_rel = await _seed_pricing_generation(connection, data_schema, d_rel, "8" * 64)
        pid_adv, sch_adv = await _seed_pricing_generation(connection, data_schema, d_adv, "a" * 64)
        created_schemas.extend([sch_prep, sch_rel, sch_adv])
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        for digest_val, pid_val in ((d_prep, pid_prep), (d_rel, pid_rel), (d_adv, pid_adv)):
            await _insert_v5_succeeded_run(connection, data_schema, digest_val, pid_val, finished_at=old_finished)
        has_created_retention_schema, created_pin_tables = await _setup_retention_pin_tables(
            connection, sch_prep, sch_rel
        )

        await _assert_pin_and_lock_deferrals(connection, locker, data_schema, sch_adv)
        for pid_val, sch_val in ((pid_prep, sch_prep), (pid_rel, sch_rel), (pid_adv, sch_adv)):
            await _assert_generation_exists(connection, data_schema, pid_val, sch_val, expected=True)
    finally:
        if sch_prep:
            await connection.execute(
                "DELETE FROM hp_snapshot_retention.preparation_relation WHERE schema_name = $1", sch_prep
            )
        if sch_rel:
            await connection.execute("DELETE FROM hp_snapshot_retention.relation WHERE schema_name = $1", sch_rel)
        for created_table in created_pin_tables:
            await connection.execute(f"DROP TABLE IF EXISTS {created_table}")
        if has_created_retention_schema:
            await connection.execute("DROP SCHEMA IF EXISTS hp_snapshot_retention CASCADE")
        await _drop_schemas(connection, created_schemas)
        await locker.close()
        await connection.close()


class _FakeRetentionConnection:
    def __init__(self, rollback_events: list[str], *, fail_with: Exception | None = None) -> None:
        self._rollback_events = rollback_events
        self._fail_with = fail_with

    def transaction(self):
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _tx():
            try:
                yield
            except BaseException:
                self._rollback_events.append("rollback")
                raise

        return _tx()

    async def execute(self, _sql, *_args):
        if self._fail_with is not None:
            raise self._fail_with

    async def fetch(self, _sql, *_args):
        if self._fail_with is not None:
            raise self._fail_with
        return []

    async def fetchval(self, sql, *_args):
        if self._fail_with is not None and "pg_try_advisory_lock" in sql:
            raise self._fail_with
        return 0 if "pg_try_advisory_xact_lock" in sql else 1


def test_pricing_factor_retention_unit_parser_anomalies():
    """Pure unit coverage (no PG DSN): candidate parser anomalies and strict receipt type matching."""
    from api.plan_pricing_build_admission import _require_matching_registered_receipt

    digest, provider_sig = "a" * 64, "b" * 64
    valid_id = identifier(digest, provider_sig)
    valid_schema, orphan_schema = factor_schema(valid_id), "pricing_v5_" + "9" * 48
    parsed, counts_by_name, anomalies = retention._parse_registered_candidates(
        [
            {
                "projection_id": valid_id,
                "contract_version": FACTOR_CONTRACT,
                "state": "ready",
                "binding_manifest_digest": digest,
                "provider_signature": provider_sig,
            },
            {
                "projection_id": "not-a-hex-digest",
                "contract_version": FACTOR_CONTRACT,
                "state": "ready",
                "binding_manifest_digest": digest,
                "provider_signature": provider_sig,
            },
        ],
        {valid_schema, orphan_schema},
    )
    assert len(parsed) == 1 and parsed[0].schema_name == valid_schema
    assert counts_by_name == {valid_schema: 1}
    assert anomalies["orphan_schemas"] == [orphan_schema]
    assert anomalies["invalid_identities"] == ["not-a-hex-digest"]

    registered_by_field = {
        "contract_version": FACTOR_CONTRACT,
        "projection_id": valid_id,
        "binding_manifest_digest": digest,
        "provider_signature": provider_sig,
        "content_digest": "f" * 64,
        "state": "ready",
        "build_seconds": 1.0,
        "counts": dict.fromkeys(COUNT_FIELDS, 1),
    }
    valid_metrics = _full_receipt_metrics(valid_id, digest, provider_sig, build_seconds=1.0)
    assert _require_matching_registered_receipt(valid_metrics, registered_by_field) == "exact"
    assert (
        _require_matching_registered_receipt({**valid_metrics, "build_seconds": 2.5}, registered_by_field)
        == "duration_diff"
    )
    for bad_seconds in (None, True, "bad", -1.0, float("inf")):
        with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
            _require_matching_registered_receipt({**valid_metrics, "build_seconds": bad_seconds}, registered_by_field)
    metrics_without_seconds_by_field = {
        field_name: field_value for field_name, field_value in valid_metrics.items() if field_name != "build_seconds"
    }
    with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
        _require_matching_registered_receipt(metrics_without_seconds_by_field, registered_by_field)
    with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
        _require_matching_registered_receipt({**valid_metrics, COUNT_FIELDS[0]: True}, registered_by_field)
    with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
        _require_matching_registered_receipt(valid_metrics, {**registered_by_field, "counts": {}})


async def _ready_unit_cutoff(*_args):
    return None, datetime.now(timezone.utc)


async def _unit_drained_status(*_args) -> str:
    return "drained"


@pytest.mark.asyncio
async def test_pricing_factor_retention_unit_default_off_and_error_isolation(monkeypatch):
    """Pure unit coverage (no PG DSN): default-off drop gate, rollback on abort, and PostgresError deferral."""
    digest, provider_sig = "a" * 64, "b" * 64
    valid_id = identifier(digest, provider_sig)
    valid_schema = factor_schema(valid_id)
    candidate = retention._PricingCandidate(valid_id, digest, provider_sig, valid_schema)
    rollback_events: list[str] = []

    monkeypatch.setattr(retention, "_observe_unreferenced_cutoff", _ready_unit_cutoff)
    monkeypatch.setattr(retention, "_drain_serving_readers_until_cutoff", _unit_drained_status)
    assert (
        await retention._retire_single_pricing_generation(
            _FakeRetentionConnection(rollback_events), "mrf", candidate, timedelta(hours=48)
        )
        == "deferred"
    )
    assert rollback_events == ["rollback"]

    pg_fail = asyncpg.PostgresError("synthetic database error")
    assert (
        await retention._retire_single_pricing_generation(
            _FakeRetentionConnection(rollback_events, fail_with=pg_fail), "mrf", candidate, timedelta(hours=48)
        )
        == "deferred"
    )
    classification = retention._PricingClassification((candidate,), (), {})
    db_err_report = await retention._execute_pricing_retirements(
        _FakeRetentionConnection(rollback_events, fail_with=pg_fail), "mrf", classification, timedelta(hours=48)
    )
    assert db_err_report["state"] == "deferred" and db_err_report["reason"] == "database_error"
    assert db_err_report["deferred"] == [valid_schema]

    monkeypatch.delenv(retention.ALLOW_PRICING_FACTOR_DROP_ENV, raising=False)

    async def _fake_preflight(_conn, _schema, _stale):
        return None, classification

    monkeypatch.setattr(retention, "_preflight_and_classify", _fake_preflight)
    disabled_overrides: tuple[Any, ...] = (None, "false")
    for override in disabled_overrides:
        gated = await retention.retire_superseded_pricing_factor_generations(
            _FakeRetentionConnection(rollback_events),
            data_schema="mrf",
            should_execute=True,
            allow_destructive_drop=override,
        )
        assert (
            gated["state"] == "listed"
            and gated["reason"] == "destructive_drop_disabled"
            and gated["schemas"] == [valid_schema]
        )
    lock_err = await retention.retire_superseded_pricing_factor_generations(
        _FakeRetentionConnection(rollback_events, fail_with=pg_fail), data_schema="mrf", should_execute=False
    )
    assert lock_err["state"] == "deferred" and lock_err["reason"] == "database_error"
    with pytest.raises(ValueError, match="max_retirements"):
        await retention.retire_superseded_pricing_factor_generations(
            _FakeRetentionConnection(rollback_events), data_schema="mrf", max_retirements=0
        )


def _bind_side_effect_free_run_lookup(
    admin_conn: asyncpg.Connection, data_schema: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from api import control_imports

    async def _read_run(target_id: str) -> dict[str, Any] | None:
        entry = await admin_conn.fetchrow(f'SELECT * FROM "{data_schema}".import_run WHERE run_id = $1', target_id)
        if entry is None:
            return None
        return {
            "run_id": entry["run_id"],
            "engine": control_imports.ENGINE_NAME,
            "node_id": "node-test",
            "importer": entry["importer"],
            "triggered_by": "release",
            "status": entry["status"],
            "idempotency_key": entry["idempotency_key"],
            "retry_of_run_id": entry["retry_of_run_id"],
            "params": json.loads(entry["params"]) if isinstance(entry["params"], str) else dict(entry["params"]),
            "metrics": json.loads(entry["metrics"]) if isinstance(entry["metrics"], str) else dict(entry["metrics"]),
            "heartbeat_at": entry["heartbeat_at"],
        }

    async def _forbid_get_run(_target_id: str) -> None:
        raise AssertionError("validate_existing_pricing_replay must not call reconciling get_import_run")

    monkeypatch.setattr(control_imports, "_read_control_run", _read_run)
    monkeypatch.setattr(control_imports, "normalize_run", lambda row: row)
    monkeypatch.setattr(control_imports, "get_import_run", _forbid_get_run)


async def _seed_retry_replay_run(
    admin_conn: asyncpg.Connection,
    data_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[str, str, dict[str, Any], dict[str, Any]]:
    """Seed one succeeded V5 retry run and bind side-effect-free control run lookup."""
    await _create_pricing_control_schema(admin_conn, data_schema)
    await admin_conn.execute(
        f'ALTER TABLE "{data_schema}".import_run ADD COLUMN idempotency_key text, ADD COLUMN retry_of_run_id text'
    )
    digest_val, provider_sig = uuid4().hex + uuid4().hex, "d" * 64
    proj_id, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, provider_sig)
    old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
    run_id = await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=old_finished)
    parent_id, retry_key = "run_" + uuid4().hex, "plan-pricing-projection-retry:" + "b" * 64
    params_by_field = {"projection_contract": FACTOR_CONTRACT, "binding_manifest_digest": digest_val}
    metrics_by_field = _full_receipt_metrics(proj_id, digest_val, provider_sig, build_seconds=1.0)
    await admin_conn.execute(
        f'UPDATE "{data_schema}".import_run SET idempotency_key = $2, retry_of_run_id = $3, '
        "params = $4::jsonb, metrics = $5::jsonb WHERE run_id = $1",
        run_id,
        retry_key,
        parent_id,
        json.dumps(params_by_field),
        json.dumps(metrics_by_field),
    )
    monkeypatch.setenv("HLTHPRT_IMPORT_NODE_ID", "node-test")
    _bind_side_effect_free_run_lookup(admin_conn, data_schema, monkeypatch)
    valid_req_by_field = {
        "idempotency_key": retry_key,
        "params": params_by_field,
        "retry_of_run_id": parent_id,
        "triggered_by": "release",
    }
    return run_id, proj_schema, metrics_by_field, valid_req_by_field


async def _assert_replay_storage_and_route_errors(
    admin_conn: asyncpg.Connection,
    data_schema: str,
    proj_schema: str,
    run_id: str,
    valid_req_by_field: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from sanic.exceptions import BadRequest, NotFound

    from api import control as control_api
    from api.plan_pricing_build_admission import validate_existing_pricing_replay

    await admin_conn.execute(f'DROP SCHEMA "{proj_schema}" CASCADE')
    with pytest.raises(ValueError, match="pricing_factor_storage_missing"):
        await validate_existing_pricing_replay(run_id, valid_req_by_field)

    await admin_conn.execute(f'DELETE FROM "{data_schema}".plan_pricing_factor_generation')
    with pytest.raises(ValueError, match="pricing_factor_generation_retired"):
        await validate_existing_pricing_replay(run_id, valid_req_by_field)

    await admin_conn.execute(f'DROP TABLE "{data_schema}".plan_pricing_factor_generation')
    with pytest.raises(ValueError, match="pricing_factor_registry_missing"):
        await validate_existing_pricing_replay(run_id, valid_req_by_field)

    monkeypatch.setattr(control_api, "_require_control_auth", lambda _req: None)
    missing_req = SimpleNamespace(json=valid_req_by_field)
    with pytest.raises(NotFound):
        await control_api.control_validate_pricing_replay(missing_req, "run_" + "0" * 32)
    with pytest.raises(BadRequest, match="pricing_factor_registry_missing"):
        await control_api.control_validate_pricing_replay(missing_req, run_id)


@pytest.mark.asyncio
async def test_validate_existing_pricing_replay_endpoint_and_integrity_split(monkeypatch):
    """Existing-only replay endpoint refreshes heartbeats, never creates runs, and separates retirement vs integrity."""
    import json

    from api.plan_pricing_build_admission import validate_existing_pricing_replay
    from db.models import ImportRun
    from process.plan_pricing_control import CANCEL_FIELD

    pg_url = _test_pg_url()
    admin_conn = await asyncpg.connect(pg_url)
    data_schema = "pricing_vrep_" + uuid4().hex
    created_schemas = [data_schema]
    engine = create_async_engine(
        _sqlalchemy_async_dsn(pg_url),
        execution_options={"schema_translate_map": {ImportRun.__table__.schema: data_schema}},
    )
    try:
        run_id, proj_schema, metrics_by_field, valid_req_by_field = await _seed_retry_replay_run(
            admin_conn, data_schema, monkeypatch
        )
        created_schemas.append(proj_schema)
        _bind_replay_engine(monkeypatch, engine, data_schema)
        assert await validate_existing_pricing_replay("run_" + "0" * 32, valid_req_by_field) is None
        assert await admin_conn.fetchval(f'SELECT count(*) FROM "{data_schema}".import_run') == 1
        with pytest.raises(ValueError, match="belongs to a different request"):
            await validate_existing_pricing_replay(run_id, {**valid_req_by_field, "retry_of_run_id": None})
        validated = await validate_existing_pricing_replay(run_id, valid_req_by_field)
        assert validated is not None and validated["run_id"] == run_id and validated["heartbeat_at"] is not None
        await admin_conn.execute(
            f'UPDATE "{data_schema}".import_run SET metrics = $2::jsonb WHERE run_id = $1',
            run_id,
            json.dumps({**metrics_by_field, CANCEL_FIELD: run_id}),
        )
        with pytest.raises(ValueError, match="pricing_factor_run_canceled"):
            await validate_existing_pricing_replay(run_id, valid_req_by_field)
        await admin_conn.execute(
            f'UPDATE "{data_schema}".import_run SET metrics = $2::jsonb WHERE run_id = $1',
            run_id,
            json.dumps(metrics_by_field),
        )
        await _assert_replay_storage_and_route_errors(
            admin_conn, data_schema, proj_schema, run_id, valid_req_by_field, monkeypatch
        )
    finally:
        await engine.dispose()
        await _drop_schemas(admin_conn, created_schemas)
        await admin_conn.close()


async def _assert_builder_pre_commit_contention_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    from contextlib import asynccontextmanager

    from api import plan_pricing_projection_build as projection_build
    from api import plan_pricing_projection_completion as projection_completion
    from api import plan_pricing_projection_factor_build as factor_build
    from api import plan_pricing_projection_factor_publisher as factor_publisher

    attempt_numbers: list[int] = []

    @asynccontextmanager
    async def _fake_tx():
        attempt_numbers.append(len(attempt_numbers) + 1)
        yield object()

    async def _fake_lock(_session, **_kwargs):
        if len(attempt_numbers) == 1:
            raise factor_build.FactorRetentionContentionError("pricing factor generation is currently retiring")

    async def _fake_build(_session, **_kwargs):
        return {"projection_id": "a" * 64}

    async def _fake_prepare(_ctx, _res):
        return None

    monkeypatch.setattr(factor_publisher, "publication_transaction", _fake_tx)
    monkeypatch.setattr(projection_build, "lock_provider_generation", _fake_lock)
    monkeypatch.setattr(projection_build, "build_in_session", _fake_build)
    monkeypatch.setattr(projection_completion, "prepare_factor_commit", _fake_prepare)
    built = await projection_build.build_plan_pricing_projection(
        binding_manifest_digest="a" * 64,
        bindings=[],
        projection_contract=FACTOR_CONTRACT,
        _control_context={"control_run_id": "run_" + "a" * 32},
    )
    assert built == {"projection_id": "a" * 64} and attempt_numbers == [1, 2]


@pytest.mark.asyncio
@pytest.mark.parametrize("was_rebuilt", [True, False])
async def test_control_single_job_start_preserves_pricing_rebuild_vs_reuse_phase(monkeypatch, was_rebuilt):
    """Normal worker completion (run_shutdown=False) persists published vs reused phase_detail without leaking metrics."""
    from contextlib import asynccontextmanager

    from api import plan_pricing_projection_build as projection_build
    from api import plan_pricing_projection_completion as projection_completion
    from api import plan_pricing_projection_factor_publisher as factor_publisher
    from process import control_lifecycle as lifecycle

    recorded_marks: list[dict[str, Any]] = []
    fake_session = type("_Session", (), {"info": {}})()
    receipt_by_field = {"projection_id": "a" * 64, "state": "ready"}

    @asynccontextmanager
    async def _fake_tx():
        yield fake_session

    async def _fake_build(session, **_kwargs):
        session.info["pricing_factor_rebuilt"] = was_rebuilt
        return receipt_by_field

    async def _has_marked_run(run_id: str, **kwargs: Any):
        recorded_marks.append({"run_id": run_id, **kwargs})
        return True

    async def _noop(*_args, **_kwargs):
        return None

    monkeypatch.setattr(factor_publisher, "publication_transaction", _fake_tx)
    monkeypatch.setattr(projection_build, "lock_provider_generation", _noop)
    monkeypatch.setattr(projection_build, "build_in_session", _fake_build)
    monkeypatch.setattr(projection_completion, "prepare_factor_commit", _noop)
    monkeypatch.setattr(lifecycle, "mark_control_run", _has_marked_run)
    monkeypatch.setattr(lifecycle, "_flush_terminal_status_events", _noop)
    monkeypatch.setattr(lifecycle, "bind_status_event_loop", lambda: None)

    outcome = await lifecycle.control_single_job_start(
        {},
        {
            "run_id": "run_" + "b" * 32,
            "importer": "plan-pricing-projection",
            "target_module": "api.plan_pricing_projection_build",
            "target_function": "build_plan_pricing_projection",
            "call_style": "kwargs",
            "run_shutdown": False,
            "task": {
                "binding_manifest_digest": "a" * 64,
                "bindings": [],
                "projection_contract": FACTOR_CONTRACT,
            },
        },
    )
    assert outcome["status"] == "succeeded"
    terminal_marks = [entry for entry in recorded_marks if entry.get("status") == "succeeded"]
    expected_phase = (
        projection_completion.REBUILT_SUCCESS_PHASE if was_rebuilt else projection_completion.REUSED_SUCCESS_PHASE
    )
    assert len(terminal_marks) == 1
    assert terminal_marks[0]["phase_detail"] == expected_phase and terminal_marks[0]["metrics"] == receipt_by_field


@pytest.mark.asyncio
async def test_pricing_factor_retention_canary_limit_and_builder_fence(monkeypatch):
    """Verify max_retirements canary bound and builder ROW EXCLUSIVE pre-snapshot contention retry."""
    from api import plan_pricing_projection_contract as projection_contract

    pg_url = _test_pg_url()
    admin_conn, locker_conn = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_canary_" + uuid4().hex
    created_schemas = [data_schema]
    engine = create_async_engine(_sqlalchemy_async_dsn(pg_url))
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        for idx in range(2):
            digest_val = uuid4().hex + uuid4().hex
            proj_id, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, str(idx) * 64)
            created_schemas.append(proj_schema)
            await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=old_finished)

        canary = await retention.retire_superseded_pricing_factor_generations(
            admin_conn,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
            allow_destructive_drop=True,
            max_retirements=1,
        )
        assert canary["state"] == "retired" and len(canary["schemas"]) == 1 and len(canary["remaining"]) == 1

        monkeypatch.setattr(projection_contract, "SCHEMA", data_schema)

        async def _noop_provider_locks(_session):
            return None

        monkeypatch.setattr(projection_contract, "_lock_provider_relations", _noop_provider_locks)
        async with locker_conn.transaction():
            await locker_conn.execute(
                f'LOCK TABLE "{data_schema}".plan_pricing_factor_generation IN SHARE ROW EXCLUSIVE MODE NOWAIT'
            )
            async with AsyncSession(bind=engine) as session:
                from api.plan_pricing_projection_factor_build import FactorRetentionContentionError

                with pytest.raises(FactorRetentionContentionError, match="pricing factor registry is busy"):
                    await projection_contract.lock_provider_generation(session, factor_run_id="run_" + "a" * 32)
                await session.rollback()
        await _assert_builder_pre_commit_contention_retry(monkeypatch)
    finally:
        await engine.dispose()
        await _drop_schemas(admin_conn, created_schemas)
        await locker_conn.close()
        await admin_conn.close()


@pytest.mark.asyncio
async def test_pricing_factor_retention_defers_for_paused_serving_reader():
    """Retention defers when a REPEATABLE READ reader selected a revision before reference removal."""
    pg_url = _test_pg_url()
    admin_conn, reader_conn = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_rdr_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        digest_val, provider_sig = uuid4().hex + uuid4().hex, "e" * 64
        proj_id, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, provider_sig)
        created_schemas.append(proj_schema)
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=old_finished)
        await admin_conn.execute(
            f'INSERT INTO "{data_schema}".plan_release_serving_revision '
            "(serving_revision_id, is_current, serving_status, binding_set_digest, source_manifest) "
            "VALUES ($1, true, 'active', $2, $3::jsonb)",
            "rev_reader_race",
            digest_val,
            json.dumps({"pricing_projection": {"contract": FACTOR_CONTRACT, "projection_id": proj_id}}),
        )
        async with reader_conn.transaction(isolation="repeatable_read"):
            selected_id = await reader_conn.fetchval(
                f"SELECT source_manifest->'pricing_projection'->>'projection_id' "
                f'FROM "{data_schema}".plan_release_serving_revision WHERE serving_revision_id = $1',
                "rev_reader_race",
            )
            assert selected_id == proj_id
            # Remove the final persisted serving reference while reader has not yet opened factor tables.
            await admin_conn.execute(
                f'DELETE FROM "{data_schema}".plan_release_serving_revision WHERE serving_revision_id = $1',
                "rev_reader_race",
            )
            deferred = await retention.retire_superseded_pricing_factor_generations(
                admin_conn,
                data_schema=data_schema,
                stale_after=timedelta(hours=48),
                should_execute=True,
                allow_destructive_drop=True,
                drain_seconds=0.1,
            )
            assert deferred["state"] == "deferred" and deferred["deferred"] == [proj_schema]
            # Resumed reader opens the factor table cleanly without error or waiting on ACCESS EXCLUSIVE.
            assert (
                await reader_conn.fetchval(f'SELECT count(*) FROM "{proj_schema}".plan_pricing_factor_code_pack') == 0
            )

        retired = await retention.retire_superseded_pricing_factor_generations(
            admin_conn,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            should_execute=True,
            allow_destructive_drop=True,
            drain_seconds=0.1,
        )
        assert retired["state"] == "retired" and retired["schemas"] == [proj_schema]
    finally:
        await _drop_schemas(admin_conn, created_schemas)
        await reader_conn.close()
        await admin_conn.close()


def test_pricing_factor_roles_supports_dedicated_owner_override(monkeypatch):
    """Verify HLTHPRT_PRICING_FACTOR_OWNER_ROLE overrides the default snapshot owner safely."""
    from api import plan_pricing_projection_factor_generation as factor_gen

    monkeypatch.setattr(factor_gen, "model_family_roles", lambda: ("default_owner", ("default_owner", "reader_a")))
    monkeypatch.delenv(factor_gen.PRICING_FACTOR_OWNER_ROLE_ENV, raising=False)
    assert factor_gen.pricing_factor_roles() == ("default_owner", ("default_owner", "reader_a"))
    monkeypatch.setenv(factor_gen.PRICING_FACTOR_OWNER_ROLE_ENV, "dedicated_pricing_owner")
    assert factor_gen.pricing_factor_roles() == (
        "dedicated_pricing_owner",
        ("dedicated_pricing_owner", "default_owner", "reader_a"),
    )
    monkeypatch.setenv(factor_gen.PRICING_FACTOR_OWNER_ROLE_ENV, "bad-role;drop")
    with pytest.raises(ValueError, match="owner role declaration is invalid"):
        factor_gen.pricing_factor_roles()


@pytest.mark.asyncio
async def test_observe_unreferenced_cutoff_defers_on_contention_errors():
    """Real _observe_unreferenced_cutoff catches LockNotAvailableError and QueryCanceledError without TypeError."""
    digest, provider_sig = "a" * 64, "b" * 64
    valid_id = identifier(digest, provider_sig)
    candidate = retention._PricingCandidate(valid_id, digest, provider_sig, factor_schema(valid_id))
    for exc_cls in (asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError):
        rollbacks: list[str] = []
        outcome, cutoff = await retention._observe_unreferenced_cutoff(
            _FakeRetentionConnection(rollbacks, fail_with=exc_cls("busy")), "mrf", candidate, timedelta(hours=48)
        )
        assert (outcome, cutoff) == ("deferred", None)


@pytest.mark.asyncio
async def test_corrupt_factor_receipts_never_classify_as_retired(monkeypatch):
    """Corrupt receipts (invalid duration, float count, damaged state, older-run reuse) raise receipt_mismatch."""
    from db.models import ImportRun

    pg_url = _test_pg_url()
    admin_conn = await asyncpg.connect(pg_url)
    data_schema = "pricing_corrupt_" + uuid4().hex
    created_schemas = [data_schema]
    engine = create_async_engine(
        _sqlalchemy_async_dsn(pg_url),
        execution_options={"schema_translate_map": {ImportRun.__table__.schema: data_schema}},
    )
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        digest_val, provider_sig = uuid4().hex + uuid4().hex, "b" * 64
        proj_id = identifier(digest_val, provider_sig)
        _bind_replay_engine(monkeypatch, engine, data_schema)
        base_metrics = _full_receipt_metrics(proj_id, digest_val, provider_sig, build_seconds=1.0)
        base_run_by_field = {
            "run_id": "run_" + "a" * 32,
            "importer": "plan-pricing-projection",
            "status": "succeeded",
            "params": {"projection_contract": FACTOR_CONTRACT, "binding_manifest_digest": digest_val},
        }
        # 1. Invalid build_seconds with missing registry row must be receipt_mismatch, never retired.
        with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
            await require_live_factor_replay({**base_run_by_field, "metrics": {**base_metrics, "build_seconds": -5.0}})
        # 2. Damaged state and float count 1.0 fail before retirement classification even when registry row exists.
        _, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, provider_sig)
        created_schemas.append(proj_schema)
        for bad_patch in ({"state": "damaged"}, {COUNT_FIELDS[0]: 1.0}):
            with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
                await require_live_factor_replay({**base_run_by_field, "metrics": {**base_metrics, **bad_patch}})
        # 3. Older succeeded run matching registry duration must NOT convert a later run's mismatch to retired.
        older_time = datetime.now(timezone.utc) - timedelta(hours=10)
        later_time = datetime.now(timezone.utc) - timedelta(hours=2)
        older_id = await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=older_time)
        later_id = await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=later_time)
        await admin_conn.execute(
            f'UPDATE "{data_schema}".import_run SET metrics = $2::jsonb WHERE run_id = $1',
            older_id,
            json.dumps(base_metrics),
        )
        with pytest.raises(ValueError, match="pricing_factor_receipt_mismatch"):
            await require_live_factor_replay(
                {**base_run_by_field, "run_id": later_id, "metrics": {**base_metrics, "build_seconds": 9.5}}
            )
    finally:
        await engine.dispose()
        await _drop_schemas(admin_conn, created_schemas)
        await admin_conn.close()


@pytest.mark.asyncio
async def test_pricing_factor_retention_pre_lock_mvcc_reader_and_shared_drain_budget():
    """Pre-lock REPEATABLE READ snapshots defer retention, and shared drain timeout stops waiting across candidates."""
    import asyncio
    import time

    pg_url = _test_pg_url()
    admin_conn, reader_conn = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_mvcc_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        seeded_schemas: list[str] = []
        for idx in range(3):
            digest_val = uuid4().hex + uuid4().hex
            proj_id, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, str(idx) * 64)
            created_schemas.append(proj_schema)
            seeded_schemas.append(proj_schema)
            await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=old_finished)

        # Open a REPEATABLE READ transaction that establishes its snapshot WITHOUT locking serving revisions yet.
        async with reader_conn.transaction(isolation="repeatable_read"):
            await reader_conn.fetchval("SELECT txid_current_snapshot()")
            started = time.monotonic()
            deferred = await retention.retire_superseded_pricing_factor_generations(
                admin_conn,
                data_schema=data_schema,
                stale_after=timedelta(hours=48),
                should_execute=True,
                allow_destructive_drop=True,
                drain_seconds=0.15,
            )
            elapsed = time.monotonic() - started
            assert deferred["state"] == "deferred" and sorted(deferred["deferred"]) == sorted(seeded_schemas)
            # Shared budget: 3 candidates must not multiply drain_seconds by 3.
            assert elapsed < 0.40
    finally:
        await _drop_schemas(admin_conn, created_schemas)
        await reader_conn.close()
        await admin_conn.close()


@pytest.mark.asyncio
async def test_pricing_factor_retention_yields_when_builder_starts_during_drain():
    """Active builder starting during drain causes retention to abort and release its fence promptly."""
    import asyncio
    import time

    pg_url = _test_pg_url()
    admin_conn, reader_conn, builder_conn = (
        await asyncpg.connect(pg_url),
        await asyncpg.connect(pg_url),
        await asyncpg.connect(pg_url),
    )
    data_schema = "pricing_yield_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        digest_val = uuid4().hex + uuid4().hex
        proj_id, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, "1" * 64)
        created_schemas.append(proj_schema)
        await _insert_v5_succeeded_run(admin_conn, data_schema, digest_val, proj_id, finished_at=old_finished)
        async with reader_conn.transaction(isolation="repeatable_read"):
            await reader_conn.fetchval("SELECT txid_current_snapshot()")
            started = time.monotonic()
            retire_task = asyncio.create_task(
                retention.retire_superseded_pricing_factor_generations(
                    admin_conn,
                    data_schema=data_schema,
                    stale_after=timedelta(hours=48),
                    should_execute=True,
                    allow_destructive_drop=True,
                    drain_seconds=5.0,
                )
            )
            await asyncio.sleep(0.10)
            await builder_conn.execute(f"SET application_name = '{retention.PRICING_BUILDER_APP_PREFIX}run_active'")
            yielded = await retire_task
            assert yielded["state"] == "deferred" and (time.monotonic() - started) < 1.0
            assert (
                await builder_conn.fetchval(
                    "SELECT pg_catalog.pg_try_advisory_lock_shared(pg_catalog.hashtextextended($1, 0))",
                    pricing_generation_lock_key(proj_id),
                )
                is True
            )
    finally:
        await builder_conn.close()
        await _drop_schemas(admin_conn, created_schemas)
        await reader_conn.close()
        await admin_conn.close()


def _sample_serving_selection(proj_id: str, digest_val: str):
    """Build a minimal PlanReleaseServingSelection pointing at a V5 factor generation."""
    from api.plan_release_serving import PlanReleaseServingSelection

    return PlanReleaseServingSelection(
        plan_release_id="rel_pin_test",
        healthporta_plan_id="plan_pin_test",
        plan_version_id="ver_pin_test",
        release_month="2026-12",
        release_status="published",
        serving_revision_id="rev_pin_test",
        binding_set_digest=digest_val,
        bindings=(),
        pricing_projection_id=proj_id,
        pricing_projection_contract=FACTOR_CONTRACT,
    )


@pytest.mark.asyncio
async def test_pin_factor_serving_selection_repeatable_read_and_degradation():
    """_pin_factor_serving_selection holds ACCESS SHARE under REPEATABLE READ READ ONLY and degrades on 55P03/3F000."""
    from sqlalchemy import text as sa_text

    from api.plan_release_serving import _pin_factor_serving_selection

    pg_url = _test_pg_url()
    admin_conn, locker_conn = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_pin_" + uuid4().hex
    created_schemas = [data_schema]
    engine = create_async_engine(_sqlalchemy_async_dsn(pg_url))
    try:
        await _create_pricing_control_schema(admin_conn, data_schema)
        digest_val, provider_sig = uuid4().hex + uuid4().hex, "d" * 64
        proj_id, proj_schema = await _seed_pricing_generation(admin_conn, data_schema, digest_val, provider_sig)
        created_schemas.append(proj_schema)
        base_selection = _sample_serving_selection(proj_id, digest_val)
        async with AsyncSession(bind=engine) as session:
            await session.execute(sa_text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            assert (await _pin_factor_serving_selection(session, base_selection)).pricing_projection_id == proj_id
            async with locker_conn.transaction():
                with pytest.raises(asyncpg.LockNotAvailableError):
                    await locker_conn.execute(
                        f'LOCK TABLE "{proj_schema}".plan_pricing_factor_code_pack IN ACCESS EXCLUSIVE MODE NOWAIT'
                    )
            await session.rollback()
        async with locker_conn.transaction():
            await locker_conn.execute(
                f'LOCK TABLE "{proj_schema}".plan_pricing_factor_code_pack IN ACCESS EXCLUSIVE MODE NOWAIT'
            )
            async with AsyncSession(bind=engine) as session:
                await session.execute(sa_text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                degraded = await _pin_factor_serving_selection(session, base_selection)
                assert degraded.pricing_projection_id is None and degraded.pricing_projection_contract is None
                await session.rollback()
        async with AsyncSession(bind=engine) as session:
            await session.execute(sa_text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            assert (
                await _pin_factor_serving_selection(session, _sample_serving_selection("9" * 64, digest_val))
            ).pricing_projection_id is None
            assert await session.scalar(sa_text("SELECT 1")) == 1
            await session.rollback()
    finally:
        await engine.dispose()
        await _drop_schemas(admin_conn, created_schemas)
        await locker_conn.close()
        await admin_conn.close()


@pytest.mark.asyncio
async def test_dedicated_pricing_factor_owner_freeze_and_retention_drop():
    """Non-superuser publisher freezes pricing_v5_* to dedicated owner and retention member drops it."""
    from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

    pg_url = _test_pg_url()
    admin_conn, pub_conn, ret_conn = (
        await asyncpg.connect(pg_url),
        await asyncpg.connect(pg_url),
        await asyncpg.connect(pg_url),
    )
    suffix = uuid4().hex[:10]
    owner_role, pub_role, ret_role = f"pf_own_{suffix}", f"pf_pub_{suffix}", f"pf_ret_{suffix}"
    db_name = await admin_conn.fetchval("SELECT current_database()")
    schema_name = "pricing_v5_" + "a" * 38 + suffix
    try:
        await admin_conn.execute(f'CREATE ROLE "{owner_role}" NOLOGIN')
        await admin_conn.execute(f'CREATE ROLE "{pub_role}" LOGIN')
        await admin_conn.execute(f'CREATE ROLE "{ret_role}" LOGIN')
        await admin_conn.execute(f'GRANT CREATE ON DATABASE "{db_name}" TO "{pub_role}", "{owner_role}"')
        await admin_conn.execute(f'GRANT "{owner_role}" TO "{pub_role}" WITH INHERIT TRUE, SET TRUE, ADMIN FALSE')
        await admin_conn.execute(f'GRANT "{owner_role}" TO "{ret_role}" WITH INHERIT TRUE, SET FALSE, ADMIN FALSE')
        await pub_conn.execute(f'SET ROLE "{pub_role}"')
        async with pub_conn.transaction():
            await pub_conn.execute(f'CREATE SCHEMA "{schema_name}"')
            await pub_conn.execute(f'CREATE TABLE "{schema_name}".plan_pricing_factor_code_pack (id int)')
            await freeze_fhir_source_snapshot(
                pub_conn,
                schema_name,
                namespace_owner=owner_role,
                reader_roles=(owner_role,),
                application_roles=(),
                freeze_schema=True,
            )
            assert (
                await pub_conn.fetchval(
                    "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = $1", schema_name
                )
                == owner_role
            )
        await ret_conn.execute(f'SET ROLE "{ret_role}"')
        async with ret_conn.transaction():
            await ret_conn.execute(f'GRANT USAGE ON SCHEMA "{schema_name}" TO CURRENT_USER')
            await ret_conn.execute(
                f'GRANT MAINTAIN ON TABLE "{schema_name}".plan_pricing_factor_code_pack TO CURRENT_USER'
            )
            await ret_conn.execute(f'DROP TABLE "{schema_name}".plan_pricing_factor_code_pack RESTRICT')
            await ret_conn.execute(f'DROP SCHEMA "{schema_name}" RESTRICT')
        assert await admin_conn.fetchval("SELECT to_regnamespace($1) IS NULL", schema_name) is True
    finally:
        await ret_conn.close()
        await pub_conn.close()
        await admin_conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await admin_conn.execute(f'REVOKE ALL ON DATABASE "{db_name}" FROM "{owner_role}", "{pub_role}", "{ret_role}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{ret_role}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{pub_role}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{owner_role}"')
        await admin_conn.close()


@pytest.mark.asyncio
async def test_drain_loop_bounds_import_run_lock_contention(monkeypatch):
    """Drain-loop builder checks apply bounded lock_timeout so import_run locks defer promptly."""
    pg_url = _test_pg_url()
    connection, locker = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url)
    data_schema = "pricing_drain_lock_" + uuid4().hex
    created_schemas = [data_schema]
    try:
        await _create_pricing_control_schema(connection, data_schema)
        old_finished = datetime.now(timezone.utc) - timedelta(hours=72)
        digest_val = uuid4().hex + uuid4().hex
        proj_id, proj_schema = await _seed_pricing_generation(connection, data_schema, digest_val, "e" * 64)
        created_schemas.append(proj_schema)
        await _insert_v5_succeeded_run(connection, data_schema, digest_val, proj_id, finished_at=old_finished)

        original_observe = retention._observe_unreferenced_cutoff
        started_txns: list[Any] = []

        async def _observe_then_lock_import_run(conn, schema_name, candidate, effective_stale):
            outcome, cutoff = await original_observe(conn, schema_name, candidate, effective_stale)
            lock_txn = locker.transaction()
            await lock_txn.start()
            started_txns.append(lock_txn)
            await locker.execute(f'LOCK TABLE "{data_schema}".import_run IN ACCESS EXCLUSIVE MODE')
            return outcome, cutoff

        monkeypatch.setattr(retention, "_observe_unreferenced_cutoff", _observe_then_lock_import_run)
        started = time.monotonic()
        report = await retention.retire_superseded_pricing_factor_generations(
            connection,
            data_schema=data_schema,
            stale_after=timedelta(hours=48),
            drain_seconds=30.0,
            should_execute=True,
            allow_destructive_drop=True,
        )
        elapsed = time.monotonic() - started
        for lock_txn in started_txns:
            await lock_txn.rollback()
        assert report["state"] == "deferred"
        assert report["schemas"] == []
        assert report["deferred"] == [proj_schema]
        assert elapsed < 5.0
    finally:
        await _drop_schemas(connection, created_schemas)
        await locker.close()
        await connection.close()
