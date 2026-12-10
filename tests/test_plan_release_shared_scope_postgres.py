# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native PostgreSQL proof for a logical plan in a shared snapshot."""

import json
import os
import re

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import create_async_engine

from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PROJECTION_CONTRACT
from api.plan_release_pricing_projection import (
    PricingProjectionStorage,
    has_pricing_projection_relation,
    plan_release_serving_sql,
)


@pytest.fixture
async def shared_release_connection():
    database_name = os.getenv("HLTHPRT_DB_DATABASE", "")
    if not re.search(r"(?:^|[_-])test(?:[_-]|$)", database_name, re.I):
        pytest.skip("PostgreSQL proof requires an explicit test database")

    dsn = URL.create(
        "postgresql+asyncpg",
        username=os.getenv("HLTHPRT_DB_USER", "postgres"),
        password=os.getenv("HLTHPRT_DB_PASSWORD") or None,
        host=os.getenv("HLTHPRT_DB_HOST", "127.0.0.1"),
        port=int(os.getenv("HLTHPRT_DB_PORT", "5432")),
        database=database_name,
    )
    engine = create_async_engine(dsn)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                for statement in (
                    "CREATE TEMP TABLE plan_release_serving_revision (serving_revision_id text, published_at timestamptz, plan_release_id text, healthporta_plan_id text, plan_version_id text, release_month text, release_status text, expected_binding_count integer, binding_set_digest text, serving_status text, is_current boolean)",
                    "CREATE TEMP TABLE plan_release_snapshot_binding (serving_revision_id text, binding_ordinal integer, snapshot_id text, source_key text, plan_id text, plan_market_type text, role text, required boolean)",
                    "CREATE TEMP TABLE ptg2_snapshot (snapshot_id text, status text)",
                    "CREATE TEMP TABLE ptg2_snapshot_pin (owner_type text, owner_id text, snapshot_id text)",
                    "CREATE TEMP TABLE plan_release_snapshot_pin (serving_revision_id text, snapshot_id text)",
                    "CREATE TEMP TABLE ptg2_v3_snapshot_plan_scope (snapshot_id text, plan_id text, plan_market_type text)",
                    "INSERT INTO plan_release_serving_revision VALUES ('revision', now(), 'release', 'plan', NULL, '2026-09', 'published', 1, 'digest', 'published', true)",
                    "INSERT INTO plan_release_snapshot_binding VALUES ('revision', 0, 'snapshot', 'synthetic-source', 'logical-plan', 'group', 'in_network', true)",
                    "INSERT INTO ptg2_snapshot VALUES ('snapshot', 'published')",
                    "INSERT INTO ptg2_snapshot_pin VALUES ('plan_release_serving_revision', 'revision', 'snapshot')",
                ):
                    await connection.execute(text(statement))
                yield connection
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


_RELEASE_PARAMETERS = {"plan_release_id": "release", "pin_owner_type": "plan_release_serving_revision"}


@pytest.mark.asyncio
async def test_release_query_requires_exact_logical_snapshot_scope(shared_release_connection):
    connection = shared_release_connection
    query = text(plan_release_serving_sql("pg_temp", include_pricing_projection=False))

    async def scope_present():
        row = (await connection.execute(query, _RELEASE_PARAMETERS)).mappings().one()
        assert row["is_pinned"] is True
        return row["logical_scope_present"]

    assert await scope_present() is False
    await connection.execute(
        text("INSERT INTO ptg2_v3_snapshot_plan_scope VALUES ('snapshot', 'logical-plan', 'individual')")
    )
    assert await scope_present() is False
    await connection.execute(
        text("INSERT INTO ptg2_v3_snapshot_plan_scope VALUES ('snapshot', 'logical-plan', 'group')")
    )
    assert await scope_present() is True


@pytest.mark.asyncio
async def test_release_selects_only_its_matching_published_pricing_generation(shared_release_connection):
    connection = shared_release_connection

    async def resolve(expected_storage):
        storage = await has_pricing_projection_relation(connection, "pg_temp")
        assert storage is expected_storage
        query = text(plan_release_serving_sql("pg_temp", include_pricing_projection=storage))
        row = (await connection.execute(query, _RELEASE_PARAMETERS)).mappings().one()
        return row["pricing_projection_id"], row["pricing_projection_contract"]

    assert await resolve(PricingProjectionStorage.ABSENT) == (None, None)
    await connection.exec_driver_sql("ALTER TABLE pg_temp.plan_release_serving_revision ADD source_manifest jsonb")
    await connection.exec_driver_sql(
        "CREATE TEMP TABLE plan_pricing_projection_candidate (projection_id text, contract_version text, state text, "
        "binding_manifest_digest text, provider_signature text, content_digest text)"
    )

    async def publish_revision(contract, content="rates"):
        projection_by_field = dict(
            projection_id="candidate",
            contract=contract,
            binding_manifest_digest="digest",
            provider_signature="providers",
            content_digest=content,
        )
        await connection.exec_driver_sql(
            "UPDATE pg_temp.plan_release_serving_revision SET source_manifest=$1::jsonb",
            (json.dumps({"pricing_projection": projection_by_field}),),
        )

    await connection.exec_driver_sql(
        "INSERT INTO pg_temp.plan_pricing_projection_candidate VALUES ('candidate',$1,'ready','digest','providers','rates')",
        (PROJECTION_CONTRACT,),
    )
    await publish_revision(PROJECTION_CONTRACT)
    assert await resolve(PricingProjectionStorage.LEGACY) == ("candidate", PROJECTION_CONTRACT)
    await connection.exec_driver_sql(
        "CREATE TEMP TABLE plan_pricing_factor_generation (LIKE pg_temp.plan_pricing_projection_candidate)"
    )
    await connection.exec_driver_sql(
        "INSERT INTO pg_temp.plan_pricing_factor_generation VALUES ('candidate',$1,'ready','digest','providers','rates')",
        (FACTOR_CONTRACT,),
    )
    assert await resolve(PricingProjectionStorage.WITH_FACTORS) == ("candidate", PROJECTION_CONTRACT)
    await publish_revision(FACTOR_CONTRACT)
    assert await resolve(PricingProjectionStorage.WITH_FACTORS) == ("candidate", FACTOR_CONTRACT)
    await publish_revision(FACTOR_CONTRACT, "different")
    assert await resolve(PricingProjectionStorage.WITH_FACTORS) == (None, None)
