# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native transaction boundaries of isolated pricing candidates."""

from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from uuid import uuid4

import numpy as np
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from api import plan_pricing_projection_factor_generation as generation
from api.plan_pricing_projection_factor_publisher import limit_factor_transaction
from api.plan_pricing_projection_factor_rows import copy_provider_factors
from tests.plan_pricing_legacy_factors_postgres_cases import _create_target


@pytest.mark.asyncio
async def test_competing_named_candidate_rolls_back_without_blocking_serving(migrated_v3_database, monkeypatch):
    engine = migrated_v3_database.engine
    projection_id = uuid4().hex * 2
    async with engine.connect() as first, engine.connect() as second, engine.connect() as reader:
        await reader.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cells = f'"{migrated_v3_database.schema}".plan_pricing_provider_cell'
        before = await reader.scalar(text(f"SELECT count(*) FROM {cells}"))
        schema = await _create_target(first, projection_id, monkeypatch)
        assert await reader.scalar(text(f"SELECT count(*) FROM {cells}")) == before
        with pytest.raises(DBAPIError) as collision:
            await generation.create_storage(second, projection_id)
        assert collision.value.orig.sqlstate == "55P03"
        await second.rollback()
        await first.rollback()
        assert await second.scalar(text("SELECT to_regnamespace(:name)"), {"name": schema}) is None
        assert await _create_target(second, projection_id, monkeypatch) == schema
        assert await reader.scalar(text(f"SELECT count(*) FROM {cells}")) == before


@pytest.mark.asyncio
async def test_completed_source_batches_release_portals_and_preserve_snapshot(migrated_v3_database):
    async with migrated_v3_database.engine.connect() as conn:
        await conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snapshot = await conn.scalar(text("SELECT pg_current_snapshot()::text"))
        for _batch in range(8):
            result = await conn.stream(text("SELECT amount FROM generate_series(1,128) amount"))
            assert len(await result.all()) == 128
            await result.close()
            await generation.close_source_cursors(conn)
            assert await conn.scalar(text("SELECT count(*) FROM pg_cursors WHERE name<>''")) == 0
        assert await conn.scalar(text("SELECT pg_current_snapshot()::text")) == snapshot


@pytest.mark.asyncio
async def test_registry_replay_checks_constraints_on_the_existing_name(migrated_v3_database, monkeypatch):
    migration_path = Path(__file__).resolve().parents[1] / "alembic/versions/20261210220000_pricing_factor_graph.py"
    spec = spec_from_file_location("pricing_generation_registry", migration_path)
    migration = module_from_spec(spec)
    spec.loader.exec_module(migration)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", migrated_v3_database.schema)
    async with migrated_v3_database.engine.connect() as conn:

        def replay(sync_connection):
            """Reapply the exact revision inside the current transaction."""
            monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(sync_connection)))
            migration.upgrade()

        await conn.run_sync(replay)
        await conn.commit()
        async with migrated_v3_database.engine.connect() as reader:
            await reader.execute(text(f"SELECT count(*) FROM {migration._table()}"))
            await conn.exec_driver_sql("SET LOCAL lock_timeout='125ms'")
            await conn.run_sync(lambda _: migration.downgrade())
            await conn.run_sync(replay)
            assert await reader.scalar(text(f"SELECT count(*) FROM {migration._table()}")) == 0
        await conn.exec_driver_sql(
            f"INSERT INTO {migration._table()} VALUES (repeat('1',64),'plan_pricing_factorized_v5','ready',"
            "repeat('2',64),'[]',repeat('3',64),repeat('4',64),'{}',0)"
        )
        with pytest.raises(ValueError, match="published pricing generations require this revision"):
            await conn.run_sync(lambda _: migration.downgrade())
        await conn.exec_driver_sql(f"ALTER TABLE {migration._table()} ALTER COLUMN state DROP NOT NULL")
        with pytest.raises(ValueError, match="registry shape differs"):
            await conn.run_sync(replay)


@pytest.mark.asyncio
async def test_storage_reconciles_every_retained_price_and_atom(migrated_v3_database, monkeypatch):
    limits = generation.FactorLimits(100, 100, 2**20, 100)
    async with migrated_v3_database.engine.connect() as conn:
        schema = await _create_target(conn, uuid4().hex * 2, monkeypatch)
        await conn.exec_driver_sql(
            f"INSERT INTO \"{schema}\".plan_pricing_factor_price VALUES (0,7,'retained-price',ARRAY[1,2],ARRAY[3,4])"
        )
        count_by_field = Counter(price_dictionary_rows=1, price_dictionary_atoms=2, provider_factor_count=2)
        driver = (await conn.get_raw_connection()).driver_connection
        rows = [(0, 101, np.array([3, 5], dtype=np.uint32)), (0, 102, np.array([7, 9], dtype=np.uint32))]
        count_by_field["factor_edge_count"] = await copy_provider_factors(driver, schema, rows, count_by_field, limits)
        await generation.validate_storage(conn, schema, count_by_field, limits)
        for field in ("price_dictionary_rows", "price_dictionary_atoms", "packed_provider_bytes"):
            with pytest.raises(ValueError, match="stored counts differ from source"):
                await generation.validate_storage(
                    conn, schema, {**count_by_field, field: count_by_field[field] - 1}, limits
                )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "original, expected",
    [((3, 3, "20MB", "128MB"), (0, 2, "12MB", "64MB")), ((1, 0, "1MB", "8MB"), (0, 0, "1MB", "8MB"))],
)
async def test_factor_transaction_limits_respect_database_settings(migrated_v3_database, original, expected):
    settings = (
        "max_parallel_workers_per_gather",
        "max_parallel_maintenance_workers",
        "work_mem",
        "maintenance_work_mem",
    )
    inspect = text("SELECT " + ", ".join(f"current_setting('{name}')" for name in settings))
    async with migrated_v3_database.engine.connect() as conn:
        async with conn.begin():
            for name, value in zip(settings, original, strict=True):
                await conn.execute(text("SELECT set_config(:name,:value,false)"), {"name": name, "value": str(value)})
        async with conn.begin():
            await limit_factor_transaction(conn)
            assert (await conn.execute(inspect)).one() == tuple(map(str, expected))
        assert (await conn.execute(inspect)).one() == tuple(map(str, original))
