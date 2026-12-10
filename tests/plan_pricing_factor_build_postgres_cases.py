# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publish, reuse and read a complete isolated pricing generation in one database."""

from collections import Counter
from contextlib import ExitStack
from dataclasses import replace
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from api import plan_pricing_projection_build as release
from api import plan_pricing_projection_contract as contract
from api import plan_pricing_projection_factor_build as build
from api import plan_pricing_projection_factor_generation as generation
from api import plan_pricing_projection_factor_geography as geography
from api import plan_pricing_projection_factor_storage as storage
from api import plan_pricing_projection_factors as factors
from api import ptg2_serving as serving
from api.ptg2_v4_graph import PTG2_V4_NPI_TABLE
from tests.plan_pricing_dense_dictionary_postgres_cases import _forward_source
from tests.test_plan_pricing_projection_v3_postgres import _factorized_migration_statements


async def _install_revisions(conn, db_schema, monkeypatch):
    versions = Path(__file__).resolve().parents[1] / "alembic" / "versions"
    for sql in _factorized_migration_statements(
        monkeypatch, db_schema, migration_path=versions / "20260903160000_plan_pricing_state_scan.py"
    ):
        await conn.exec_driver_sql(sql)
    spec = spec_from_file_location("factor_registry_revision", versions / "20261210220000_pricing_factor_graph.py")
    revision = module_from_spec(spec)
    spec.loader.exec_module(revision)

    def install(sync_conn):
        monkeypatch.setattr(revision, "op", Operations(MigrationContext.configure(sync_conn)))
        revision.upgrade()

    await conn.run_sync(install)


def _graph_source(monkeypatch):
    members_by_relation = {
        "npi_patterns": ((1,), (1, 2)),
        "set_patterns": ((1,), (), (), (), (2,), (), (), (), (), (), ()),
    }
    monkeypatch.setattr(
        factors, "load_v4_graph_root", AsyncMock(return_value=SimpleNamespace(representation="pattern_v1"))
    )

    async def manifest(_session, *, relation, snapshot_key, **_):
        if relation == "pattern_sets":
            return SimpleNamespace(owner_base=1, owner_count=2, logical_member_count=2)
        edges = members_by_relation[relation]
        return SimpleNamespace(
            snapshot_key=snapshot_key,
            relation=relation,
            owner_count=len(edges),
            owner_base=0 if relation == "npi_patterns" else 7,
            logical_member_count=sum(map(len, edges)),
        )

    async def members(_session, *, relation, owner_keys, **_):
        offset = 0 if relation == "npi_patterns" else 7
        return {key: members_by_relation[relation][key - offset] for key in owner_keys}

    monkeypatch.setattr(factors, "load_v4_relation_manifest", manifest)
    monkeypatch.setattr(factors, "lookup_v4_relation_members", members)


async def _install_graph_and_prices(conn, monkeypatch):
    src_schema = "factor_input_" + uuid4().hex[:12]
    await conn.exec_driver_sql(f'CREATE SCHEMA "{src_schema}"')
    binding, code, empty_code = await _forward_source(conn, src_schema, monkeypatch)
    binding.serving_tables = replace(
        binding.serving_tables, storage_generation="shared_blocks_v4", shared_block_layout="packed_snapshot_maps_v4"
    )
    await conn.exec_driver_sql(
        f'CREATE TABLE "{src_schema}".{serving.PTG2_V4_NPI_PREFIX_TABLE}(snapshot_key bigint,provider_set_key integer, member_count bigint,member_digest bytea)'
    )
    await conn.exec_driver_sql(
        f'CREATE TABLE "{src_schema}".{PTG2_V4_NPI_TABLE}(snapshot_key bigint,npi_key int,npi bigint)'
    )
    await conn.exec_driver_sql(
        f'INSERT INTO "{src_schema}".{PTG2_V4_NPI_TABLE} VALUES(41,0,1000000001),(41,1,1000000002)'
    )
    _graph_source(monkeypatch)
    return binding, code, empty_code


@pytest.mark.asyncio
@pytest.mark.parametrize("shortfall", [1, 0])
async def test_active_factor_mask_shares_the_two_binding_graph_budget(migrated_v3_database, monkeypatch, shortfall):
    async with migrated_v3_database.engine.connect() as conn:
        with monkeypatch.context() as revision_patch:
            await _install_revisions(conn, migrated_v3_database.schema, revision_patch)
        monkeypatch.setattr(contract, "SCHEMA", migrated_v3_database.schema)
        owner = await conn.scalar(text("SELECT current_user"))
        monkeypatch.setattr(generation, "model_family_roles", lambda: (owner, ()))
        first, _, _ = await _install_graph_and_prices(conn, monkeypatch)
        bindings = [
            SimpleNamespace(binding={"ordinal": ordinal}, serving_tables=first.serving_tables) for ordinal in (3, 4)
        ]
        geometry = SimpleNamespace(sets={ordinal: {7, 11} for ordinal in (3, 4)})
        driver = (await conn.get_raw_connection()).driver_connection
        # Two providers and eleven sets use 15 offsets and five factor entries per binding.
        retained = 15 * 8 + 5 * 4 + 2 * (8 + 1)
        peak = 2 * retained + 2  # The two-factor selection mask lives until the current binding is stored.
        schema = await generation.create_storage(conn, uuid4().hex * 2)
        limits = generation.FactorLimits(32, 32, peak - shortfall, 32)
        output = generation.FactorOutput(driver, schema, build._BuildState(sha256()), Counter(), limits)
        with ExitStack() as stack:
            if shortfall:
                stack.enter_context(pytest.raises(ValueError, match="calibrated bound"))
            graphs = await build._store_binding_graphs(conn, output, bindings, geometry, stack)
            assert [graph.byte_count for graph in graphs] == [retained, retained]


@pytest.mark.asyncio
async def test_complete_pricing_generation_reuses_only_an_authenticated_manifest(migrated_v3_database, monkeypatch):
    """Build from sealed prices and recheck source selection before returning the ready receipt."""
    db_schema = migrated_v3_database.schema
    monkeypatch.setattr(contract, "SCHEMA", db_schema)
    limits = generation.FactorLimits(32, 32, 8 * 1024**2, 2048)
    monkeypatch.setattr(generation.FactorLimits, "load", lambda: limits)
    async with migrated_v3_database.engine.connect() as conn:
        with monkeypatch.context() as revision_patch:
            await _install_revisions(conn, db_schema, revision_patch)
        user = await conn.scalar(text("SELECT current_user"))
        monkeypatch.setattr(generation, "model_family_roles", lambda: (user, ()))
        binding, code, empty_code = await _install_graph_and_prices(conn, monkeypatch)
        authorize = AsyncMock(return_value=[binding])
        monkeypatch.setattr(release, "_binding_sources", authorize)
        monkeypatch.setattr(release, "_load_binding_projections", AsyncMock(return_value=[binding]))

        async def providers(_session, npis):
            return {npi: [{"npi": npi, "zip5": "01234", "taxonomy_codes": [], "entity_type_code": 2}] for npi in npis}

        monkeypatch.setattr(geography, "projection_provider_rows_for_npis", providers)
        monkeypatch.setattr(geography, "_normalized_taxonomy_codes", lambda _: (False, None))
        async with AsyncSession(bind=conn) as session:
            bindings = [
                {
                    "plan_id": "sample",
                    "ordinal": 3,
                    "role": "in_network",
                    "snapshot_id": "sample",
                    "source_key": "source",
                }
            ]
            digest, signature = "b" * 64, "c" * 64
            receipt = await build.build_factor_generation(session, bindings, digest, signature)
            assert receipt["contract"] == contract.FACTOR_CONTRACT and receipt["state"] == "ready"
            assert (receipt["source_code_count"], receipt["priced_code_count"], receipt["source_occurrence_count"]) == (
                2,
                1,
                13,
            )
            assert (receipt["provider_factor_count"], receipt["provider_set_count"], receipt["factor_edge_count"]) == (
                2,
                3,
                5,
            )
            assert (receipt["provider_cell_count"], receipt["prewarm_shape_count"]) == (2, 1)
            facts = (await storage.read_code_facts(session, receipt["projection_id"], code, [3]))[3]
            assert facts.rates_by_set == {7: ((0, 6), (1, 18)), 11: ((0, 3), (1, 3))}
            assert (await storage.read_code_facts(session, receipt["projection_id"], empty_code, [3]))[
                3
            ].source_occurrences == 1
            assert await build.build_factor_generation(session, bindings, digest, signature) == receipt
            assert authorize.await_count == 2
            with pytest.raises(ValueError, match="identity differs"):
                await build.build_factor_generation(session, [{**bindings[0], "plan_id": "other"}], digest, signature)
            authorize.side_effect = ValueError("input permission denied")
            with pytest.raises(ValueError, match="input permission denied"):
                await build.build_factor_generation(session, bindings, digest, signature)
