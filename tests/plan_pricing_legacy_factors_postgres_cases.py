# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Round-trip sparse strict-shared V3 memberships through the native pricing factor store."""

import os
from collections import Counter
from contextlib import ExitStack
from dataclasses import astuple
from hashlib import sha256
from types import SimpleNamespace
from uuid import uuid4

import numpy as np
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from api import plan_pricing_projection_contract as contract
from api import plan_pricing_projection_factor_build as build
from api import plan_pricing_projection_factor_generation as generation
from api import plan_pricing_projection_factor_rows as factor_rows
from api import ptg2_serving as serving
from api.plan_pricing_projection_legacy_factors import store_legacy_factors
from api.plan_pricing_projection_source import BindingProjection
from api.plan_pricing_projection_v3_types import _BuildState
from api.plan_pricing_state_scan_factors import StateScanFactorReader
from process.ptg_parts.ptg2_shared_blocks import _unique_block_rows
from tests.test_plan_pricing_projection_postgres import POSTGRES_DSN_ENV, TEST_DATABASE_PATTERN, _sqlalchemy_async_dsn
from tests.test_ptg2_postgres_binary_v3_cold_paths import _version_three_tables
from tests.test_ptg2_shared_graph import _convert, _global, _npi, _write_artifact
from tests.test_ptg2_shared_graph_postgres import _GRAPH_TABLE_DDL

NPIS = (1000000001, 1000000002, 1000000003, 1000000004)
SET_KEYS = (7, 1021, 8191, 5)
MEMBERS = ((NPIS[0], NPIS[1]), (NPIS[1], NPIS[2]), (), (NPIS[3],))


def _source_artifacts(directory):
    groups = [_global(10 + index) for index in range(len(SET_KEYS))]
    owners = [_global(100 + key) for key in SET_KEYS]
    groups_by_npi = {
        _npi(npi): [group for group, members in zip(groups, MEMBERS, strict=True) if npi in members] for npi in NPIS
    }
    mappings = (
        {group: [_npi(npi) for npi in members] for group, members in zip(groups, MEMBERS, strict=True)},
        groups_by_npi,
        {group: [owner] for group, owner in zip(groups, owners, strict=True)},
        {owner: [group] for group, owner in zip(groups, owners, strict=True)},
    )
    artifacts = [
        _write_artifact(directory / f"membership-{index}.bin", values, dense=False)
        for index, values in enumerate(mappings)
    ]
    keys_by_owner = {_global(100 + key): key for key in range(max(SET_KEYS) + 1)}
    return _convert(artifacts, keys_by_owner, spill_directory=directory), owners


async def _install_legacy_source(connection, schema, directory):
    await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    for ddl in _GRAPH_TABLE_DDL:
        if "ptg2_block_build_pin" not in ddl and "ptg2_v3_gc_candidate" not in ddl:
            await connection.execute(text(ddl.format(schema=f'"{schema}"')))
    await connection.execute(
        text(
            f'CREATE TABLE "{schema}".ptg2_v3_provider_set (snapshot_key bigint,provider_set_key integer,provider_set_global_id_128 bytea,provider_count integer)'
        )
    )
    driver = (await connection.get_raw_connection()).driver_connection
    conversion, owners = _source_artifacts(directory)

    async def put(name, records, columns=None):
        await driver.copy_records_to_table(name, schema_name=schema, records=records, columns=columns)

    try:
        await put("ptg2_v3_snapshot_layout", [(41, "sealed", "shared_blocks_v3", None)])
        await put(
            "ptg2_v3_provider_set",
            [(41, key, ref, len(members)) for key, ref, members in zip(SET_KEYS, owners, MEMBERS, strict=True)],
        )
        await put("ptg2_v3_provider_group", [(41, key, ref) for ref, key in conversion.iter_group_key_items()])
        await put("ptg2_v3_npi_scope", [(41, npi) for npi in NPIS])
        await put("ptg2_v3_graph_owner", [(41, *astuple(owner)) for owner in conversion.iter_owner_rows()])
        await put(
            "ptg2_v3_snapshot_block",
            [
                (41, ref.object_kind, ref.block_key, ref.fragment_no, ref.entry_count, ref.block_hash)
                for ref in conversion.iter_references()
            ],
        )
        blocks_by_hash = _unique_block_rows(tuple(conversion.iter_shared_blocks()))
        columns = tuple(next(iter(blocks_by_hash.values())))
        await put(
            "ptg2_v3_block", [tuple(block[column] for column in columns) for block in blocks_by_hash.values()], columns
        )
    finally:
        conversion.cleanup()
    return owners


async def _create_target(connection, projection_id, monkeypatch):
    bases = "factor_bases_" + uuid4().hex[:16]
    await connection.execute(text(f'CREATE SCHEMA "{bases}"'))
    for table, field in (
        ("plan_pricing_provider_cell", "fragment bytea"),
        ("plan_pricing_provider_state", "provider_fragment bytea"),
        ("plan_pricing_prewarm_shape", "shape_rank integer"),
    ):
        await connection.execute(text(f'CREATE TABLE "{bases}".{table} ({field})'))
    writer = await connection.scalar(text("SELECT current_user"))
    monkeypatch.setattr(contract, "SCHEMA", bases)
    monkeypatch.setattr(generation, "model_family_roles", lambda: (writer, ()))
    return await generation.create_storage(connection, projection_id)


def _verify_selected_providers(graph):
    for key, expected in zip(SET_KEYS[:3], MEMBERS[:3], strict=True):
        selected = graph.sets.selected_factors([key], max_edges=4, max_bytes=16)
        assert tuple(graph.npis[graph.providers.matching_domain(selected)]) == expected
    overlap = graph.sets.selected_factors(SET_KEYS[:2], max_edges=4, max_bytes=16)
    assert tuple(graph.npis[graph.providers.matching_domain(overlap)]) == NPIS[:3]
    with pytest.raises(ValueError, match="out of domain"):
        graph.sets.positions([SET_KEYS[-1]])


async def _verify_storage(connection, schema, projection_id, owners):
    from api.plan_pricing_provider_factor_pack import unpack_provider_factors

    providers = await connection.exec_driver_sql(
        f'SELECT factors,packed_factors FROM "{schema}".plan_pricing_factor_provider ORDER BY npi'
    )
    for factors, packed in providers:
        assert unpack_provider_factors(packed, len(factors)).tolist() == factors
    stored = (
        await connection.execute(
            text(
                f'SELECT provider_set_key,provider_set_ref,membership_count,factors FROM "{schema}".plan_pricing_factor_set WHERE binding_ordinal=3'
            )
        )
    ).all()
    assert {key: (ref, size, list(factors)) for key, ref, size, factors in stored} == {
        key: (owners[index].hex(), len(members), [NPIS.index(npi) for npi in members])
        for index, (key, members) in enumerate(zip(SET_KEYS[:3], MEMBERS[:3], strict=True))
    }
    reader = StateScanFactorReader(connection, projection_id, [3], ("CPT", "27447"))
    memberships = await reader._memberships(NPIS)
    assert sorted(memberships) == sorted(
        (npi, 3, key) for key, members in zip(SET_KEYS[:3], MEMBERS[:3], strict=True) for npi in members
    )
    assert not await StateScanFactorReader(connection, projection_id, [0], ("CPT", "27447"))._memberships(NPIS)


async def _check_retained_arrays(source, target, schema, tables, retained):
    """Keep the first binding's NPI and admission arrays in the second binding's budget."""
    bindings = [BindingProjection({"binding_ordinal": i}, tables, {}, 0) for i in (4, 5)]
    geometry = SimpleNamespace(sets={i: set(SET_KEYS[:3]) for i in (4, 5)})
    driver = (await target.get_raw_connection()).driver_connection
    for limit in (2 * retained - 1, 2 * retained):
        output = generation.FactorOutput(
            driver, schema, _BuildState(sha256()), Counter(), generation.FactorLimits(32, 32, limit, 32)
        )
        with ExitStack() as stack:
            if limit < 2 * retained:
                stack.enter_context(pytest.raises(ValueError, match="calibrated bound"))
                async with target.begin_nested():
                    await build._store_binding_graphs(source, output, bindings, geometry, stack)
            else:
                graphs = await build._store_binding_graphs(source, output, bindings, geometry, stack)
                assert sum(graph.byte_count for graph in graphs) == limit


@pytest.mark.asyncio
async def test_sparse_legacy_memberships_round_trip_with_overlap_and_empty_set(tmp_path, monkeypatch):
    monkeypatch.setattr(factor_rows, "FACTOR_BATCH_EDGES", 2)
    dsn = os.environ.get(POSTGRES_DSN_ENV, "")
    if not dsn or not TEST_DATABASE_PATTERN.search(dsn.rsplit("/", 1)[-1]):
        pytest.skip("pricing projection test database required")
    engine = create_async_engine(_sqlalchemy_async_dsn(dsn))
    try:
        async with engine.connect() as source_connection, engine.connect() as target_connection:
            source_schema = "legacy_factors_" + uuid4().hex[:16]
            owners = await _install_legacy_source(source_connection, source_schema, tmp_path)
            monkeypatch.setattr(serving, "PTG2_SCHEMA", source_schema)
            binding = BindingProjection({"binding_ordinal": 3}, _version_three_tables(), {}, 0)
            projection_id = uuid4().hex * 2
            schema = await _create_target(target_connection, projection_id, monkeypatch)
            driver = (await target_connection.get_raw_connection()).driver_connection
            counts = Counter()
            graph = await store_legacy_factors(
                source_connection,
                driver,
                schema,
                binding,
                set(SET_KEYS[:3]),
                _BuildState(sha256()),
                counts,
                generation.FactorLimits(32, 32, 1 << 20, 32),
            )
            assert list(graph.npis) == list(NPIS[:3]) and graph.admitted.all()
            assert [counts[key] for key in ("provider_set_count", "provider_factor_count", "factor_edge_count")] == [
                3,
                3,
                7,
            ]
            _verify_selected_providers(graph)
            assert graph.sets.byte_count < 1024
            await _verify_storage(target_connection, schema, projection_id, owners)
            await _check_retained_arrays(
                source_connection, target_connection, schema, binding.serving_tables, graph.byte_count
            )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_factor_copy_bounds_correlated_and_empty_owners(migrated_v3_database, monkeypatch):
    async with migrated_v3_database.engine.connect() as conn:
        schema = await _create_target(conn, uuid4().hex * 2, monkeypatch)
        driver = (await conn.get_raw_connection()).driver_connection
        pages = []

        class RecordingDriver:
            async def copy_records_to_table(self, table_name, *, schema_name, columns, records):
                pages.append((len(records), sum(len(row[-1]) for row in records)))
                return await driver.copy_records_to_table(
                    table_name, schema_name=schema_name, columns=columns, records=records
                )

        size = factor_rows.FACTOR_BATCH_EDGES // 2 + 1
        dense = np.arange(size, dtype=np.uint32)
        owners = ((7, key, size if key < 3 else 0, dense if key < 3 else dense[:0]) for key in range(1028))
        destination = "plan_pricing_factor_set"
        columns = ("binding_ordinal", "provider_set_key", "membership_count", "factors")
        assert await factor_rows.copy_factor_rows(RecordingDriver(), schema, destination, columns, owners) == 3 * size
        assert pages == [(1, size), (1, size), (1024, size), (2, 0)]
        mismatches = await conn.scalar(
            text(f'''WITH source AS (SELECT ARRAY(SELECT generate_series(0, {size - 1}))::bigint[] AS dense)
            SELECT count(*) FROM "{schema}".{destination} CROSS JOIN source
            WHERE binding_ordinal<>7 OR factors IS DISTINCT FROM CASE WHEN provider_set_key<3 THEN dense ELSE ARRAY[]::bigint[] END''')
        )
        assert not mismatches
        count = await conn.scalar(text(f'SELECT count(DISTINCT provider_set_key) FROM "{schema}".{destination}'))
        assert count == 1028
        with pytest.raises(ValueError, match="workload exceeds its calibrated bound"):
            await factor_rows.copy_factor_rows(
                RecordingDriver(),
                schema,
                destination,
                columns,
                [(7, 1028, 0, range(factor_rows.FACTOR_BATCH_EDGES + 1))],
            )
        assert len(pages) == 4
