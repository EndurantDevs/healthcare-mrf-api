# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Regression tests for hash-partitioned PractitionerRole overlay joins, plans, and cleanup."""

from __future__ import annotations

import asyncio
import importlib
import json

import pytest

from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_address_overlay_role_parallel as role_parallel
from process import provider_directory_address_overlay_role_parallel_sql as role_sql
from tests import provider_directory_address_batch_support as batch_support
from tests.provider_directory_profile_delta_test_support import _delta_database
from tests.test_provider_directory_address_overlay_role_parallel_postgres import (
    COMPARE_COLUMNS_SQL,
    _create_parity_schema,
    _seed_locations,
    _seed_practitioners_and_services,
    _seed_roles_and_archive,
)

fhir = importlib.import_module("process.provider_directory_fhir")

_VALID_KEY_UUID = "11111111-1111-4111-8111-111111111111"
_STALE_KEY_UUID = "22222222-2222-4222-8222-222222222222"


async def _seed_key_table(database, schema_name: str) -> str:
    key_table = fhir._address_overlay_stage_table_name("run-keyed")
    await database.status(
        f'CREATE UNLOGGED TABLE "{schema_name}"."{key_table}" '
        "(source_id varchar NOT NULL, resource_id varchar NOT NULL, address_key varchar, row_version text);"
    )
    loc_xmin_rows = await database.all(
        f'SELECT source_id, resource_id, xmin::text FROM "{schema_name}"."provider_directory_location" '
        "WHERE resource_id IN ('loc-1', 'loc-2', 'loc-no-phone');"
    )
    xmin_by_location = {(xmin_row[0], xmin_row[1]): xmin_row[2] for xmin_row in loc_xmin_rows}
    await database.status(
        f'INSERT INTO "{schema_name}"."{key_table}" (source_id, resource_id, address_key, row_version) VALUES '
        f"('src-a', 'loc-1', '{_VALID_KEY_UUID}', :x1), "
        f"('src-a', 'loc-2', '{_STALE_KEY_UUID}', 'stale-xmin'), "
        "('src-a', 'loc-no-phone', NULL, :x3);",
        x1=xmin_by_location[("src-a", "loc-1")],
        x3=xmin_by_location[("src-a", "loc-no-phone")],
    )
    return key_table


async def _seed_cms_null_address_location(database, schema_name: str) -> None:
    await database.status(
        f'INSERT INTO "{schema_name}"."provider_directory_location" '
        "(source_id, resource_id, status, mode, first_line, city_name, state_name, state_code, "
        "postal_code, country_code, addresses) VALUES "
        "('cms-npd', 'cms-null-addrs', 'active', 'instance', '900 Null Way', 'Austin', "
        "'TX', 'TX', '78701', 'US', 'null');"
    )


def test_hash_part_expressions_and_ctid_alias_validation():
    """Hash partition expressions enforce power-of-two counts and custom ctid aliases."""
    loc_expr = role_sql.location_hash_part_expr("loc.source_id", "loc.resource_id", 64)
    assert "& 63" in loc_expr
    addr_expr = role_sql.address_key_hash_part_expr("loc.address_key", 64)
    assert "uuid_hash_extended(loc.address_key, 0) & 63" in addr_expr
    with pytest.raises(ValueError, match="power of two"):
        role_sql.location_hash_part_expr("source_id", "loc_id", 30)
    with pytest.raises(ValueError, match="power of two"):
        role_sql.address_key_hash_part_expr("address_key", 0)
    chunks = role_parallel.ctid_predicates_for_pages(50_000, alias="loc", concurrency=4)
    assert chunks[0] == "loc.ctid < '(8192,0)'::tid"
    assert chunks[-1] == "loc.ctid >= '(49152,0)'::tid"


@pytest.mark.asyncio
async def test_run_bounded_cancels_siblings_and_shields_drain():
    """Failing _run_bounded cancels remaining siblings without interrupting cleanup."""
    cleanup_finished = asyncio.Event()
    started = asyncio.Event()

    async def failing_worker() -> int:
        await started.wait()
        raise RuntimeError("boom")

    async def slow_worker() -> int:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(0.02)
            cleanup_finished.set()
            raise
        return 1

    with pytest.raises(RuntimeError, match="boom"):
        await role_parallel._run_bounded([slow_worker, failing_worker], concurrency=2)
    assert cleanup_finished.is_set()


@pytest.mark.asyncio
async def test_drain_and_reraise_cancel_propagates_after_cleanup():
    """Shielded cleanup runs to completion and propagates CancelledError afterward."""
    cleanup_finished = asyncio.Event()
    cleanup_started = asyncio.Event()

    async def slow_cleanup() -> str:
        cleanup_started.set()
        await asyncio.sleep(0.05)
        cleanup_finished.set()
        return "done"

    caller = asyncio.create_task(role_parallel._drain_and_reraise_cancel(slow_cleanup()))
    await cleanup_started.wait()
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert cleanup_finished.is_set()


@pytest.mark.asyncio
async def test_keyed_xmin_fallback_and_outer_tx_parity(monkeypatch):
    """Stale xmin keys, non-array cms-npd addresses, empty stage1, and outer-tx keep exact parity."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        await _seed_practitioners_and_services(database, schema_name)
        await _seed_locations(database, schema_name)
        await _seed_roles_and_archive(database, schema_name)
        key_table = await _seed_key_table(database, schema_name)
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "0")
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_SELECTIVE_LOC_MAX_ROWS", "0")
        monkeypatch.setattr(role_parallel, "_is_parallel_role_enabled", lambda _fhir: True)

        baseline_sql = fhir._address_overlay_component_insert_sql(
            schema_name,
            "baseline_stage",
            component="practitioner_role",
            run_id="run-1",
            source_ids=["src-a", "cms-npd"],
            location_key_table=key_table,
        )
        await database.status(baseline_sql, run_id="run-1", source_ids=["src-a", "cms-npd"])
        await _seed_cms_null_address_location(database, schema_name)

        async with database.transaction():
            inserted = await role_parallel.insert_practitioner_role_parallel(
                fhir,
                schema_name,
                "parallel_stage",
                run_id="run-1",
                source_ids=["src-a", "cms-npd"],
                query_param_dict={"run_id": "run-1", "source_ids": ["src-a", "cms-npd"]},
                location_key_table=key_table,
            )
            assert inserted is not None and inserted > 0

        baseline_rows = await database.all(
            f'SELECT {COMPARE_COLUMNS_SQL} FROM "{schema_name}"."baseline_stage" ORDER BY source_record_id'
        )
        parallel_rows = await database.all(
            f'SELECT {COMPARE_COLUMNS_SQL} FROM "{schema_name}"."parallel_stage" ORDER BY source_record_id'
        )
        assert list(map(tuple, parallel_rows)) == list(map(tuple, baseline_rows))
        keys_by_record = {overlay_row[0]: overlay_row[6] for overlay_row in parallel_rows}
        assert _VALID_KEY_UUID in keys_by_record.values()
        assert _STALE_KEY_UUID not in keys_by_record.values()

        empty_count = await role_parallel.insert_practitioner_role_parallel(
            fhir,
            schema_name,
            "parallel_stage",
            run_id="run-does-not-exist",
            source_ids=[],
            query_param_dict={"run_id": "run-does-not-exist"},
            location_key_table=key_table,
        )
        assert empty_count == 0
        await database.status(f'DROP TABLE IF EXISTS "{schema_name}"."{key_table}";')
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0


@pytest.mark.asyncio
async def test_stage0_chunks_staged_location_only(monkeypatch):
    """Staged Location uses ctid chunks while live Location reads in one shot with uniform published_at."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        await _seed_practitioners_and_services(database, schema_name)
        await _seed_locations(database, schema_name)
        await _seed_roles_and_archive(database, schema_name)
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "0")
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_SELECTIVE_LOC_MAX_ROWS", "0")
        monkeypatch.setattr(role_parallel, "_is_parallel_role_enabled", lambda _fhir: True)

        observed_aliases: list[str] = []
        orig_ctid_fn = role_parallel.ctid_predicates_for_pages

        def spy_ctid(heap_pages: int, *, alias: str, concurrency: int) -> tuple[str, ...]:
            observed_aliases.append(alias)
            if alias == "loc":
                return ("loc.ctid < '(0,4)'::tid", "loc.ctid >= '(0,4)'::tid")
            return orig_ctid_fn(heap_pages, alias=alias, concurrency=concurrency)

        monkeypatch.setattr(role_parallel, "ctid_predicates_for_pages", spy_ctid)
        await role_parallel.insert_practitioner_role_parallel(
            fhir,
            schema_name,
            "parallel_stage",
            run_id=None,
            source_ids=[],
            query_param_dict={},
            location_key_table=None,
        )
        assert "loc" not in observed_aliases
        distinct_ts = await database.all(f'SELECT DISTINCT published_at FROM "{schema_name}"."parallel_stage";')
        assert len(distinct_ts) == 1

        staged_loc = "pdra_staged_loc_copy"
        await database.status(
            f'CREATE UNLOGGED TABLE "{schema_name}"."{staged_loc}" AS '
            f'SELECT * FROM "{schema_name}"."provider_directory_location";'
        )
        token = fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.set({"provider_directory_location": staged_loc})
        try:
            await database.status(f'TRUNCATE "{schema_name}"."parallel_stage";')
            await role_parallel.insert_practitioner_role_parallel(
                fhir,
                schema_name,
                "parallel_stage",
                run_id=None,
                source_ids=[],
                query_param_dict={},
                location_key_table=None,
            )
        finally:
            fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.reset(token)
        assert "loc" in observed_aliases
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0


@pytest.mark.asyncio
async def test_orphan_reaper_lists_partition_parents_only(monkeypatch):
    """Orphan stage catalog lookup excludes child partitions so parents reap in one pass."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        scratch = await role_parallel._create_partitioned_table(
            fhir,
            schema_name,
            "run-orphan-parent",
            columns_sql=role_sql.ROLE_SCRATCH_COLUMNS_SQL,
            partition_count=20,
            use_separate_transactions=True,
        )
        try:
            parent_name = scratch.parent_ref.split(".")[-1].strip('"')
            catalog_rows = await fhir._address_overlay_stage_catalog_rows(schema_name)
            assert [catalog_row[0] for catalog_row in catalog_rows] == [parent_name]
        finally:
            await role_parallel._drop_scratch_best_effort(fhir, [scratch], drain_cleanup=True)
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0


def _walk_plan_nodes(plan_node: dict) -> list[dict]:
    nodes = [plan_node]
    for child in plan_node.get("Plans") or ():
        nodes.extend(_walk_plan_nodes(child))
    return nodes


@pytest.mark.asyncio
async def test_selective_stage0_stages_mapped_locations_only(monkeypatch):
    """Small Stage 1 maps restrict Stage 0 to mapped (source_id, loc_res_id) locations only."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        await _seed_practitioners_and_services(database, schema_name)
        await _seed_locations(database, schema_name)
        await _seed_roles_and_archive(database, schema_name)
        await database.status(
            f'INSERT INTO "{schema_name}"."provider_directory_location" '
            "(source_id, resource_id, status, mode, first_line, city_name, state_name, state_code, "
            "postal_code, country_code, addresses) "
            "SELECT 'src-a', 'unmapped-loc-' || i, 'active', 'instance', i || ' Unmapped Way', "
            "'Austin', 'TX', 'TX', '78701', 'US', '[]' FROM generate_series(1, 50) AS i;"
        )
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "0")
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_SELECTIVE_LOC_MAX_ROWS", "100000")
        monkeypatch.setattr(role_parallel, "_is_parallel_role_enabled", lambda _fhir: True)
        recorded_steps: list[str] = []

        async def record_step(*, message: str) -> None:
            recorded_steps.append(message)

        with overlay_keys.build_scope("run-selective", record_step):
            inserted = await role_parallel.insert_practitioner_role_parallel(
                fhir,
                schema_name,
                "parallel_stage",
                run_id="run-1",
                source_ids=["src-a"],
                query_param_dict={"run_id": "run-1", "source_ids": ["src-a"]},
                location_key_table=None,
            )
        assert inserted is not None and inserted > 0
        selective_msgs = [msg for msg in recorded_steps if "stage0 mode=selective locations=" in msg]
        assert len(selective_msgs) == 1
        assert "locations=4 " in selective_msgs[0]
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0


async def _seed_stage2a_plan_inputs(database, role_scratch, loc_scratch, key_scratch) -> None:
    await database.status(
        f"INSERT INTO {loc_scratch.child_refs[0]} (part_id, source_id, loc_res_id, raw_address_key, loc_xmin, "
        "first_line, city_name, state_name, state_code, postal_code, country_code) "
        "SELECT 0, 'src-a', 'loc-' || i, md5(i::text)::uuid, '', '100 Main St', 'Austin', 'TX', 'TX', "
        "'78701', 'US' FROM generate_series(1, 500) AS i;"
    )
    await database.status(
        f"INSERT INTO {role_scratch.child_refs[0]} (part_id, source_id, last_seen_run_id, npi, loc_res_id, "
        "singleton_guard, role_ids, has_null_role_updated_at) "
        "SELECT 0, 'src-a', 'run-1', 1000000000 + i, 'loc-' || ((i % 500) + 1), '', ARRAY['r' || i], false "
        "FROM generate_series(1, 2000) AS i;"
    )
    for child_ref in (loc_scratch.child_refs[0], key_scratch.child_refs[0], role_scratch.child_refs[0]):
        await database.status(f"ANALYZE {child_ref};")


@pytest.mark.asyncio
async def test_stage2a_explain_uses_hash_join(monkeypatch):
    """Stage 2A plans composite Hash Joins on (source_id, loc_res_id) without Merge Join or base Location scans."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        scratches = [
            await role_parallel._create_partitioned_table(
                fhir,
                schema_name,
                "run-plan",
                columns_sql=columns_sql,
                partition_count=2,
                use_separate_transactions=True,
            )
            for columns_sql in (
                role_sql.ROLE_SCRATCH_COLUMNS_SQL,
                role_sql.LOCATION_SCRATCH_COLUMNS_SQL,
                role_sql.KEYED_SCRATCH_COLUMNS_SQL,
                role_sql.FINAL_SCRATCH_COLUMNS_SQL,
            )
        ]
        role_scratch, loc_scratch, key_scratch, final_scratch = scratches
        try:
            await _seed_stage2a_plan_inputs(database, role_scratch, loc_scratch, key_scratch)
            context_by_name = role_parallel._build_role_context(
                fhir, schema_name, "parallel_stage", run_id=None, source_ids=[], location_key_table=None
            )
            join_sql = role_sql.build_stage2a_join_sql(
                fhir,
                context_by_name,
                role_child_ref=role_scratch.child_refs[0],
                loc_child_ref=loc_scratch.child_refs[0],
                keyed_child_ref=key_scratch.child_refs[0],
                final_parent_ref=final_scratch.parent_ref,
                final_partition_count=2,
            )
            raw_plan = await database.scalar(f"EXPLAIN (FORMAT JSON) {join_sql}")
            parsed_plan = json.loads(raw_plan) if isinstance(raw_plan, str) else raw_plan
            plan_nodes = _walk_plan_nodes(parsed_plan[0]["Plan"])
            hash_conds = [
                str(node.get("Hash Cond") or "") for node in plan_nodes if node.get("Node Type") == "Hash Join"
            ]
            assert any("source_id" in cond and "loc_res_id" in cond for cond in hash_conds)
            assert all(node.get("Node Type") != "Merge Join" for node in plan_nodes)
            assert all(node.get("Relation Name") != "provider_directory_location" for node in plan_nodes)
        finally:
            await role_parallel._drop_scratch_best_effort(fhir, scratches, drain_cleanup=True)
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0
