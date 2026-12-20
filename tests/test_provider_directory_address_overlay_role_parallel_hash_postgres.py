# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Regression tests for hash-partitioned PractitionerRole overlay joins, plans, and cleanup."""

from __future__ import annotations

import asyncio
import importlib
import json

import pytest

from process import provider_directory_address_batch as overlay_batch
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
    reduce_expr = role_sql.final_reduce_hash_part_expr("loc.address_key", "part_row.npi", 128)
    assert "uuid_hash_extended(loc.address_key, 0) # hashint8extended(part_row.npi, 0)" in reduce_expr
    assert "& 127" in reduce_expr
    with pytest.raises(ValueError, match="power of two"):
        role_sql.location_hash_part_expr("source_id", "loc_id", 30)
    with pytest.raises(ValueError, match="power of two"):
        role_sql.address_key_hash_part_expr("address_key", 0)
    with pytest.raises(ValueError, match="power of two"):
        role_sql.final_reduce_hash_part_expr("address_key", "npi", 96)
    chunks = role_parallel.ctid_predicates_for_pages(50_000, alias="loc", concurrency=4)
    assert chunks[0] == "loc.ctid < '(8192,0)'::tid"
    assert chunks[-1] == "loc.ctid >= '(49152,0)'::tid"


@pytest.mark.asyncio
async def test_execute_worker_statement_validates_and_restores_planner_gucs(monkeypatch):
    """Worker execution rejects unknown planner GUCs and restores caller transaction settings."""
    async with _delta_database(monkeypatch) as (database, _schema_name):
        monkeypatch.setattr(fhir, "db", database)
        outer_plan = role_parallel.ParallelRolePlan(
            heap_pages=100,
            concurrency=1,
            partition_count=8,
            ctid_predicates=("",),
            work_mem="64MB",
            use_separate_transactions=False,
            final_partition_count=8,
        )
        with pytest.raises(ValueError, match="Unsupported planner setting"):
            await role_parallel._execute_worker_statement(
                fhir,
                "SELECT 1;",
                {},
                plan=outer_plan,
                planner_settings=("SET LOCAL statement_timeout = '1ms';",),
            )
        async with database.transaction():
            original_work_mem = await database.scalar("SHOW work_mem;")
            await role_parallel._execute_worker_statement(
                fhir,
                "SELECT 1;",
                {},
                plan=outer_plan,
                planner_settings=(
                    *role_parallel._STAGE1_PLANNER_SETTINGS,
                    *role_parallel._STAGE2B_PLANNER_SETTINGS,
                ),
            )
            assert await database.scalar("SHOW work_mem;") == original_work_mem
            assert await database.scalar("SHOW enable_mergejoin;") == "on"
            assert await database.scalar("SHOW enable_hashagg;") == "on"
            with pytest.raises(Exception, match="division by zero"):
                await role_parallel._execute_worker_statement(
                    fhir,
                    "SELECT 1 / 0;",
                    {},
                    plan=outer_plan,
                    planner_settings=role_parallel._STAGE2B_PLANNER_SETTINGS,
                )
            assert await database.scalar("SHOW work_mem;") == original_work_mem
            assert await database.scalar("SHOW enable_hashagg;") == "on"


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


async def _seed_wave2b_edge_fixtures(database, schema_name: str) -> None:
    await database.status(
        f'INSERT INTO "{schema_name}"."provider_directory_practitioner" '
        "(source_id, resource_id, npi, active, telecom, updated_at) VALUES "
        "('s:r', 'prac-sr', 3000000001, true, NULL, '2026-12-01'::timestamp), "
        "('s:x', 'prac-sx', 3000000002, true, '[]'::jsonb, NULL), "
        "('src-e', 'prac-e', 3000000003, true, '[]'::jsonb, '2026-12-02'::timestamp), "
        "('src-e', 'prac-tel', 3000000004, true, "
        '\'[{"system":"phone","value":"   "},{"system":"fax","value":" 512-555-0101 "},'
        '{"system":"phone","value":" 512-555-0100 "},{"system":"phone","value":"512-555-9999"}]\'::jsonb, '
        "'2026-12-03'::timestamp), "
        "('cms-npd', 'prac-cms-e', 3000000005, true, '[]'::jsonb, '2026-12-04'::timestamp);"
    )
    await database.status(
        f'INSERT INTO "{schema_name}"."provider_directory_healthcare_service" '
        "(source_id, resource_id, active, location_refs) VALUES "
        "('src-e', 'svc-a', true, '[\"Location/loc-svc-1\", \"Location/loc-svc-2\"]'::jsonb), "
        "('src-e', 'svc-b', false, '[\"Location/loc-svc-1\", \"Location/loc-svc-3\"]'::jsonb), "
        "('cms-npd', 'svc-cms-e', true, '[\"Location/cms-phys-e\"]'::jsonb);"
    )
    await database.status(
        f'INSERT INTO "{schema_name}"."provider_directory_location" '
        "(source_id, resource_id, status, mode, first_line, city_name, state_name, state_code, "
        "postal_code, country_code, addresses, updated_at) VALUES "
        "('s:r', 'loc-1', 'active', 'instance', '100 Round Trip', 'Austin', 'TX', 'TX', '78701', 'US', '[]', NULL), "
        "('s:r', 'loc-2', 'active', 'instance', '100 Round Trip', 'Austin', 'TX', 'TX', '78701', 'US', '[]', NULL), "
        "('s:x', 'loc-1', 'active', 'instance', '200 No Match', 'Austin', 'TX', 'TX', '78701', 'US', '[]', NULL), "
        "('s:x', 'loc-2', 'active', 'instance', '200 No Match', 'Austin', 'TX', 'TX', '78701', 'US', '[]', NULL), "
        "('src-e', 'loc:a:b', 'active', 'instance', '300 Colon Loc', 'Austin', 'TX', NULL, '78701', 'US', '[]', NULL), "
        "('src-e', 'loc-svc-1', 'active', 'instance', '400 Svc Ave', 'Austin', 'TX', NULL, '78701', 'US', '[]', NULL), "
        "('src-e', 'loc-svc-2', 'active', 'instance', '400 Svc Ave', 'Austin', 'TX', NULL, '78701', 'US', '[]', NULL), "
        "('src-e', 'loc-svc-3', 'active', 'instance', '450 Inactive Svc Ave', 'Austin', 'TX', NULL, '78701', 'US', '[]', NULL), "
        "('cms-npd', 'cms-phys-e', 'active', 'instance', '500 Cms St', 'Austin', 'TX', 'TX', '78701', 'US', "
        '\'[{"use":"work","type":"physical"}]\', NULL);'
    )
    await database.status(
        f'INSERT INTO "{schema_name}"."provider_directory_practitioner_role" '
        "(source_id, resource_id, last_seen_run_id, npi, active, practitioner_ref, "
        "location_refs, healthcare_service_refs, telecom, updated_at) VALUES "
        "('s:r', 'r', NULL, NULL, true, 'Practitioner/prac-sr', "
        '\'["Location/loc-1", "Location/loc-2", "Location/loc-1"]\'::jsonb, \'[]\'::jsonb, NULL, NULL), '
        "('s:x', 'r', NULL, NULL, true, 'Practitioner/prac-sx', "
        "'[\"Location/loc-1\", \"Location/loc-2\"]'::jsonb, '[]'::jsonb, NULL, NULL), "
        "('src-e', '', NULL, NULL, true, 'Practitioner/prac-e', "
        "'[\"Location/loc:a:b\"]'::jsonb, '[]'::jsonb, NULL, NULL), "
        "('src-e', 'r-dup', NULL, NULL, true, 'Practitioner/prac-e', "
        "'[\"Location/loc:a:b\", \"loc:a:b\"]'::jsonb, '[]'::jsonb, NULL, NULL), "
        "('src-e', 'r-svc', NULL, NULL, true, 'Practitioner/prac-tel', "
        "'[]'::jsonb, '[\"HealthcareService/svc-a\", \"HealthcareService/svc-b\"]'::jsonb, "
        '\'[{"system":"fax","value":""},{"system":"phone","value":" 512-555-0200 "},'
        '{"system":"fax","value":" 512-555-0201 "},{"system":"phone","value":"512-555-8888"}]\'::jsonb, NULL), '
        "('src-e', 'r-suppressed', NULL, NULL, true, 'Practitioner/prac-e', "
        "'[\"Location/\"]'::jsonb, '[\"HealthcareService/svc-a\"]'::jsonb, NULL, NULL), "
        "('cms-npd', 'cms-suppressed', NULL, NULL, true, 'Practitioner/prac-cms-e', "
        "'[\"cms-phys-e\"]'::jsonb, '[\"HealthcareService/svc-cms-e\"]'::jsonb, NULL, NULL);"
    )


async def _assert_except_all_zero(database, left_sql: str, right_sql: str) -> None:
    left_diff = await database.scalar(f"SELECT COUNT(*) FROM (({left_sql}) EXCEPT ALL ({right_sql})) AS diff_left;")
    right_diff = await database.scalar(f"SELECT COUNT(*) FROM (({right_sql}) EXCEPT ALL ({left_sql})) AS diff_right;")
    assert int(left_diff) == 0 and int(right_diff) == 0


async def _assert_colliding_member_id_tiebreak(database, schema_name: str) -> None:
    scratch = await role_parallel._create_partitioned_table(
        fhir,
        schema_name,
        "run-collide",
        columns_sql=role_sql.FINAL_SCRATCH_COLUMNS_SQL,
        partition_count=2,
        use_separate_transactions=True,
    )
    try:
        child_ref = scratch.child_refs[0]
        await database.status(
            f"INSERT INTO {child_ref} (part_id, source_id, last_seen_run_id, npi, loc_res_id, singleton_guard, "
            "role_ids, address_key, first_line, city_name, state_name, state_code, postal_code, country_code, "
            "source_updated_at) VALUES "
            "(0, 'src-e', 'run-1', 3000000099, 'd', 'provider_directory_fhir:practitioner_role:src-e:a:b:c:d', "
            "ARRAY['a:b:c'], '11111111-1111-4111-8111-111111111111', '900 Collide', 'Austin', 'TX', 'TX', "
            "'78701', 'US', '2026-12-03'::timestamp), "
            "(0, 'src-e', 'run-1', 3000000099, 'c:d', 'provider_directory_fhir:practitioner_role:src-e:a:b:c:d', "
            "ARRAY['a:b'], '11111111-1111-4111-8111-111111111111', '900 Collide', 'Austin', 'TX', 'TX', "
            "'78701', 'US', '2026-12-02'::timestamp);"
        )
        c3_sql = role_sql.build_stage2_select_sql(
            fhir, {}, child_partition_ref=child_ref, bind_published_at=False
        ).replace("now() AS published_at", "'2026-12-20 00:00:00'::timestamp AS published_at")
        result_rows = await database.all(c3_sql)
        assert len(result_rows) == 1
        assert result_rows[0]._mapping["resource_id"] == "a:b:c"
        assert result_rows[0]._mapping["member_record_ids"] is None
    finally:
        await role_parallel._drop_scratch_best_effort(fhir, [scratch], drain_cleanup=True)


async def _assert_telecom_pair_non_array_edges(database) -> None:
    pair_expr = role_sql.telecom_pair_sql("sample.telecom")
    edge_rows = await database.all(
        f"SELECT sample.label, {pair_expr} AS pair_values FROM (VALUES "
        "('null_sql', NULL::json), ('empty_arr', '[]'::json), ('null_json', 'null'::json), "
        "('obj', '{}'::json), ('scalar', '123'::json)) AS sample(label, telecom);"
    )
    assert len(edge_rows) == 5
    for edge_row in edge_rows:
        assert edge_row._mapping["pair_values"] is None


@pytest.mark.asyncio
async def test_parallel_role_edge_case_parity(monkeypatch):
    """Parallel Stage 1 and Stage 2B preserve exact parity across colon, fallback, and telecom edges."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        await _seed_wave2b_edge_fixtures(database, schema_name)
        await _assert_telecom_pair_non_array_edges(database)
        source_ids = ["s:r", "s:x", "src-e", "cms-npd"]
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "0")
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_SELECTIVE_LOC_MAX_ROWS", "0")
        monkeypatch.setattr(role_parallel, "_is_parallel_role_enabled", lambda _fhir: True)
        baseline_sql = fhir._address_overlay_component_insert_sql(
            schema_name,
            "baseline_stage",
            component="practitioner_role",
            run_id=None,
            source_ids=source_ids,
        )
        await database.status(baseline_sql, source_ids=source_ids)
        await role_parallel.insert_practitioner_role_parallel(
            fhir,
            schema_name,
            "parallel_stage",
            run_id=None,
            source_ids=source_ids,
            query_param_dict={"source_ids": source_ids},
            location_key_table=None,
        )
        baseline_select = f'SELECT {COMPARE_COLUMNS_SQL} FROM "{schema_name}"."baseline_stage"'
        parallel_select = f'SELECT {COMPARE_COLUMNS_SQL} FROM "{schema_name}"."parallel_stage"'
        await _assert_except_all_zero(database, baseline_select, parallel_select)
        parallel_rows = await database.all(f"{parallel_select} ORDER BY source_record_id")
        rows_by_id = {entry._mapping["source_record_id"]: entry._mapping for entry in parallel_rows}
        assert rows_by_id["provider_directory_fhir:practitioner_role:s:r:r:loc-1"]["member_record_ids"] == [
            "provider_directory_fhir:practitioner_role:s:r:r:loc-1",
            "provider_directory_fhir:practitioner_role:s:r:r:loc-2",
        ]
        assert rows_by_id["provider_directory_fhir:practitioner_role:s:x:r:loc-1"]["member_record_ids"] is None
        assert rows_by_id["provider_directory_fhir:practitioner_role:src-e::loc:a:b"]["resource_id"] == ""
        assert rows_by_id["provider_directory_fhir:practitioner_role:src-e:r-dup:loc:a:b"]["member_record_ids"] is None
        svc_row = rows_by_id["provider_directory_fhir:practitioner_role:src-e:r-svc:loc-svc-1"]
        assert svc_row["telephone_number"] == " 512-555-0200 "
        assert svc_row["fax_number"] == " 512-555-0201 "
        assert "provider_directory_fhir:practitioner_role:src-e:r-svc:loc-svc-3" in rows_by_id
        assert not any("r-suppressed" in key or "cms-suppressed" in key for key in rows_by_id)
        await _assert_colliding_member_id_tiebreak(database, schema_name)
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0


async def _seed_explain_final_partition(database, child_ref: str) -> None:
    await database.status(
        f"INSERT INTO {child_ref} (part_id, source_id, last_seen_run_id, npi, "
        "loc_res_id, singleton_guard, role_ids, address_key, first_line, city_name, state_name, "
        "state_code, postal_code, country_code) "
        "SELECT 0, 'src-e', 'run-1', 1000000000 + (i % 100), 'loc-' || (i % 5), '', "
        "ARRAY['r-' || i, 'r-' || (i + 1)], md5((i % 100)::text)::uuid, '100 Main St', "
        "'Austin', 'TX', 'TX', '78701', 'US' FROM generate_series(1, 1000) AS i;"
    )
    await database.status(f"ANALYZE {child_ref};")


async def _explain_nodes_with_setting(database, setting_sql: str, query_sql: str) -> list[dict]:
    async with database.transaction():
        await database.status(setting_sql)
        raw_plan = await database.scalar(f"EXPLAIN (FORMAT JSON) {query_sql}")
    parsed_plan = json.loads(raw_plan) if isinstance(raw_plan, str) else raw_plan
    return _walk_plan_nodes(parsed_plan[0]["Plan"])


@pytest.mark.asyncio
async def test_parallel_role_stage_explain_plans(monkeypatch):
    """Stage 1 picks Hash Join with One-Time Filter and wrapped Stage 2B picks Incremental Sort."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        await _seed_wave2b_edge_fixtures(database, schema_name)
        scratches = [
            await role_parallel._create_partitioned_table(
                fhir,
                schema_name,
                "run-wave2b-plan",
                columns_sql=columns_sql,
                partition_count=2,
                use_separate_transactions=True,
            )
            for columns_sql in (role_sql.ROLE_SCRATCH_COLUMNS_SQL, role_sql.FINAL_SCRATCH_COLUMNS_SQL)
        ]
        role_scratch, final_scratch = scratches
        try:
            await _seed_explain_final_partition(database, final_scratch.child_refs[0])
            context_by_name = role_parallel._build_role_context(
                fhir, schema_name, "parallel_stage", run_id=None, source_ids=[], location_key_table=None
            )
            stage1_sql = role_sql.build_stage1_insert_sql(
                context_by_name,
                partition_table_ref=role_scratch.parent_ref,
                partition_count=2,
                ctid_predicate="",
            )
            assert "{{1,64}}" not in stage1_sql
            assert "{1,64}" in stage1_sql
            stage1_nodes = await _explain_nodes_with_setting(database, "SET LOCAL enable_mergejoin = off;", stage1_sql)
            assert any(node.get("Node Type") == "Hash Join" for node in stage1_nodes)
            assert all(node.get("Node Type") != "Merge Join" for node in stage1_nodes)
            assert any(node.get("One-Time Filter") for node in stage1_nodes)

            async with overlay_batch.archive_scope(fhir, schema_name):
                stage2b_sql = overlay_batch.component_insert_sql(
                    fhir,
                    context_by_name,
                    role_sql.build_stage2_select_sql(
                        fhir,
                        context_by_name,
                        child_partition_ref=final_scratch.child_refs[0],
                        bind_published_at=False,
                    ),
                )
            stage2b_nodes = await _explain_nodes_with_setting(database, "SET LOCAL enable_hashagg = off;", stage2b_sql)
            node_types = [node.get("Node Type") for node in stage2b_nodes]
            assert "Sort" in node_types
            assert "Incremental Sort" in node_types
            assert any(
                node.get("Node Type") == "Aggregate" and node.get("Strategy") == "Sorted" for node in stage2b_nodes
            )
            assert all(
                node.get("Strategy") != "Hashed" for node in stage2b_nodes if node.get("Node Type") == "Aggregate"
            )
        finally:
            await role_parallel._drop_scratch_best_effort(fhir, scratches, drain_cleanup=True)
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0
