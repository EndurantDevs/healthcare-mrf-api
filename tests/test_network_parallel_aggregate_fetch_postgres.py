# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL tests for unbounded parallel aggregate fetches and lazy binding-audit totals."""

from __future__ import annotations

import logging
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import pytest

from process import network_binding_audit_parallel as audit_parallel
from process import network_factored_membership as factored
from process import network_fhir_typed_capture as capture
from process import network_fhir_typed_mapping as typed_mapping
from process import network_geo_search_office as office_mod
from process import network_phase_transactions as phases
from process import registry_typed_source_stage as typed_stage
from process.network_compact_layout import compact_identifier
from process.registry_source_retention import RegistrySourceRetentionError


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


@pytest.mark.asyncio
async def test_fetch_parallel_helpers_use_unbounded_fetch_and_preserve_fallbacks():
    """Verify fetch_parallel_row/val use limit=0 on asyncpg and fall back cleanly on test doubles."""
    fake_conn = SimpleNamespace(
        fetchrow=AsyncMock(return_value={"total": 7}),
        fetchval=AsyncMock(return_value=11),
    )
    assert await phases.fetch_parallel_row(fake_conn, "SELECT 7 AS total") == {"total": 7}
    assert await phases.fetch_parallel_val(fake_conn, "SELECT 11") == 11
    fake_conn.fetchrow.assert_awaited_once()
    fake_conn.fetchval.assert_awaited_once()

    dsn = _test_dsn()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                await conn.execute("CREATE TEMP TABLE parallel_fetch_empty (id bigint) ON COMMIT DROP")
                assert await phases.fetch_parallel_row(conn, "SELECT id FROM parallel_fetch_empty WHERE id = 1") is None
                assert await phases.fetch_parallel_val(conn, "SELECT id FROM parallel_fetch_empty WHERE id = 1") is None
                fetched_entry = await phases.fetch_parallel_row(conn, "SELECT $1::bigint AS a, $2::text AS b", 42, "ok")
                assert dict(fetched_entry) == {"a": 42, "b": "ok"}
                assert await phases.fetch_parallel_val(conn, "SELECT $1::bigint + 1", 41) == 42

                recorded_limits: list[tuple[str, int]] = []
                original_execute = asyncpg.Connection._execute

                async def _spy_execute(self, query, args, limit, timeout, **kwargs):
                    recorded_limits.append((query, limit))
                    return await original_execute(self, query, args, limit, timeout, **kwargs)

                probe_sql = "SELECT count(*)::bigint FROM generate_series(1, 10)"
                with patch.object(asyncpg.Connection, "_execute", new=_spy_execute):
                    assert await conn.fetchval(probe_sql) == 10
                    assert await conn.fetchrow(probe_sql) == (10,)
                    assert await phases.fetch_parallel_val(conn, probe_sql) == 10
                    assert await phases.fetch_parallel_row(conn, probe_sql) == (10,)
                assert [limit for _, limit in recorded_limits] == [1, 1, 0, 0]
            finally:
                await tx.rollback()
    finally:
        await pool.close()


class _QueryRecordingConn:
    """Delegate asyncpg calls while recording executed SQL for lazy-rescan assertions."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn
        self.queries: list[str] = []

    async def execute(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.execute(query, *args)

    async def fetch(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.fetch(query, *args)

    async def fetchrow(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.fetchrow(query, *args)

    async def fetchval(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.fetchval(query, *args)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("binding_rows", "hit_rows", "expected_orphans", "expected_duplicates", "expect_rescan"),
    [
        ([], [], 0, False, False),
        (
            [("loc_miss", "npi", "1000000001"), ("loc_miss", "npi", "1000000001")],
            [],
            2,
            False,
            True,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc2", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1), ("loc2", "npi", "1000000002", 1)],
            0,
            False,
            False,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc2", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1), ("loc1", "npi", "1000000001", 1), ("loc2", "npi", "1000000002", 1)],
            0,
            True,
            False,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc_miss", "npi", "1000000002"), ("loc_miss", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1)],
            2,
            False,
            True,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc_miss", "npi", "1000000002"), ("loc_miss", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1), ("loc1", "npi", "1000000001", 1)],
            2,
            True,
            True,
        ),
    ],
)
async def test_binding_audit_lazy_target_sum_truth_table(
    binding_rows, hit_rows, expected_orphans, expected_duplicates, expect_rescan
):
    """Verify exact target_groups via CTAS tag, skipped empty index, and lazy sum(binding_rows) rescan."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"_pf_audit_truth_{uuid4().hex[:12]}"
    try:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(f"CREATE SCHEMA {schema}")
            bindings_table = f"{schema}.provider_location_binding"
            await conn.execute(
                f"CREATE UNLOGGED TABLE {bindings_table} "
                "(location_key text NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL)"
            )
            if binding_rows:
                await conn.executemany(f"INSERT INTO {bindings_table} VALUES ($1, $2, $3)", binding_rows)
            recorder = _QueryRecordingConn(conn)
            targets_table, hits_table, target_groups = await audit_parallel._create_audit_scratch_tables(
                recorder, compact_identifier(schema), bindings_table
            )
            assert target_groups == len(set(binding_rows))
            assert not any("sum(binding_rows)" in sql_text for sql_text in recorder.queries)
            if target_groups == 0:
                assert not any("CREATE UNIQUE INDEX" in sql_text for sql_text in recorder.queries)
                assert expected_orphans == 0 and not expected_duplicates and not expect_rescan
                return
            assert any("CREATE UNIQUE INDEX" in sql_text for sql_text in recorder.queries)
            if hit_rows:
                await conn.executemany(
                    f"INSERT INTO {hits_table} (location_key, entity_type, entity_id, binding_rows) "
                    "VALUES ($1, $2, $3, $4)",
                    hit_rows,
                )
            recorder.queries.clear()
            orphans, has_duplicates = await audit_parallel._aggregate_audit_hits(
                recorder, hits_table, targets_table, None, target_groups
            )
            assert (orphans, has_duplicates) == (expected_orphans, expected_duplicates)
            rescanned = any(
                f"sum(binding_rows), 0)::bigint FROM {targets_table}" in sql_text for sql_text in recorder.queries
            )
            assert rescanned is expect_rescan
        finally:
            await tx.rollback()
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_validate_office_map_bool_or_completeness_parity():
    """Verify COALESCE(bool_or(...), false) catches missing keys and accepts clean/empty maps."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"_pf_office_val_{uuid4().hex[:12]}"
    try:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(f"CREATE SCHEMA {schema}")
            staged = f"{schema}.staged"
            office_map = f"{schema}.office_map"
            await conn.execute(
                f"CREATE UNLOGGED TABLE {staged} (npi text NOT NULL, address_key text NOT NULL, location_key text NOT NULL)"
            )
            await conn.execute(
                f"CREATE UNLOGGED TABLE {office_map} ("
                "npi text NOT NULL, address_key text NOT NULL, office_key text NOT NULL, office_location_keys text[])"
            )
            await office_mod._validate_office_map(conn, office_map, staged)

            await conn.executemany(
                f"INSERT INTO {staged} VALUES ($1, $2, $3)",
                [("1000000001", "a1", "l1"), ("1000000001", "a2", "l2")],
            )
            await conn.executemany(
                f"INSERT INTO {office_map} VALUES ($1, $2, $3, $4)",
                [
                    ("1000000001", "a1", "a1", ["l1", "l2"]),
                    ("1000000001", "a2", "a1", ["l1", "l2"]),
                ],
            )
            await office_mod._validate_office_map(conn, office_map, staged)

            await conn.execute(f"INSERT INTO {staged} VALUES ('1000000001', 'a1', 'l_extra')")
            with pytest.raises(ValueError, match="completeness invariant failed"):
                await office_mod._validate_office_map(conn, office_map, staged)

            await conn.execute(f"DELETE FROM {staged} WHERE location_key = 'l_extra'")
            await conn.execute(f"UPDATE {office_map} SET office_location_keys = NULL WHERE address_key = 'a1'")
            with pytest.raises(ValueError, match="cluster symmetry invariant failed"):
                await office_mod._validate_office_map(conn, office_map, staged)
        finally:
            await tx.rollback()
    finally:
        await conn.close()


async def _create_candidate_factored_tables(connection: asyncpg.Connection, schema_name: str) -> None:
    namespace = f'"{schema_name}"'
    await connection.execute(f"CREATE SCHEMA {namespace}")
    await factored.create_factored_membership_tables(connection, namespace)
    await connection.execute(
        f"CREATE TABLE {namespace}.network_membership_suppressed("
        "network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,"
        "location_id uuid NOT NULL,evidence_id text NOT NULL)"
    )
    await connection.execute(
        f"CREATE TABLE {namespace}.network_membership_added("
        "network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,"
        "location_id uuid NOT NULL,evidence_id text NOT NULL)"
    )


async def _seed_factored_temp_stage(
    connection: asyncpg.Connection, set_entries, membership_entries, *, extra_attrs=None
):
    suffix = uuid4().hex[:12]
    membership_table = f"factored_membership_stage_{suffix}"
    sets_table = f"factored_sets_stage_{suffix}"
    await factored.create_factored_stage_tables(connection, membership_table, sets_table)
    await connection.executemany(
        f'INSERT INTO pg_temp."{sets_table}"(network_set_id,network_ids) VALUES($1,$2)',
        set_entries,
    )
    await connection.executemany(
        f'INSERT INTO pg_temp."{membership_table}"(provider_system,provider_id,location_id,network_set_id,membership_rows) '
        "VALUES($1,$2,$3,$4,$5)",
        membership_entries,
    )
    attributes_by_name = {"table_name": membership_table, "factored_sets_table": sets_table, **(extra_attrs or {})}
    return SimpleNamespace(**attributes_by_name)


@pytest.mark.asyncio
async def test_factored_direct_insert_fast_path_and_duplicate_fallback(caplog):
    """Unique stages skip GROUP BY while colliding rows fall back cleanly to GROUP BY aggregation."""
    connection = await asyncpg.connect(_test_dsn())
    schemas = [f"factored_direct_{uuid4().hex[:10]}", f"factored_duplicate_{uuid4().hex[:10]}"]
    first_location, second_location = uuid4(), uuid4()
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0)
    try:
        for schema_name in schemas:
            await _create_candidate_factored_tables(connection, schema_name)
        with caplog.at_level(logging.INFO):
            async with connection.transaction():
                unique_stage = await _seed_factored_temp_stage(
                    connection,
                    [(1, [10, 20]), (2, [30])],
                    [("npi", "1234567893", first_location, 1, 2), ("npi", "1999999984", second_location, 2, 1)],
                )
                await factored.materialize_factored_composition(
                    connection, schemas[0], unique_stage, command_stage, {"effective_rows": 3}
                )
                factored_rows = await connection.fetch(
                    f"SELECT provider_id,location_id,network_set_id,membership_rows "
                    f'FROM "{schemas[0]}".{factored.FACTORED_MEMBERSHIP_TABLE} ORDER BY provider_id'
                )
                assert [
                    (entry["provider_id"], entry["location_id"], entry["network_set_id"], entry["membership_rows"])
                    for entry in factored_rows
                ] == [("1234567893", first_location, 1, 2), ("1999999984", second_location, 2, 1)]
            assert any("label='factored_merge'" in message and "direct=1" in message for message in caplog.messages)
            assert any("label='factored_mem_pk'" in message and "direct=1" in message for message in caplog.messages)

            caplog.clear()
            async with connection.transaction():
                duplicate_stage = await _seed_factored_temp_stage(
                    connection,
                    [(1, [10, 20])],
                    [("npi", "1234567893", first_location, 1, 2), ("npi", "1234567893", first_location, 1, 4)],
                )
                await factored.materialize_factored_composition(
                    connection, schemas[1], duplicate_stage, command_stage, {"effective_rows": 6}
                )
                merged_rows = await connection.fetch(
                    f"SELECT provider_id,location_id,network_set_id,membership_rows "
                    f'FROM "{schemas[1]}".{factored.FACTORED_MEMBERSHIP_TABLE}'
                )
                assert len(merged_rows) == 1 and merged_rows[0]["membership_rows"] == 6
            assert any(
                "label='factored_mem_pk'" in message and "outcome=duplicate_fallback" in message
                for message in caplog.messages
            )
            assert any("label='factored_merge'" in message and "direct=0" in message for message in caplog.messages)
            assert not any("label='factored_merge'" in message and "direct=1" in message for message in caplog.messages)
    finally:
        for schema_name in schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_direct_insert_propagates_non_pk_violations():
    """Non-PK unique violations and check constraint violations propagate without triggering duplicate fallback."""
    connection = await asyncpg.connect(_test_dsn())
    schemas = [f"factored_other_unique_{uuid4().hex[:10]}", f"factored_check_error_{uuid4().hex[:10]}"]
    first_location, second_location = uuid4(), uuid4()
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0)
    try:
        for schema_name in schemas:
            await _create_candidate_factored_tables(connection, schema_name)
        await connection.execute(
            f'CREATE UNIQUE INDEX extra_provider_unique_idx ON "{schemas[0]}".{factored.FACTORED_MEMBERSHIP_TABLE}(provider_id)'
        )
        with pytest.raises(asyncpg.UniqueViolationError):
            async with connection.transaction():
                other_unique_stage = await _seed_factored_temp_stage(
                    connection,
                    [(1, [10]), (2, [20])],
                    [("npi", "1234567893", first_location, 1, 1), ("npi", "1234567893", second_location, 2, 1)],
                )
                await factored.materialize_factored_composition(
                    connection, schemas[0], other_unique_stage, command_stage, {"effective_rows": 2}
                )

        with pytest.raises(asyncpg.CheckViolationError):
            async with connection.transaction():
                invalid_stage = await _seed_factored_temp_stage(
                    connection,
                    [(1, [10])],
                    [("npi", "1234567893", first_location, 1, 1)],
                )
                await connection.execute(
                    f'ALTER TABLE pg_temp."{invalid_stage.table_name}" '
                    f'DROP CONSTRAINT "{invalid_stage.table_name}_membership_rows_check"'
                )
                await connection.execute(f'UPDATE pg_temp."{invalid_stage.table_name}" SET membership_rows=0')
                await factored.materialize_factored_composition(
                    connection, schemas[1], invalid_stage, command_stage, {"effective_rows": 0}
                )
    finally:
        for schema_name in schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_direct_insert_eligibility_checks():
    """Shared source_id, legacy stages, or preservation bypass direct trial and run GROUP BY directly."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        distinct_stage = SimpleNamespace(
            office_matches=SimpleNamespace(
                legacy_stages=(),
                mappings=(
                    SimpleNamespace(source_stage=SimpleNamespace(document={"origin": {"source_id": "src-a"}})),
                    SimpleNamespace(source_stage=SimpleNamespace(document={"origin": {"source_id": "src-b"}})),
                ),
            )
        )
        shared_stage = SimpleNamespace(
            office_matches=SimpleNamespace(
                legacy_stages=(),
                mappings=(
                    SimpleNamespace(source_stage=SimpleNamespace(document={"origin": {"source_id": "src-a"}})),
                    SimpleNamespace(source_stage=SimpleNamespace(document={"origin": {"source_id": "src-a"}})),
                ),
            )
        )
        missing_source_stage = SimpleNamespace(
            office_matches=SimpleNamespace(
                legacy_stages=(),
                mappings=(
                    SimpleNamespace(source_stage=SimpleNamespace(document={"origin": {"source_id": "src-a"}})),
                    SimpleNamespace(source_stage=SimpleNamespace(document={"origin": None})),
                ),
            )
        )
        preserved_stage = SimpleNamespace(network_preservation=object(), office_matches=distinct_stage.office_matches)
        direct_preservation_stage = SimpleNamespace(preservation=object(), office_matches=distinct_stage.office_matches)
        legacy_stage = SimpleNamespace(office_matches=SimpleNamespace(legacy_stages=(object(),), mappings=()))
        assert factored._can_try_direct_factored_insert(connection, distinct_stage) is True
        assert factored._can_try_direct_factored_insert(connection, shared_stage) is False
        assert factored._can_try_direct_factored_insert(connection, missing_source_stage) is False
        assert factored._can_try_direct_factored_insert(connection, preserved_stage) is False
        assert factored._can_try_direct_factored_insert(connection, direct_preservation_stage) is False
        assert factored._can_try_direct_factored_insert(connection, legacy_stage) is False
        assert factored._can_try_direct_factored_insert(SimpleNamespace(), distinct_stage) is False
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_fused_factored_retention_verification_accepts_valid_and_rejects_bad_divisibility():
    """Fused factored retention verification accepts valid sets and rejects bad divisibility."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = f"factored_verify_{uuid4().hex[:10]}"
    location_id = uuid4()
    copy_target = SimpleNamespace(schema_name=schema_name)
    candidate_by_field = {"state": "sealed"}
    receipt_by_field = {"effective_rows": 4, "suppressed_source_rows": 0, "add_rows": 0}
    try:
        await _create_candidate_factored_tables(connection, schema_name)
        async with connection.transaction():
            await connection.execute(
                f'INSERT INTO "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} VALUES (1, ARRAY[10,20])'
            )
            await connection.execute(
                f"INSERT INTO \"{schema_name}\".{factored.FACTORED_MEMBERSHIP_TABLE} VALUES ('npi','1234567893',$1,1,4)",
                location_id,
            )
            await connection.execute(
                f'ALTER TABLE "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} ADD PRIMARY KEY (network_set_id)'
            )
            await factored.verify_factored_retention_rows(connection, copy_target, candidate_by_field, receipt_by_field)
            await connection.execute(
                f'UPDATE "{schema_name}".{factored.FACTORED_MEMBERSHIP_TABLE} SET membership_rows=3'
            )
            with pytest.raises(RegistrySourceRetentionError, match="retention_accounting_invalid"):
                await factored.verify_factored_retention_rows(
                    connection, copy_target, candidate_by_field, {**receipt_by_field, "effective_rows": 3}
                )
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_retention_verification_pkless_and_composite_pk_fallback():
    """PK-less and composite-PK set tables avoid double counting and reject invalid duplicates."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = f"factored_pkless_{uuid4().hex[:10]}"
    location_id = uuid4()
    copy_target = SimpleNamespace(schema_name=schema_name)
    candidate_by_field = {"state": "sealed"}
    receipt_by_field = {"effective_rows": 4, "suppressed_source_rows": 0, "add_rows": 0}
    try:
        await _create_candidate_factored_tables(connection, schema_name)
        async with connection.transaction():
            await connection.execute(
                f'INSERT INTO "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} VALUES (1, ARRAY[10,20]), (1, ARRAY[30,40])'
            )
            await connection.execute(
                f"INSERT INTO \"{schema_name}\".{factored.FACTORED_MEMBERSHIP_TABLE} VALUES ('npi','1234567893',$1,1,4)",
                location_id,
            )
            await factored.verify_factored_retention_rows(connection, copy_target, candidate_by_field, receipt_by_field)
            with pytest.raises(RegistrySourceRetentionError, match="retention_accounting_invalid"):
                await factored.verify_factored_retention_rows(
                    connection, copy_target, candidate_by_field, {**receipt_by_field, "effective_rows": 8}
                )
            await connection.execute(
                f'ALTER TABLE "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} '
                "ADD COLUMN variant_id integer NOT NULL DEFAULT 1"
            )
            await connection.execute(
                f'UPDATE "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} '
                "SET variant_id=2 WHERE network_ids=ARRAY[30,40]"
            )
            await connection.execute(
                f'ALTER TABLE "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} '
                "ADD PRIMARY KEY (network_set_id, variant_id)"
            )
            await factored.verify_factored_retention_rows(connection, copy_target, candidate_by_field, receipt_by_field)
            with pytest.raises(RegistrySourceRetentionError, match="retention_accounting_invalid"):
                await factored.verify_factored_retention_rows(
                    connection, copy_target, candidate_by_field, {**receipt_by_field, "effective_rows": 8}
                )
            await connection.execute(
                f'INSERT INTO "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} VALUES (1, ARRAY[10,20,30], 3)'
            )
            with pytest.raises(RegistrySourceRetentionError, match="retention_accounting_invalid"):
                await factored.verify_factored_retention_rows(
                    connection, copy_target, candidate_by_field, receipt_by_field
                )
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_unindexed_temp_provider_only_distinct_and_cached_count():
    """Temporary provider_only omits PK, deduplicates via SELECT DISTINCT, and returns exact counts."""
    assert "PRIMARY KEY" not in typed_mapping._MAPPING_DDL["provider_only"]
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            await connection.execute(
                "CREATE TEMP TABLE provider_only_roles_sample("
                "provider_id text,is_affiliation boolean,resource_id text,network_source_key text)"
            )
            await connection.execute(
                "INSERT INTO pg_temp.provider_only_roles_sample VALUES "
                "('1234567893',false,'r-1','k-1'),('1234567893',false,'r-1','k-1'),('1999999984',true,'r-2','k-1')"
            )
            await connection.execute(
                "CREATE TEMP TABLE provider_only_bindings_sample(source_key text,source_generation text,network_id integer)"
            )
            await connection.execute(
                "INSERT INTO pg_temp.provider_only_bindings_sample VALUES ('k-1','gen-1',10),('k-1','gen-1',10)"
            )
            table_names = await typed_mapping.create_typed_mapping_tables(connection, lookup_companions=False)
            source_stage = SimpleNamespace(
                names={"provider_only_roles": "provider_only_roles_sample"},
                relation=lambda kind: "pg_temp.provider_only_roles_sample",
            )
            selected_mapping = typed_mapping.TypedGraphMapping(source_stage, table_names, {})
            prepared_bindings = typed_mapping._PreparedBindingRows("pg_temp.provider_only_bindings_sample", 2)
            inserted_rows = await typed_mapping._map_provider_rows(
                connection, source_stage, selected_mapping, prepared_bindings, ("gen-1",)
            )
            assert inserted_rows == 2
            assert await connection.fetchval("SELECT count(*) FROM " + selected_mapping.relation("provider_only")) == 2
            has_primary_key = await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=to_regclass($1) AND contype='p')",
                selected_mapping.relation("provider_only"),
            )
            assert has_primary_key is False

            await connection.execute("TRUNCATE pg_temp.provider_only_roles_sample")
            assert (
                await typed_mapping._map_provider_rows(
                    connection, source_stage, selected_mapping, prepared_bindings, ("gen-1",)
                )
                == 0
            )
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_typed_capture_content_rows_uses_unbounded_parallel_fetch():
    """_content_rows uses fetch_parallel_row with limit=0 on asyncpg connections."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            await connection.execute(
                "CREATE TEMP TABLE capture_cells_sample(id int); INSERT INTO pg_temp.capture_cells_sample VALUES (1),(2);"
            )
            await connection.execute(
                "CREATE TEMP TABLE capture_roles_sample(id int); INSERT INTO pg_temp.capture_roles_sample VALUES (3);"
            )
            capture_stage = SimpleNamespace(
                names={"cells": "capture_cells_sample", "roles": "capture_roles_sample"},
                relation=lambda kind: (
                    "pg_temp.capture_cells_sample" if kind == "cells" else "pg_temp.capture_roles_sample"
                ),
            )
            recorded_limits: list[tuple[str, int]] = []
            original_execute = asyncpg.Connection._execute

            async def _spy_execute(self, query, args, limit, timeout, **kwargs):
                recorded_limits.append((query, limit))
                return await original_execute(self, query, args, limit, timeout, **kwargs)

            with patch.object(asyncpg.Connection, "_execute", new=_spy_execute):
                row_counts = await capture._content_rows(connection, capture_stage)
            assert row_counts == {"cells": 2, "roles": 1}
            count_limits = [limit for query, limit in recorded_limits if "count(*)" in query]
            assert count_limits == [0]
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_typed_recipe_stage_reuses_cached_provider_only_rows():
    """_typed_recipe_stage reuses cached provider_only_rows and falls back to SQL count when unset."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            await connection.execute(
                "CREATE TEMP TABLE provider_only_fallback_sample(id int); "
                "INSERT INTO pg_temp.provider_only_fallback_sample VALUES (1),(2);"
            )
            metadata = {
                "office_policy": "p",
                "canonicalizer_version": 2,
                "approved_revision": 1,
                "approved_generation_sha256": "a" * 64,
                "address_source": {},
            }
            cached_mapping = SimpleNamespace(
                metadata=metadata,
                provider_only_rows=7,
                relation=lambda _kind: (_ for _ in ()).throw(AssertionError("should not rescan provider_only")),
            )
            fake_recipe = SimpleNamespace(source_pin=SimpleNamespace(generation_id="g1"))
            fake_approved = SimpleNamespace(generation_id="a" * 64)
            contribution_by_key = {"counters": {"mapped_pair_rows": 5, "strict_pair_rows": 5}}
            cached_stage = await typed_stage._typed_recipe_stage(
                connection,
                (fake_recipe,),
                fake_approved,
                "tbl",
                "b" * 64,
                ((cached_mapping,), (contribution_by_key,), ({},), ("c" * 64,)),
                SimpleNamespace(table_name="m"),
            )
            assert cached_stage.provider_only_rows == 7

            uncached_mapping = SimpleNamespace(
                metadata=metadata,
                provider_only_rows=None,
                relation=lambda _kind: "pg_temp.provider_only_fallback_sample",
            )
            fallback_stage = await typed_stage._typed_recipe_stage(
                connection,
                (fake_recipe,),
                fake_approved,
                "tbl",
                "b" * 64,
                ((uncached_mapping,), (contribution_by_key,), ({},), ("c" * 64,)),
                SimpleNamespace(table_name="m"),
            )
            assert fallback_stage.provider_only_rows == 2
    finally:
        await connection.close()
