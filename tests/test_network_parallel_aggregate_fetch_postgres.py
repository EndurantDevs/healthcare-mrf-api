# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL tests for unbounded parallel aggregate fetches and lazy binding-audit totals."""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_binding_audit_parallel as audit_parallel
from process import network_factored_composition_parallel as factored_parallel
from process import network_factored_membership as factored
from process import network_fhir_typed_capture as capture
from process import network_fhir_typed_mapping as typed_mapping
from process import network_geo_search_office as office_mod
from process import network_phase_transactions as phases
from process import network_provider_only_projection as po_projection
from process import registry_typed_source_stage as typed_stage
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_compact_layout import compact_identifier
from process.network_membership_copy import MembershipCopyTarget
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


@asynccontextmanager
async def _asyncpg_pool_factory(*, max_workers: int):
    pool = await asyncpg.create_pool(_test_dsn(), min_size=1, max_size=max_workers)
    try:
        yield pool
    finally:
        await pool.close()


async def _catalog_snapshot_for_tables(connection: asyncpg.Connection, schema_name: str):
    entries = await connection.fetch(
        """SELECT c.relname, c.reloptions, c.relowner, c.relacl::text AS relacl,
             c.relpersistence::text AS relpersistence, c.reltablespace, c.relreplident::text AS relreplident,
             (SELECT jsonb_agg(jsonb_build_object(
                 'att', a.attname, 'type', format_type(a.atttypid, a.atttypmod),
                 'nn', a.attnotnull, 'coll', coll.collname) ORDER BY a.attnum)
              FROM pg_attribute a LEFT JOIN pg_collation coll ON coll.oid=a.attcollation
              WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped) AS cols,
             (SELECT jsonb_agg(jsonb_build_object(
                 'name', con.conname, 'type', con.contype, 'def', pg_get_constraintdef(con.oid)) ORDER BY con.conname)
              FROM pg_constraint con WHERE con.conrelid=c.oid) AS cons,
             (SELECT jsonb_agg(jsonb_build_object(
                 'name', ic.relname, 'def', replace(pg_get_indexdef(i.indexrelid), $1, '<SCHEMA>')) ORDER BY ic.relname)
              FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid WHERE i.indrelid=c.oid) AS idxs
           FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname=$1 AND c.relkind='r'
           ORDER BY c.relname""",
        schema_name,
    )
    return [dict(entry) for entry in entries]


async def _three_table_row_snapshot(connection: asyncpg.Connection, schema_name: str) -> dict[str, list[tuple]]:
    return {
        "sets": [
            tuple(entry)
            for entry in await connection.fetch(
                f'SELECT network_set_id, network_ids FROM "{schema_name}".{factored.FACTORED_SET_DICT_TABLE} ORDER BY 1'
            )
        ],
        "memberships": [
            tuple(entry)
            for entry in await connection.fetch(
                f"SELECT provider_system, provider_id, location_id, network_set_id, membership_rows "
                f'FROM "{schema_name}".{factored.FACTORED_MEMBERSHIP_TABLE} ORDER BY 1,2,3,4'
            )
        ],
        "provider_only": [
            tuple(entry)
            for entry in await connection.fetch(
                f"SELECT network_id, provider_system, provider_id, evidence_id "
                f'FROM "{schema_name}".{po_projection.TABLE_NAME} ORDER BY 1,2,3,4'
            )
        ],
    }


async def _is_advisory_lock_free(lock_key: str) -> bool:
    probe_conn = await asyncpg.connect(_test_dsn())
    try:
        acquired = await probe_conn.fetchval(
            "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
        )
        if acquired:
            await probe_conn.fetchval(
                "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", lock_key
            )
        return bool(acquired)
    finally:
        await probe_conn.close()


async def _seed_control_candidate_for_prebuild(
    connection: asyncpg.Connection, control_schema: str, *, approved_generation: str
):
    candidate_uuid = uuid4()
    dataset_uuid = uuid4()
    schema_uuid = uuid4()
    producer_uuid = uuid4()
    candidate_schema = f"network_candidate_{candidate_uuid.hex}"
    await connection.execute(f'CREATE SCHEMA IF NOT EXISTS "{control_schema}"')
    await connection.execute(
        f'CREATE TABLE IF NOT EXISTS "{control_schema}".network_membership_candidate ('
        "candidate_id uuid PRIMARY KEY, dataset_id uuid NOT NULL, schema_id uuid NOT NULL, "
        "producer_id uuid NOT NULL, schema_name text NOT NULL, state text NOT NULL, "
        "accepted_rows bigint NOT NULL DEFAULT 0, approved_custom_revision integer NOT NULL, "
        "source_generations jsonb NOT NULL)"
    )
    await connection.execute(
        f"INSERT INTO \"{control_schema}\".network_membership_candidate VALUES ($1,$2,$3,$4,$5,'open',0,1,$6::jsonb)",
        candidate_uuid,
        dataset_uuid,
        schema_uuid,
        producer_uuid,
        candidate_schema,
        f'{{"custom_membership": "{approved_generation}"}}',
    )
    await _create_candidate_factored_tables(connection, candidate_schema)
    return MembershipCopyTarget(
        str(dataset_uuid), str(schema_uuid), str(producer_uuid), str(candidate_uuid), candidate_schema
    )


async def _seed_parallel_composition_stage(
    connection: asyncpg.Connection, set_entries, membership_entries, provider_only_groups
):
    po_mappings = []
    for index, provider_rows in enumerate(provider_only_groups):
        table_name = f"typed_po_src_{index}_{uuid4().hex[:8]}"
        await connection.execute(
            f'CREATE TEMP TABLE "{table_name}"('
            "network_id integer NOT NULL, provider_system text NOT NULL, "
            "provider_id text NOT NULL, evidence_id text NOT NULL)"
        )
        await connection.executemany(f'INSERT INTO pg_temp."{table_name}" VALUES($1,$2,$3,$4)', provider_rows)
        po_mappings.append(
            SimpleNamespace(
                source_stage=SimpleNamespace(document={"origin": {"source_id": f"src-{index}"}}),
                relation=lambda _kind, rel=f'pg_temp."{table_name}"': rel,
            )
        )
    office_matches = SimpleNamespace(
        legacy_stages=(),
        mappings=tuple(po_mappings),
        address_source=object(),
        require_ready=lambda _address_source, _approved: None,
    )
    return await _seed_factored_temp_stage(
        connection,
        set_entries,
        membership_entries,
        extra_attrs={
            "office_matches": office_matches,
            "native_provider_stages": (),
            "generation_sha256": "f" * 64,
            "membership_rows": sum(entry[4] for entry in membership_entries),
        },
    )


def _preflight_fixture(stage, approved) -> factored_parallel._PreflightContext:
    return factored_parallel._PreflightContext(
        recipes=(),
        approved=approved,
        inventory_recipes_sha256="d" * 64,
        inventory_entries_sha256="e" * 64,
        source_generation_sha256=stage.generation_sha256,
        stage_identity=factored_parallel._source_stage_identity(stage),
    )


async def _run_prebuild_and_adopt(
    connection: asyncpg.Connection, copy_target, control_schema: str, stage, approved, receipt_by_field
):
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    preflight = _preflight_fixture(stage, approved)
    receipt_by_key = {"source_generation_sha256": stage.generation_sha256, **receipt_by_field}
    with (
        patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
        patch.object(factored_parallel, "_preflight_scratch_context", AsyncMock(return_value=preflight)),
    ):
        prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
            connection, copy_target, control_schema, stage, command_stage
        )
    assert prebuilt is not None
    try:
        async with connection.transaction(isolation="repeatable_read"):
            assert (
                await factored_parallel.has_adopted_prebuilt_factored_composition(
                    connection, copy_target, prebuilt, stage, command_stage, receipt_by_key
                )
                is True
            )
            await po_projection.adopt_prebuilt_provider_only(
                connection, copy_target, approved, prebuilt.schema_name, control_schema=control_schema
            )
    finally:
        await factored_parallel.cleanup_factored_build_scratch(
            connection, prebuilt.schema_name, prebuilt.lock_key, candidate_lock_key=prebuilt.candidate_lock_key
        )
    return prebuilt


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_adoption_and_catalog_parity():
    """Isolated scratch prebuild + SET SCHEMA adoption matches serial catalog, ACLs, and rows bit-for-bit."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema = f"fpar_ctrl_{uuid4().hex[:10]}"
    approved_gen = "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    first_location, second_location = uuid4(), uuid4()
    receipt_by_field = {"effective_rows": 3}
    created_schemas = [control_schema]
    try:
        serial_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        parallel_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.extend((serial_target.schema_name, parallel_target.schema_name))
        stage = await _seed_parallel_composition_stage(
            connection,
            [(1, [10, 20]), (2, [30])],
            [("npi", "1234567893", first_location, 1, 2), ("npi", "1999999984", second_location, 2, 1)],
            [[(10, "npi", "1234567893", "1" * 64)], [(30, "npi", "1999999984", "2" * 64)]],
        )
        async with connection.transaction():
            await factored.materialize_factored_composition(
                connection,
                serial_target.schema_name,
                stage,
                SimpleNamespace(add_rows=0, remove_rows=0),
                receipt_by_field,
            )
            await po_projection._prepare_direct_typed_provider_only(
                connection, serial_target, (), stage, approved, control_schema
            )
        prebuilt = await _run_prebuild_and_adopt(
            connection, parallel_target, control_schema, stage, approved, receipt_by_field
        )
        assert await _catalog_snapshot_for_tables(
            connection, parallel_target.schema_name
        ) == await _catalog_snapshot_for_tables(connection, serial_target.schema_name)
        assert await _three_table_row_snapshot(
            connection, parallel_target.schema_name
        ) == await _three_table_row_snapshot(connection, serial_target.schema_name)
        assert (
            await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", prebuilt.schema_name
            )
            is False
        )
        assert await _is_advisory_lock_free(prebuilt.lock_key) is True
        assert await _is_advisory_lock_free(prebuilt.candidate_lock_key) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


async def _assert_adopted_provider_c_index(connection, schema_name: str, *, is_c_db: bool) -> None:
    """Verify provider_c_set_idx absence on C/POSIX DBs and packed presence on non-C DBs."""
    from process.network_factored_membership import FACTORED_MEMBERSHIP_TABLE

    index_rows = await connection.fetch(
        "SELECT c.relname AS indexname, c.reloptions "
        "FROM pg_catalog.pg_index i "
        "JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1",
        schema_name,
    )
    opts_by_name = {entry["indexname"]: set(entry["reloptions"] or ()) for entry in index_rows}
    c_idx = f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx"
    assert (c_idx in opts_by_name) is (not is_c_db)
    if not is_c_db:
        assert "fillfactor=100" in opts_by_name[c_idx]


@pytest.mark.parametrize("is_c_db", [True, False])
@pytest.mark.asyncio
async def test_factored_parallel_prebuild_duplicate_fallback_and_provider_only_distinct(
    monkeypatch, caplog, is_c_db: bool
):
    """Concurrent factored PK 23505 fallback and provider-only DISTINCT fallback recover across C and non-C DBs."""
    from process import network_factored_composition_parallel as parallel_mod

    async def _has_c_default(_conn) -> bool:
        return is_c_db

    monkeypatch.setattr(parallel_mod, "has_c_default_database_collation", _has_c_default)
    connection = await asyncpg.connect(_test_dsn())
    control_schema = f"fdup_ctrl_{uuid4().hex[:10]}"
    approved_gen = "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    location_id = uuid4()
    duplicate_evidence = "3" * 64
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection,
            [(1, [10, 20])],
            [("npi", "1234567893", location_id, 1, 2), ("npi", "1234567893", location_id, 1, 4)],
            [[(10, "npi", "1234567893", duplicate_evidence)], [(10, "npi", "1234567893", duplicate_evidence)]],
        )
        with caplog.at_level(logging.INFO):
            await _run_prebuild_and_adopt(
                connection, copy_target, control_schema, stage, approved, {"effective_rows": 6}
            )
        rows_by_table = await _three_table_row_snapshot(connection, copy_target.schema_name)
        assert rows_by_table["memberships"] == [("npi", "1234567893", location_id, 1, 6)]
        assert rows_by_table["provider_only"] == [(10, "npi", "1234567893", duplicate_evidence)]
        assert any(
            "label='factored_mem_pk'" in message and "outcome=duplicate_fallback" in message
            for message in caplog.messages
        )
        assert any(
            "label='provider_only_pk'" in message and "outcome=duplicate_fallback" in message
            for message in caplog.messages
        )
        await _assert_adopted_provider_c_index(connection, copy_target.schema_name, is_c_db=is_c_db)
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_adoption_rollback_leaves_candidate_untouched():
    """Rollback after moving all three tables restores candidate state and cleans up scratch and locks."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved_gen = f"frol_ctrl_{uuid4().hex[:10]}", "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection, [(1, [10, 20])], [("npi", "1234567893", uuid4(), 1, 2)], [[(10, "npi", "1234567893", "4" * 64)]]
        )
        with (
            patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
            patch.object(
                factored_parallel,
                "_preflight_scratch_context",
                AsyncMock(return_value=_preflight_fixture(stage, approved)),
            ),
        ):
            prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
                connection, copy_target, control_schema, stage, command_stage
            )
        assert prebuilt is not None
        receipt_by_key = {"effective_rows": 2, "source_generation_sha256": stage.generation_sha256}
        with pytest.raises(RuntimeError, match="forced_adoption_abort"):
            try:
                async with connection.transaction(isolation="repeatable_read"):
                    await factored_parallel.has_adopted_prebuilt_factored_composition(
                        connection, copy_target, prebuilt, stage, command_stage, receipt_by_key
                    )
                    await po_projection.adopt_prebuilt_provider_only(
                        connection, copy_target, approved, prebuilt.schema_name, control_schema=control_schema
                    )
                    raise RuntimeError("forced_adoption_abort")
            finally:
                await factored_parallel.cleanup_factored_build_scratch(
                    connection, prebuilt.schema_name, prebuilt.lock_key, candidate_lock_key=prebuilt.candidate_lock_key
                )
        for table_name in (factored.FACTORED_MEMBERSHIP_TABLE, factored.FACTORED_SET_DICT_TABLE):
            assert await connection.fetchval(f'SELECT count(*) FROM "{copy_target.schema_name}".{table_name}') == 0
        assert await connection.fetchval(
            "SELECT to_regclass($1) IS NULL", po_projection._relation(copy_target.schema_name)
        )
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", prebuilt.schema_name
        )
        assert await _is_advisory_lock_free(prebuilt.candidate_lock_key) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_cancellation_drains_workers_and_cleans_scratch():
    """Real task cancellation during overlapped prebuild removes scratch and releases session advisory locks."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema = f"fcan_ctrl_{uuid4().hex[:10]}"
    approved_gen = "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0)
    created_schemas = [control_schema]
    captured_schemas: list[str] = []
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection,
            [(1, [10, 20])],
            [("npi", "1234567893", uuid4(), 1, 2)],
            [[(10, "npi", "1234567893", "5" * 64)]],
        )
        preflight = _preflight_fixture(stage, approved)
        entered_provider_only = asyncio.Event()

        async def _blocking_provider_only(_connection, plan):
            captured_schemas.append(plan.scratch_schema)
            entered_provider_only.set()
            await asyncio.Future()

        with (
            patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
            patch.object(factored_parallel, "_preflight_scratch_context", AsyncMock(return_value=preflight)),
            patch.object(po_projection, "prepare_scratch_typed_provider_only", new=_blocking_provider_only),
        ):
            prebuild_task = asyncio.create_task(
                factored_parallel.prebuild_factored_composition_scratch(
                    connection, copy_target, control_schema, stage, command_stage
                )
            )
            await entered_provider_only.wait()
            prebuild_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await prebuild_task
        assert len(captured_schemas) == 1
        assert (
            await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", captured_schemas[0]
            )
            is False
        )
        assert await _is_advisory_lock_free(factored_parallel._CANDIDATE_LOCK_PREFIX + copy_target.candidate_id) is True
        assert await _is_advisory_lock_free(factored_parallel._SCRATCH_LOCK_PREFIX + captured_schemas[0]) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_fatal_worker_error_unwraps_and_cancels_provider_only():
    """Fatal non-duplicate index error raises the bare Postgres error, cancels provider_only, and cleans scratch."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved_gen = f"ferr_ctrl_{uuid4().hex[:10]}", "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    created_schemas, captured_schemas = [control_schema], []
    provider_cancelled = asyncio.Event()
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection, [(1, [10, 20])], [("npi", "1234567893", uuid4(), 1, 2)], [[(10, "npi", "1234567893", "6" * 64)]]
        )

        async def _blocking_provider_only(_connection, plan):
            captured_schemas.append(plan.scratch_schema)
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                provider_cancelled.set()
                raise

        async def _failing_index_job(_worker_conn, _job, **_kwargs):
            raise asyncpg.DataError("synthetic_index_data_error")

        with (
            patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
            patch.object(
                factored_parallel,
                "_preflight_scratch_context",
                AsyncMock(return_value=_preflight_fixture(stage, approved)),
            ),
            patch.object(po_projection, "prepare_scratch_typed_provider_only", new=_blocking_provider_only),
            patch.object(factored_parallel, "_execute_index_job", new=_failing_index_job),
            pytest.raises(asyncpg.DataError, match="synthetic_index_data_error"),
        ):
            await factored_parallel.prebuild_factored_composition_scratch(
                connection, copy_target, control_schema, stage, command_stage
            )
        assert provider_cancelled.is_set()
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", captured_schemas[0]
        )
        assert await _is_advisory_lock_free(factored_parallel._CANDIDATE_LOCK_PREFIX + copy_target.candidate_id) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@asynccontextmanager
async def _patched_large_inventory_preflight(stage, approved, large_root):
    retention_by_key = {
        "revision": 3,
        "effective_rows": 2,
        "source_rows": 2,
        "source_generation_sha256": stage.generation_sha256,
    }
    with (
        patch.object(typed_stage, "is_typed_source_stage", return_value=True),
        patch("process.registry_source_retention.verify_registry_source_retention", return_value=retention_by_key),
        patch("process.registry_source_inventory_store._registered_inventory_entries", AsyncMock(return_value=("e",))),
        patch(
            "process.registry_source_contribution_store._inventory_source_metadata",
            return_value=(large_root, tuple(object() for _ in range(101)), ()),
        ),
        patch(
            "process.network_approved_membership_source.pin_retained_approved_membership_source",
            AsyncMock(return_value=approved),
        ),
    ):
        yield


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_real_preflight_101_recipes_and_lock_contention():
    """Real preflight handles >100-recipe inventories via SourceInventoryRoot and skips on candidate lock contention."""
    from process.registry_source_inventory_contract import SourceInventoryRoot

    connection, locker = await asyncpg.connect(_test_dsn()), await asyncpg.connect(_test_dsn())
    control_schema, approved_gen = f"fpre_ctrl_{uuid4().hex[:10]}", "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    large_root = SourceInventoryRoot(1, 101, 101, 101, 1024, 512, "b" * 64, "c" * 64)
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection, [(1, [10, 20])], [("npi", "1234567893", uuid4(), 1, 2)], [[(10, "npi", "1234567893", "7" * 64)]]
        )
        async with _patched_large_inventory_preflight(stage, approved, large_root):
            preflight = await factored_parallel._preflight_scratch_context(
                connection, copy_target, control_schema, stage, command_stage
            )
            assert preflight is not None
            assert (preflight.inventory_recipes_sha256, preflight.inventory_entries_sha256) == (
                large_root.recipes_sha256,
                large_root.entries_sha256,
            )
            cand_key = factored_parallel._CANDIDATE_LOCK_PREFIX + copy_target.candidate_id
            assert await locker.fetchval(
                "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", cand_key
            )
            with patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory):
                assert (
                    await factored_parallel.prebuild_factored_composition_scratch(
                        connection, copy_target, control_schema, stage, command_stage
                    )
                    is None
                )
            await locker.fetchval("SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", cand_key)
    finally:
        await locker.close()
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_provider_only_drift_falls_back_to_serial():
    """Inventory or approval drift between preflight and final transaction falls back to serial provider_only."""
    from process import registry_candidate_composition as composition
    from process.registry_source_inventory_contract import SourceInventoryRoot

    connection = await asyncpg.connect(_test_dsn())
    control_schema = f"fdrf_ctrl_{uuid4().hex[:10]}"
    approved_gen = "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    large_root = SourceInventoryRoot(1, 101, 101, 101, 1024, 512, "b" * 64, "c" * 64)
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection, [(1, [10, 20])], [("npi", "1234567893", uuid4(), 1, 2)], [[(10, "npi", "1234567893", "8" * 64)]]
        )
        stale_prebuilt = factored_parallel.PrebuiltFactoredComposition(
            "scratch_unused",
            "lock_k",
            "cand_k",
            copy_target.candidate_id,
            copy_target.schema_name,
            1,
            approved_gen,
            "0" * 64,
            large_root.entries_sha256,
            stage.generation_sha256,
            factored_parallel._source_stage_identity(stage),
        )
        fallback_mock = AsyncMock()
        with (
            patch(
                "process.registry_source_contribution_store._inventory_source_metadata",
                return_value=(large_root, tuple(object() for _ in range(101)), ()),
            ),
            patch(
                "process.network_approved_membership_source.pin_retained_approved_membership_source",
                AsyncMock(return_value=approved),
            ),
            patch.object(po_projection, "prepare_provider_only_projection", fallback_mock),
        ):
            await composition._prepare_provider_only_rows(
                connection,
                copy_target,
                {"approved_custom_revision": 1},
                ("entry",),
                stage,
                control_schema,
                prebuilt=stale_prebuilt,
            )
        fallback_mock.assert_awaited_once()
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_build_scratch_orphan_sweeper_and_safety_guards():
    """Orphan sweeper drops marked abandoned scratch schemas and skips locked, unmarked, or unfamiliar schemas."""
    connection = await asyncpg.connect(_test_dsn())
    locker = await asyncpg.connect(_test_dsn())
    orphan_schema = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    locked_schema = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    unmarked_schema = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    unknown_schema = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    locked_key = factored_parallel._SCRATCH_LOCK_PREFIX + locked_schema
    try:
        for schema_name in (orphan_schema, locked_schema, unmarked_schema, unknown_schema):
            await connection.execute(f'CREATE SCHEMA "{schema_name}"')
            await factored.create_factored_membership_tables(connection, f'"{schema_name}"')
            if schema_name != unmarked_schema:
                await connection.execute(
                    f'CREATE TABLE "{schema_name}".{factored_parallel._SCRATCH_MARKER_TABLE}(candidate_id uuid NOT NULL)'
                )
        await connection.execute(f'CREATE TABLE "{unknown_schema}".unexpected_user_table(id int)')
        assert (
            await locker.fetchval(
                "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", locked_key
            )
            is True
        )
        await factored_parallel.sweep_orphaned_factored_build_schemas(connection)
        remaining_by_name = {
            schema_name: bool(
                await connection.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", schema_name
                )
            )
            for schema_name in (orphan_schema, locked_schema, unmarked_schema, unknown_schema)
        }
        assert remaining_by_name == {
            orphan_schema: False,
            locked_schema: True,
            unmarked_schema: True,
            unknown_schema: True,
        }
    finally:
        await locker.fetchval("SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", locked_key)
        await locker.close()
        for schema_name in (orphan_schema, locked_schema, unmarked_schema, unknown_schema):
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_duplicate_fallback_cancels_midquery_sibling():
    """23505 on factored_mem_pk recovers cleanly even when a sibling worker is mid-query on a live connection."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved_gen = f"fmid_ctrl_{uuid4().hex[:10]}", "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    location_id = uuid4()
    created_schemas = [control_schema]
    sibling_started = asyncio.Event()
    original_exec = factored_parallel._execute_index_job
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection,
            [(1, [10, 20])],
            [("npi", "1234567893", location_id, 1, 2), ("npi", "1234567893", location_id, 1, 4)],
            [[(10, "npi", "1234567893", "9" * 64)]],
        )

        async def _barrier_exec(worker_conn, job, **kwargs):
            if job.name == "factored_mem_set_idx" and kwargs.get("should_allow_mem_pk_duplicate"):
                sibling_started.set()
                await worker_conn.execute("SELECT pg_sleep(10)")
            if job.is_mem_pk and kwargs.get("should_allow_mem_pk_duplicate"):
                await sibling_started.wait()
            return await original_exec(worker_conn, job, **kwargs)

        with patch.object(factored_parallel, "_execute_index_job", new=_barrier_exec):
            await _run_prebuild_and_adopt(
                connection, copy_target, control_schema, stage, approved, {"effective_rows": 6}
            )
        rows_by_table = await _three_table_row_snapshot(connection, copy_target.schema_name)
        assert rows_by_table["memberships"] == [("npi", "1234567893", location_id, 1, 6)]
        assert rows_by_table["sets"] == [(1, [10, 20])]
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_cleanup_recovers_aborted_transaction_and_unlocks():
    """Cleanup rolls back an aborted coordinator transaction before dropping scratch and unlocking advisory locks."""
    connection = await asyncpg.connect(_test_dsn())
    scratch_schema = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    lock_key = factored_parallel._SCRATCH_LOCK_PREFIX + scratch_schema
    cand_key = factored_parallel._CANDIDATE_LOCK_PREFIX + str(uuid4())
    try:
        assert await factored_parallel._has_acquired_advisory_lock(connection, cand_key) is True
        assert await factored_parallel._has_acquired_advisory_lock(connection, lock_key) is True
        await connection.execute(f'CREATE SCHEMA "{scratch_schema}"')
        await connection.execute(
            f'CREATE TABLE "{scratch_schema}".{factored_parallel._SCRATCH_MARKER_TABLE}(candidate_id uuid NOT NULL)'
        )
        await connection.execute("BEGIN")
        with pytest.raises(asyncpg.DivisionByZeroError):
            await connection.execute("SELECT 1 / 0")
        assert connection.is_in_transaction()
        await factored_parallel.cleanup_factored_build_scratch(
            connection, scratch_schema, lock_key, candidate_lock_key=cand_key
        )
        assert not connection.is_in_transaction()
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", scratch_schema
        )
        assert await _is_advisory_lock_free(lock_key) is True
        assert await _is_advisory_lock_free(cand_key) is True
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{scratch_schema}" CASCADE')
        await connection.close()


async def _create_full_control_tables(connection: asyncpg.Connection, control_schema: str) -> None:
    await connection.execute(f'CREATE SCHEMA "{control_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_candidate(
          candidate_id uuid PRIMARY KEY,dataset_id uuid NOT NULL,schema_id uuid NOT NULL,
          producer_id uuid NOT NULL,schema_name text NOT NULL,schema_revision integer NOT NULL DEFAULT 1,
          source_generations jsonb NOT NULL,approved_custom_revision bigint NOT NULL,expected_head bigint NOT NULL,
          expected_rows bigint NOT NULL,accepted_rows bigint NOT NULL DEFAULT 0,
          state text NOT NULL DEFAULT 'open',index_ready boolean NOT NULL DEFAULT false,
          source_recipes_json jsonb NOT NULL DEFAULT '[]'::jsonb,
          validation_json jsonb NOT NULL DEFAULT '{{}}'::jsonb)"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_batch(
          candidate_id uuid NOT NULL,batch_id uuid NOT NULL,row_count bigint NOT NULL,
          input_sha256 text NOT NULL,copy_sha256 text NOT NULL,input_bytes bigint NOT NULL,
          copy_bytes bigint NOT NULL,PRIMARY KEY(candidate_id,batch_id))"""
    )


async def _seed_e2e_factored_stage(connection: asyncpg.Connection):
    from process.registry_source_recipe_composition import RegistrySourceRecipeStage

    stage_hex = uuid4().hex
    mem_tbl, sets_tbl = f"registry_factored_membership_{stage_hex}", f"registry_factored_sets_{stage_hex}"
    await factored.create_factored_stage_tables(connection, mem_tbl, sets_tbl)
    await connection.executemany(f'INSERT INTO pg_temp."{sets_tbl}" VALUES($1,$2)', [(1, [10, 20]), (2, [30])])
    await connection.executemany(
        f'INSERT INTO pg_temp."{mem_tbl}" VALUES($1,$2,$3,$4,$5)',
        [("npi", "1234567893", uuid4(), 1, 2), ("npi", "1999999984", uuid4(), 2, 1)],
    )
    po_tbl = f"typed_po_e2e_{uuid4().hex[:8]}"
    await connection.execute(
        f'CREATE TEMP TABLE "{po_tbl}"(network_id integer NOT NULL,provider_system text NOT NULL,'
        "provider_id text NOT NULL,evidence_id text NOT NULL)"
    )
    await connection.executemany(
        f'INSERT INTO pg_temp."{po_tbl}" VALUES($1,$2,$3,$4)',
        [(10, "npi", "1234567893", "1" * 64), (30, "npi", "1999999984", "2" * 64)],
    )
    po_mapping = SimpleNamespace(
        source_stage=SimpleNamespace(document={"origin": {"source_id": "src-e2e"}}),
        relation=lambda _kind: f'pg_temp."{po_tbl}"',
    )
    office_matches = SimpleNamespace(
        legacy_stages=(), mappings=(po_mapping,), address_source=object(), require_ready=lambda _a, _b: None
    )
    return RegistrySourceRecipeStage(
        mem_tbl, 3, 0, "a" * 64, office_matches=office_matches, contribution_revision=4, factored_sets_table=sets_tbl
    )


async def _seed_e2e_factored_candidate(connection: asyncpg.Connection, control_schema: str, approved):
    from process.network_compact_layout import INDEPENDENT_STORAGE, INDEPENDENT_STORAGE_KEY
    from process.network_membership_candidate_lifecycle import create_network_candidate
    from process.registry_membership_composition_stage import (
        RegistryMembershipCommandStage,
        build_registry_source_retention,
    )
    from process.registry_source_retention import registry_source_retention_sha256

    await _create_full_control_tables(connection, control_schema)
    stage = await _seed_e2e_factored_stage(connection)
    cmd_hex = uuid4().hex
    add_tbl, rem_tbl = f"registry_command_add_{cmd_hex}", f"registry_command_remove_{cmd_hex}"
    for tbl in (add_tbl, rem_tbl):
        await connection.execute(
            f'CREATE TEMP TABLE "{tbl}"(network_id integer,provider_system text,provider_id text,'
            "location_id uuid,evidence_id text)"
        )
    command_stage = RegistryMembershipCommandStage(approved, add_tbl, rem_tbl, 0, 0)
    cid = uuid4()
    copy_target = MembershipCopyTarget(
        str(uuid4()), str(uuid4()), str(uuid4()), str(cid), f"network_candidate_{cid.hex}"
    )
    async with connection.transaction():
        retention_by_key = await build_registry_source_retention(connection, stage, command_stage)
        generations_by_source = {
            "unified_address": "b" * 64,
            "custom_membership": approved.generation_id,
            INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
            "registry_source_retention": registry_source_retention_sha256(retention_by_key),
        }
        await create_network_candidate(
            connection,
            copy_target,
            source_generations=generations_by_source,
            approved_custom_revision=1,
            expected_head=0,
            expected_rows=retention_by_key["effective_rows"],
            control_schema=control_schema,
            source_retention=retention_by_key,
        )
    return copy_target, stage, command_stage


async def _seal_serial_e2e_candidate(connection: asyncpg.Connection, control_schema: str, approved):
    from process.network_membership_candidate_lifecycle import seal_network_candidate
    from process.registry_membership_composition_stage import materialize_registry_composition
    from process.registry_source_retention import retain_registry_source_memberships

    serial_target, serial_stage, serial_cmd = await _seed_e2e_factored_candidate(connection, control_schema, approved)
    async with connection.transaction(isolation="repeatable_read"):
        await retain_registry_source_memberships(connection, serial_target, serial_stage, control_schema=control_schema)
        await materialize_registry_composition(
            connection, serial_target, serial_cmd, control_schema=control_schema, source_stage=serial_stage
        )
        await po_projection._prepare_direct_typed_provider_only(
            connection, serial_target, (), serial_stage, approved, control_schema
        )
        await seal_network_candidate(
            connection, serial_target, control_schema=control_schema, source_stage=serial_stage
        )
    return serial_target


@pytest.mark.asyncio
async def test_factored_parallel_prebuild_materialize_and_seal_end_to_end():
    """End-to-end materialize_registry_composition(prebuilt=...) adopts tables and seals candidate to state='sealed'."""
    from process.network_membership_candidate_lifecycle import seal_network_candidate
    from process.registry_membership_composition_stage import materialize_registry_composition
    from process.registry_source_retention import retain_registry_source_memberships

    connection = await asyncpg.connect(_test_dsn())
    control_schema = f"fe2e_ctrl_{uuid4().hex[:10]}"
    approved = ApprovedMembershipSource(1, "c" * 64, 0)
    created_schemas = [control_schema]
    try:
        copy_target, stage, command_stage = await _seed_e2e_factored_candidate(connection, control_schema, approved)
        created_schemas.append(copy_target.schema_name)
        with (
            patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
            patch.object(
                factored_parallel,
                "_preflight_scratch_context",
                AsyncMock(return_value=_preflight_fixture(stage, approved)),
            ),
        ):
            prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
                connection, copy_target, control_schema, stage, command_stage
            )
        assert prebuilt is not None
        try:
            async with connection.transaction(isolation="repeatable_read"):
                await retain_registry_source_memberships(connection, copy_target, stage, control_schema=control_schema)
                assert (
                    await materialize_registry_composition(
                        connection,
                        copy_target,
                        command_stage,
                        control_schema=control_schema,
                        source_stage=stage,
                        prebuilt=prebuilt,
                    )
                    is True
                )
                await po_projection.adopt_prebuilt_provider_only(
                    connection, copy_target, approved, prebuilt.schema_name, control_schema=control_schema
                )
                sealed = await seal_network_candidate(
                    connection, copy_target, control_schema=control_schema, source_stage=stage
                )
        finally:
            await factored_parallel.cleanup_factored_build_scratch(
                connection, prebuilt.schema_name, prebuilt.lock_key, candidate_lock_key=prebuilt.candidate_lock_key
            )
        assert sealed["state"] == "sealed" and (sealed["expected_rows"], sealed["accepted_rows"]) == (3, 3)
        serial_target = await _seal_serial_e2e_candidate(connection, f"{control_schema}_s", approved)
        created_schemas.extend((f"{control_schema}_s", serial_target.schema_name))
        assert await _catalog_snapshot_for_tables(
            connection, copy_target.schema_name
        ) == await _catalog_snapshot_for_tables(connection, serial_target.schema_name)
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_cleanup_after_begin_cancel_and_pool_sweep():
    """Cleanup survives a failed asyncpg BEGIN transaction, and orphan sweeping works on PoolConnectionProxy."""
    connection = await asyncpg.connect(_test_dsn())
    scratch_schema = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    pooled_orphan = factored_parallel._SCRATCH_SCHEMA_PREFIX + uuid4().hex
    lock_key = factored_parallel._SCRATCH_LOCK_PREFIX + scratch_schema
    cand_key = factored_parallel._CANDIDATE_LOCK_PREFIX + str(uuid4())
    orig_exec = asyncpg.Connection.execute
    begin_started = asyncio.Event()
    try:
        assert await factored_parallel._has_acquired_advisory_lock(connection, cand_key) is True
        assert await factored_parallel._has_acquired_advisory_lock(connection, lock_key) is True
        for schema_name in (scratch_schema, pooled_orphan):
            await connection.execute(f'CREATE SCHEMA "{schema_name}"')
            await connection.execute(
                f'CREATE TABLE "{schema_name}".{factored_parallel._SCRATCH_MARKER_TABLE}(candidate_id uuid NOT NULL)'
            )

        async def _slow_begin(self, query, *args, **kwargs):
            if self is connection and "BEGIN" in query:
                begin_started.set()
                await asyncio.sleep(5)
            return await orig_exec(self, query, *args, **kwargs)

        async def _enter_tx():
            async with connection.transaction(isolation="repeatable_read"):
                await asyncio.Future()

        with patch.object(asyncpg.Connection, "execute", _slow_begin):
            task = asyncio.create_task(_enter_tx())
            await begin_started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        await factored_parallel.cleanup_factored_build_scratch(
            connection, scratch_schema, lock_key, candidate_lock_key=cand_key
        )
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", scratch_schema
        )
        assert await _is_advisory_lock_free(lock_key) is True
        assert await _is_advisory_lock_free(cand_key) is True
        async with _asyncpg_pool_factory(max_workers=1) as pool:
            async with pool.acquire() as pooled_conn:
                assert await factored_parallel.sweep_orphaned_factored_build_schemas(pooled_conn) >= 1
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", pooled_orphan
        )
    finally:
        for schema_name in (scratch_schema, pooled_orphan):
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_repeated_cancel_drains_both_and_missing_stage_skips_preflight():
    """Repeated cancellation still drains both overlapped tasks, and missing temp stage tables skip preflight."""
    connection = await asyncpg.connect(_test_dsn())
    index_cancelled, provider_holding = asyncio.Event(), asyncio.Event()
    try:

        async def _stubborn_provider():
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                provider_holding.set()
                await asyncio.sleep(0.05)
                raise

        async def _waiting_index():
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                index_cancelled.set()
                raise

        sup = asyncio.create_task(
            factored_parallel._supervise_overlapped_tasks(
                asyncio.create_task(_waiting_index()), asyncio.create_task(_stubborn_provider())
            )
        )
        await asyncio.sleep(0.02)
        sup.cancel()
        await provider_holding.wait()
        sup.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sup
        assert index_cancelled.is_set()
        missing_stage = SimpleNamespace(
            table_name=f"registry_factored_membership_{uuid4().hex}",
            factored_sets_table=f"registry_factored_sets_{uuid4().hex}",
            office_matches=SimpleNamespace(legacy_stages=()),
        )
        with (
            patch.object(factored_parallel, "is_factored_source_stage", return_value=True),
            patch.object(typed_stage, "is_typed_source_stage", return_value=True),
        ):
            assert (
                await factored_parallel._preflight_scratch_context(
                    connection,
                    SimpleNamespace(candidate_id=str(uuid4())),
                    None,
                    missing_stage,
                    SimpleNamespace(add_rows=0, remove_rows=0),
                )
                is None
            )
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_factored_parallel_populate_commit_cancel_drops_scratch():
    """Cancellation right after scratch heap COMMIT still drops the committed schema and frees both locks."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved_gen = f"fcmm_ctrl_{uuid4().hex[:10]}", "a" * 64
    approved = ApprovedMembershipSource(1, approved_gen, 0)
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    created_schemas, seen_schemas = [control_schema], []
    orig_populate = factored_parallel._populate_scratch_factored_heaps
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved_gen
        )
        created_schemas.append(copy_target.schema_name)
        stage = await _seed_parallel_composition_stage(
            connection, [(1, [10])], [("npi", "1234567893", uuid4(), 1, 1)], [[(10, "npi", "1234567893", "a" * 64)]]
        )

        async def _commit_then_cancel(conn, scratch_ns, cand_id, src_stage, *, is_direct_insert):
            seen_schemas.append(scratch_ns.strip('"'))
            await orig_populate(conn, scratch_ns, cand_id, src_stage, is_direct_insert=is_direct_insert)
            raise asyncio.CancelledError

        with (
            patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
            patch.object(
                factored_parallel,
                "_preflight_scratch_context",
                AsyncMock(return_value=_preflight_fixture(stage, approved)),
            ),
            patch.object(factored_parallel, "_populate_scratch_factored_heaps", new=_commit_then_cancel),
            pytest.raises(asyncio.CancelledError),
        ):
            await factored_parallel.prebuild_factored_composition_scratch(
                connection, copy_target, control_schema, stage, command_stage
            )
        assert len(seen_schemas) == 1
        assert not await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)", seen_schemas[0]
        )
        assert await _is_advisory_lock_free(factored_parallel._CANDIDATE_LOCK_PREFIX + copy_target.candidate_id) is True
        assert await _is_advisory_lock_free(factored_parallel._SCRATCH_LOCK_PREFIX + seen_schemas[0]) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


async def _prebuild_adopted_fixture(connection: asyncpg.Connection, control_schema: str, approved):
    copy_target = await _seed_control_candidate_for_prebuild(
        connection, control_schema, approved_generation=approved.generation_id
    )
    stage = await _seed_parallel_composition_stage(
        connection, [(1, [10, 20])], [("npi", "1234567893", uuid4(), 1, 2)], [[(10, "npi", "1234567893", "b" * 64)]]
    )
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    with (
        patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
        patch.object(
            factored_parallel, "_preflight_scratch_context", AsyncMock(return_value=_preflight_fixture(stage, approved))
        ),
    ):
        prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
            connection, copy_target, control_schema, stage, command_stage
        )
    assert prebuilt is not None
    return copy_target, stage, command_stage, prebuilt


@pytest.mark.asyncio
@pytest.mark.parametrize("delta_field", ["suppressed_source_rows", "add_rows"])
async def test_adopted_factored_rejects_nonzero_delta_receipt(delta_field: str):
    """Verify adoption rejects non-zero delta receipt counts before accepting prebuilt tables."""
    from process.registry_source_retention import RegistrySourceRetentionError

    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved = f"fadp_d_{uuid4().hex[:10]}", ApprovedMembershipSource(1, "a" * 64, 0)
    created_schemas = [control_schema]
    try:
        copy_target, stage, command_stage, prebuilt = await _prebuild_adopted_fixture(
            connection, control_schema, approved
        )
        created_schemas.append(copy_target.schema_name)
        bad_receipt_by_field = {
            "effective_rows": 2,
            "suppressed_source_rows": 0,
            "add_rows": 0,
            "source_generation_sha256": stage.generation_sha256,
            delta_field: 1,
        }
        try:
            with pytest.raises(RegistrySourceRetentionError, match="registry_source_retention_accounting_invalid"):
                async with connection.transaction(isolation="repeatable_read"):
                    await factored_parallel.has_adopted_prebuilt_factored_composition(
                        connection, copy_target, prebuilt, stage, command_stage, bad_receipt_by_field
                    )
        finally:
            await factored_parallel.cleanup_factored_build_scratch(
                connection, prebuilt.schema_name, prebuilt.lock_key, candidate_lock_key=prebuilt.candidate_lock_key
            )
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


async def _assert_adopted_mutation_rejected(
    connection: asyncpg.Connection,
    statements: tuple[str, ...],
    adopted_ctx: tuple,
    receipt_by_field: dict[str, object],
) -> None:
    from process.registry_source_retention import RegistrySourceRetentionError

    copy_target, prebuilt, stage, command_stage = adopted_ctx
    with pytest.raises(RegistrySourceRetentionError, match="registry_composition_command_accounting_invalid"):
        async with connection.transaction(isolation="repeatable_read"):
            for statement in statements:
                await connection.execute(statement)
            await factored_parallel.has_adopted_prebuilt_factored_composition(
                connection, copy_target, prebuilt, stage, command_stage, receipt_by_field
            )


@pytest.mark.asyncio
async def test_adopted_factored_rejects_missing_sets_pk_and_inheritance_child():
    """Verify adoption rejects dropped dictionary PKs and both child-only and duplicate inherited rows."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved = f"fadp_pk_{uuid4().hex[:10]}", ApprovedMembershipSource(1, "a" * 64, 0)
    created_schemas = [control_schema]
    try:
        copy_target, stage, command_stage, prebuilt = await _prebuild_adopted_fixture(
            connection, control_schema, approved
        )
        created_schemas.append(copy_target.schema_name)
        zero_delta_by_field = {
            "effective_rows": 2,
            "suppressed_source_rows": 0,
            "add_rows": 0,
            "source_generation_sha256": stage.generation_sha256,
        }
        scratch_sets = f'"{prebuilt.schema_name}".{factored.FACTORED_SET_DICT_TABLE}'
        child_rel = f'"{prebuilt.schema_name}".dict_child'
        mutations = (
            (f"ALTER TABLE {scratch_sets} DROP CONSTRAINT {factored.FACTORED_SET_DICT_TABLE}_pkey",),
            (
                f"CREATE TABLE {child_rel} () INHERITS ({scratch_sets})",
                f"INSERT INTO {child_rel} SELECT * FROM ONLY {scratch_sets}",
                f"DELETE FROM ONLY {scratch_sets}",
            ),
            (
                f"CREATE TABLE {child_rel} () INHERITS ({scratch_sets})",
                f"INSERT INTO {child_rel} VALUES (1, ARRAY[30, 40]::integer[])",
            ),
        )
        adopted_ctx = (copy_target, prebuilt, stage, command_stage)
        try:
            for statements in mutations:
                await _assert_adopted_mutation_rejected(connection, statements, adopted_ctx, zero_delta_by_field)
        finally:
            await factored_parallel.cleanup_factored_build_scratch(
                connection, prebuilt.schema_name, prebuilt.lock_key, candidate_lock_key=prebuilt.candidate_lock_key
            )
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_copy_composition_adopts_factored_and_seals_with_reused_accounting():
    """Verify _copy_composition adopts factored tables and seals without redundant retention rescans."""
    from process import network_membership_candidate_lifecycle as lifecycle
    from process import registry_candidate_composition as candidate_comp
    from process.registry_source_retention import verify_registry_source_retention

    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved = f"fadp_e2e_{uuid4().hex[:10]}", ApprovedMembershipSource(1, "c" * 64, 0)
    created_schemas = [control_schema]
    try:
        copy_target, stage, command_stage = await _seed_e2e_factored_candidate(connection, control_schema, approved)
        created_schemas.append(copy_target.schema_name)
        with (
            patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
            patch.object(
                factored_parallel,
                "_preflight_scratch_context",
                AsyncMock(return_value=_preflight_fixture(stage, approved)),
            ),
        ):
            prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
                connection, copy_target, control_schema, stage, command_stage
            )
        assert prebuilt is not None
        scratch_oids = [
            await connection.fetchval("SELECT to_regclass($1)::oid", f'"{prebuilt.schema_name}".{tbl}')
            for tbl in (factored.FACTORED_SET_DICT_TABLE, factored.FACTORED_MEMBERSHIP_TABLE)
        ]
        try:
            with patch.object(
                lifecycle,
                "verify_registry_source_retention_rows",
                AsyncMock(side_effect=AssertionError("unexpected retention rescan during seal")),
            ):
                await candidate_comp._copy_composition(
                    connection, copy_target, control_schema, stage, command_stage, (), prebuilt=prebuilt
                )
        finally:
            await factored_parallel.cleanup_factored_build_scratch(
                connection, prebuilt.schema_name, prebuilt.lock_key, candidate_lock_key=prebuilt.candidate_lock_key
            )
        adopted_oids = [
            await connection.fetchval("SELECT to_regclass($1)::oid", f'"{copy_target.schema_name}".{tbl}')
            for tbl in (factored.FACTORED_SET_DICT_TABLE, factored.FACTORED_MEMBERSHIP_TABLE)
        ]
        assert adopted_oids == scratch_oids
        candidate_row = await connection.fetchrow(
            f'SELECT * FROM "{control_schema}".network_membership_candidate WHERE candidate_id=$1',
            UUID(copy_target.candidate_id),
        )
        assert candidate_row["state"] == "sealed"
        assert (candidate_row["accepted_rows"], candidate_row["expected_rows"]) == (3, 3)
        receipt = verify_registry_source_retention(candidate_row)
        async with connection.transaction():
            await factored.verify_factored_retention_rows(connection, copy_target, candidate_row, receipt)
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()
