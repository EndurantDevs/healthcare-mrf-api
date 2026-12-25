# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for Stage 4 logged factored scratch and direct adoption."""

from __future__ import annotations

import logging
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import pytest

from process import network_factored_composition_parallel as factored_parallel
from process import network_factored_membership as factored
from process import network_factored_stage_scratch as stage_scratch_mod
from process import network_provider_only_projection as po_projection
from process.network_address_artifact import CONTRACT as ADDRESS_ARTIFACT_CONTRACT
from process.network_address_projection import PinnedAddressSource
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_phase_transactions import commit_phase, phased_transaction, pin_phase_address
from process.registry_source_recipe_composition import RegistrySourceRecipeStage
from process.registry_typed_source_stage import TypedOfficeMatches
from tests.test_network_parallel_aggregate_fetch_postgres import (
    _asyncpg_pool_factory,
    _is_advisory_lock_free,
    _preflight_fixture,
    _seed_control_candidate_for_prebuild,
    _three_table_row_snapshot,
)


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("Set NETWORK_REGISTRY_TEST_DSN to run PostgreSQL factored stage scratch tests")
    return dsn


def _pinned_address_descriptor() -> dict:
    return {
        "contract": ADDRESS_ARTIFACT_CONTRACT,
        "generation_id": "addr_gen_test",
        "namespace": {"name": "public", "oid": 2200},
        "table": {"schema_name": "public", "table_name": "entity_address_unified"},
        "descriptor_sha256": "f" * 64,
    }


async def _seed_provider_only_mappings(
    connection: asyncpg.Connection, provider_only_batches: list[list[tuple[int, str, str, str]]]
) -> tuple:
    """Create temporary provider-only staging tables for test mapping stubs."""
    mappings = []
    for batch_entries in provider_only_batches:
        po_table = f"typed_po_stage_{uuid4().hex}"
        await connection.execute(
            f'CREATE TEMP TABLE pg_temp."{po_table}" '
            "(network_id integer NOT NULL, provider_system text NOT NULL, "
            "provider_id text NOT NULL, evidence_id text NOT NULL)"
        )
        for po_entry in batch_entries:
            await connection.execute(f'INSERT INTO pg_temp."{po_table}" VALUES ($1,$2,$3,$4)', *po_entry)
        mappings.append(
            SimpleNamespace(
                relation=lambda kind, tbl=po_table: f'pg_temp."{tbl}"' if kind == "provider_only" else "",
                provider_only_rows=len(batch_entries),
                require_ready=lambda: None,
            )
        )
    return tuple(mappings)


async def _seed_stage_scratch_rows(
    connection: asyncpg.Connection,
    scratch: stage_scratch_mod.FactoredStageScratch,
    set_entries: list[tuple[int, list[int]]],
    office_entries: list[tuple[str, str, object, int, int]],
    provider_only_batches: list[list[tuple[int, str, str, str]]],
) -> RegistrySourceRecipeStage:
    """Populate a FactoredStageScratch schema with sets, office rows, and provider-only temp tables."""
    stage_hex = uuid4().hex
    for set_id, network_ids in set_entries:
        await connection.execute(
            f"INSERT INTO {scratch.sets_relation_sql()}(network_set_id, network_ids) VALUES ($1, $2)",
            set_id,
            network_ids,
        )
    for provider_system, provider_id, location_id, set_id, row_count in office_entries:
        await connection.execute(
            f"INSERT INTO {scratch.mem_relation_sql()}"
            "(provider_system, provider_id, location_id, network_set_id, membership_rows) VALUES ($1,$2,$3,$4,$5)",
            provider_system,
            provider_id,
            location_id,
            set_id,
            row_count,
        )
    mappings = await _seed_provider_only_mappings(connection, provider_only_batches)
    matches = TypedOfficeMatches(
        "typed_office_bindings_" + stage_hex,
        "b" * 64,
        "a" * 64,
        PinnedAddressSource("public", "entity_address_unified", "addr_gen_test"),
        (),
        mappings,
    )
    return RegistrySourceRecipeStage(
        factored.FACTORED_STAGE_PREFIX + stage_hex,
        sum(office_entry[4] for office_entry in office_entries),
        0,
        "c" * 64,
        contribution_revision=4,
        office_matches=matches,
        factored_sets_table=factored.FACTORED_SET_STAGE_PREFIX + stage_hex,
        factored_scratch=scratch,
    )


async def _create_pinned_stage_scratch(connection: asyncpg.Connection) -> stage_scratch_mod.FactoredStageScratch:
    with patch("process.network_address_artifact._descriptor", side_effect=lambda descriptor: descriptor):
        pin_phase_address(connection, _pinned_address_descriptor())
    scratch = await stage_scratch_mod.create_factored_stage_scratch(connection)
    assert scratch is not None
    return scratch


async def _run_prebuild_with_mocks(
    connection: asyncpg.Connection, copy_target, control_schema: str, stage, approved, *, forbid_populate: bool = False
) -> factored_parallel.PrebuiltFactoredComposition:
    """Invoke prebuild_factored_composition_scratch with test pool and preflight fixture."""
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    patches = [
        patch.object(factored_parallel, "current_worker_pool_factory", return_value=_asyncpg_pool_factory),
        patch.object(
            factored_parallel,
            "_preflight_scratch_context",
            AsyncMock(return_value=_preflight_fixture(stage, approved)),
        ),
    ]
    if forbid_populate:
        patches.append(
            patch.object(
                factored_parallel,
                "_populate_scratch_factored_heaps",
                AsyncMock(side_effect=AssertionError("unexpected second copy when reusing stage scratch")),
            )
        )
    with patches[0], patches[1]:
        if forbid_populate:
            with patches[2]:
                prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
                    connection, copy_target, control_schema, stage, command_stage
                )
        else:
            prebuilt = await factored_parallel.prebuild_factored_composition_scratch(
                connection, copy_target, control_schema, stage, command_stage
            )
    assert prebuilt is not None
    return prebuilt


async def _adopt_and_cleanup(
    connection: asyncpg.Connection,
    copy_target,
    control_schema: str,
    stage: RegistrySourceRecipeStage,
    approved: ApprovedMembershipSource,
    prebuilt: factored_parallel.PrebuiltFactoredComposition,
    effective_rows: int,
) -> None:
    command_stage = SimpleNamespace(add_rows=0, remove_rows=0, source=approved)
    receipt_by_field = {"effective_rows": effective_rows, "source_generation_sha256": stage.generation_sha256}
    try:
        async with connection.transaction(isolation="repeatable_read"):
            assert (
                await factored_parallel.has_adopted_prebuilt_factored_composition(
                    connection, copy_target, prebuilt, stage, command_stage, receipt_by_field
                )
                is True
            )
            await po_projection.adopt_prebuilt_provider_only(
                connection, copy_target, approved, prebuilt.schema_name, control_schema=control_schema
            )
    finally:
        await factored_parallel.cleanup_factored_build_scratch(
            connection,
            prebuilt.schema_name,
            prebuilt.lock_key,
            candidate_lock_key=prebuilt.candidate_lock_key,
            stage_scratch=prebuilt.stage_scratch,
        )


@pytest.mark.asyncio
async def test_factored_stage_scratch_direct_zero_copy_adoption():
    """Direct prebuild indexes and adopts Stage 4 logged scratch tables in place without a second copy."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved = f"fscr_dir_{uuid4().hex[:10]}", ApprovedMembershipSource(1, "a" * 64, 0)
    first_loc, second_loc = uuid4(), uuid4()
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved.generation_id
        )
        created_schemas.append(copy_target.schema_name)
        async with phased_transaction(connection):
            scratch = await _create_pinned_stage_scratch(connection)
            stage = await _seed_stage_scratch_rows(
                connection,
                scratch,
                [(1, [10, 20]), (2, [30])],
                [("npi", "1234567893", first_loc, 1, 2), ("npi", "1999999984", second_loc, 2, 1)],
                [[(10, "npi", "1234567893", "1" * 64)]],
            )
        assert await connection.fetchval("SELECT to_regnamespace($1) IS NOT NULL", f'"{scratch.schema_name}"') is True
        assert await _is_advisory_lock_free(scratch.lock_key) is False
        stage_oids = [
            await connection.fetchval("SELECT to_regclass($1)::oid", rel)
            for rel in (scratch.sets_relation_sql(), scratch.mem_relation_sql())
        ]
        prebuilt = await _run_prebuild_with_mocks(
            connection, copy_target, control_schema, stage, approved, forbid_populate=True
        )
        assert prebuilt.schema_name == scratch.schema_name and prebuilt.stage_scratch is scratch
        await _adopt_and_cleanup(connection, copy_target, control_schema, stage, approved, prebuilt, 3)
        adopted_oids = [
            await connection.fetchval("SELECT to_regclass($1)::oid", f'"{copy_target.schema_name}".{tbl}')
            for tbl in (factored.FACTORED_SET_DICT_TABLE, factored.FACTORED_MEMBERSHIP_TABLE)
        ]
        assert adopted_oids == stage_oids
        assert scratch.is_adopted is True and scratch.adopted_schema == copy_target.schema_name
        assert scratch.is_released is True and scratch.is_unlocked is True
        assert (
            factored.factored_stage_membership_relation(stage) == f'"{copy_target.schema_name}"."{scratch.mem_table}"'
        )
        assert await connection.fetchval("SELECT to_regnamespace($1) IS NULL", f'"{scratch.schema_name}"') is True
        assert await _is_advisory_lock_free(scratch.lock_key) is True
        assert await _is_advisory_lock_free(prebuilt.candidate_lock_key) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_stage_scratch_duplicate_fallback_in_place_rebuild(caplog):
    """A 23505 PK conflict on reused stage scratch merges in place via _factored_mem_merged and adopts cleanly."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved = f"fscr_dup_{uuid4().hex[:10]}", ApprovedMembershipSource(1, "a" * 64, 0)
    location_id = uuid4()
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved.generation_id
        )
        created_schemas.append(copy_target.schema_name)
        async with phased_transaction(connection):
            scratch = await _create_pinned_stage_scratch(connection)
            stage = await _seed_stage_scratch_rows(
                connection,
                scratch,
                [(1, [10, 20])],
                [("npi", "1234567893", location_id, 1, 2), ("npi", "1234567893", location_id, 1, 4)],
                [[(10, "npi", "1234567893", "2" * 64)]],
            )
        with caplog.at_level(logging.INFO):
            prebuilt = await _run_prebuild_with_mocks(connection, copy_target, control_schema, stage, approved)
        assert prebuilt.schema_name == scratch.schema_name
        await _adopt_and_cleanup(connection, copy_target, control_schema, stage, approved, prebuilt, 6)
        rows_by_table = await _three_table_row_snapshot(connection, copy_target.schema_name)
        assert rows_by_table["memberships"] == [("npi", "1234567893", location_id, 1, 6)]
        assert any(
            "label='factored_mem_pk'" in message and "outcome=duplicate_fallback" in message
            for message in caplog.messages
        )
        assert await _is_advisory_lock_free(scratch.lock_key) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_stage_scratch_mutated_rows_uses_fresh_build_scratch():
    """Mutated stage scratch (after flat fold) builds into a fresh scratch schema and cleans up both."""
    connection = await asyncpg.connect(_test_dsn())
    control_schema, approved = f"fscr_mut_{uuid4().hex[:10]}", ApprovedMembershipSource(1, "a" * 64, 0)
    first_loc, folded_loc = uuid4(), uuid4()
    created_schemas = [control_schema]
    try:
        copy_target = await _seed_control_candidate_for_prebuild(
            connection, control_schema, approved_generation=approved.generation_id
        )
        created_schemas.append(copy_target.schema_name)
        async with phased_transaction(connection):
            scratch = await _create_pinned_stage_scratch(connection)
            stage = await _seed_stage_scratch_rows(
                connection,
                scratch,
                [(1, [10])],
                [("npi", "1234567893", first_loc, 1, 1)],
                [[(10, "npi", "1234567893", "3" * 64)]],
            )
            folded = await factored.fold_flat_rows_into_factored_stage(
                connection,
                f"SELECT 20 AS network_id, 'npi'::text AS provider_system, '1999999984'::text AS provider_id, "
                f"'{folded_loc}'::uuid AS location_id, 'ev1'::text AS evidence_id",
                stage.table_name,
                stage.factored_sets_table,
                stage=stage,
            )
            assert folded == 1 and scratch.has_mutated_rows is True
            stage = RegistrySourceRecipeStage(
                stage.table_name,
                2,
                0,
                stage.generation_sha256,
                contribution_revision=4,
                office_matches=stage.office_matches,
                factored_sets_table=stage.factored_sets_table,
                factored_scratch=scratch,
            )
        prebuilt = await _run_prebuild_with_mocks(connection, copy_target, control_schema, stage, approved)
        assert prebuilt.schema_name != scratch.schema_name and prebuilt.stage_scratch is None
        await _adopt_and_cleanup(connection, copy_target, control_schema, stage, approved, prebuilt, 2)
        await stage_scratch_mod.drop_factored_stage_scratch_in_tx(connection, stage)
        rows_by_table = await _three_table_row_snapshot(connection, copy_target.schema_name)
        assert len(rows_by_table["memberships"]) == 2
        with pytest.raises(RuntimeError, match="factored_stage_scratch_released"):
            factored.factored_stage_membership_relation(stage)
        assert await connection.fetchval("SELECT to_regnamespace($1) IS NULL", f'"{scratch.schema_name}"') is True
        assert await _is_advisory_lock_free(scratch.lock_key) is True
        assert await _is_advisory_lock_free(prebuilt.lock_key) is True
    finally:
        for schema_name in created_schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_factored_stage_scratch_rollback_plain_tx_drop_and_self_held_sweep():
    """Verify phased rollback, plain-tx drop+finalize unlock, self-held lock sweep skip, and non-phased None."""
    connection = await asyncpg.connect(_test_dsn())
    orphan_schema = stage_scratch_mod._STAGE_SCRATCH_SCHEMA_PREFIX + uuid4().hex
    self_held_schema = stage_scratch_mod._STAGE_SCRATCH_SCHEMA_PREFIX + uuid4().hex
    self_held_lock = stage_scratch_mod._STAGE_SCRATCH_LOCK_PREFIX + self_held_schema
    try:
        async with connection.transaction():
            assert await stage_scratch_mod.create_factored_stage_scratch(connection) is None
        rolled_scratch = None
        with pytest.raises(RuntimeError, match="forced_phase_failure"):
            async with phased_transaction(connection):
                rolled_scratch = await _create_pinned_stage_scratch(connection)
                await commit_phase(connection)
                raise RuntimeError("forced_phase_failure")
        assert rolled_scratch is not None
        assert (
            await connection.fetchval("SELECT to_regnamespace($1) IS NULL", f'"{rolled_scratch.schema_name}"') is True
        )
        assert await _is_advisory_lock_free(rolled_scratch.lock_key) is True
        # Plain-tx in-tx drop sets is_released but keeps is_unlocked=False until idle cleanup unlocks safely.
        async with phased_transaction(connection):
            plain_scratch = await _create_pinned_stage_scratch(connection)
        stage_stub = SimpleNamespace(factored_scratch=plain_scratch)
        async with connection.transaction():
            await stage_scratch_mod.drop_factored_stage_scratch_in_tx(connection, stage_stub)
            assert plain_scratch.is_released is True and plain_scratch.is_unlocked is False
        await stage_scratch_mod.drop_factored_stage_scratch_in_tx(connection, stage_stub)
        assert plain_scratch.is_unlocked is True and await _is_advisory_lock_free(plain_scratch.lock_key) is True
        # Same-connection self-held lock must not be dropped even with exclude_schemas=frozenset().
        assert await connection.fetchval(
            "SELECT pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", self_held_lock
        )
        for schema_name in (orphan_schema, self_held_schema):
            await connection.execute(f'CREATE SCHEMA "{schema_name}"')
            await connection.execute(
                f'CREATE TABLE "{schema_name}".{stage_scratch_mod._STAGE_SCRATCH_MARKER_TABLE}'
                "(id boolean NOT NULL DEFAULT true)"
            )
        dropped = await stage_scratch_mod.sweep_orphaned_factored_stage_schemas(
            connection, max_drops=32, exclude_schemas=frozenset()
        )
        assert dropped >= 1
        assert await connection.fetchval("SELECT to_regnamespace($1) IS NULL", f'"{orphan_schema}"') is True
        assert await connection.fetchval("SELECT to_regnamespace($1) IS NOT NULL", f'"{self_held_schema}"') is True
    finally:
        await connection.fetchval("SELECT pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", self_held_lock)
        for schema_name in (orphan_schema, self_held_schema):
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_cleanup_factored_build_scratch_unlocks_fresh_build_when_drop_fails(monkeypatch):
    """Fresh-build scratch releases its advisory lock on failed drop while stage scratch keeps its lock."""
    connection = await asyncpg.connect(_test_dsn())
    fresh_schema = f"fscr_fresh_drop_{uuid4().hex[:10]}"
    fresh_lock = f"factored_build_scratch:{fresh_schema}"
    stage_schema = f"fscr_stage_drop_{uuid4().hex[:10]}"
    stage_lock = f"factored_stage_scratch:{stage_schema}"
    try:
        for schema_name, lock_key in ((fresh_schema, fresh_lock), (stage_schema, stage_lock)):
            await connection.execute(f'CREATE SCHEMA "{schema_name}"')
            assert await connection.fetchval(
                "SELECT pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
            )

        async def _fail_drop(_conn, _schema):
            raise RuntimeError("simulated_drop_timeout")

        monkeypatch.setattr(factored_parallel, "_drop_scratch_tables_and_schema", _fail_drop)
        await factored_parallel.cleanup_factored_build_scratch(connection, fresh_schema, fresh_lock)
        assert await _is_advisory_lock_free(fresh_lock) is True
        stage_stub = SimpleNamespace(is_unlocked=False, is_released=False)
        await factored_parallel.cleanup_factored_build_scratch(
            connection, stage_schema, stage_lock, stage_scratch=stage_stub
        )
        assert stage_stub.is_unlocked is False and stage_stub.is_released is False
        assert await _is_advisory_lock_free(stage_lock) is False
    finally:
        for lock_key in (fresh_lock, stage_lock):
            await connection.fetchval("SELECT pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", lock_key)
        for schema_name in (fresh_schema, stage_schema):
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()
