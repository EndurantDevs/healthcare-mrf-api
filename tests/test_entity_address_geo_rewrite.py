# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Full projection, sparse fallback and rollback with native address columns."""

import importlib

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from tests.test_entity_address_snapshot_destination import (
    _create_alias_relations,
    _create_geo_dependencies,
    _owned_native_database,
    _seed_geo_dependencies,
    _seed_source_rows,
)
from tests.test_entity_address_snapshot_stage_postgres import _create_model_family, _native_test_connection
from tests.test_geo_assurance_dependency_bindings import _hold_projection_inputs

native = importlib.import_module("process.entity_address_unified")
_STAGE = "entity_address_unified_fresh"
_FRESH = {"refresh_mode": "full", "unlogged_stage": True, "stage_prepared": True}


@pytest.mark.parametrize(
    ("stage", "overrides"),
    [
        ("entity_address_unified", {}),
        ("entity_address_unified_old", {}),
        ("entity_address_unified_retained_example", {}),
        (_STAGE, {"stage_reused": True}),
        (_STAGE, {"stage_prepared": False}),
        (_STAGE, {"refresh_mode": "provider_directory_partial"}),
        (_STAGE, {"unlogged_stage": False}),
    ],
)
def test_ineligible_stage_cannot_be_replaced(stage, overrides):
    assert not native.geo_rewrite.is_fresh_stage(stage, _FRESH | overrides)


async def _prepare_stage(database, monkeypatch):
    for statement in ("CREATE EXTENSION postgis", "CREATE SCHEMA tiger", "CREATE SCHEMA held_input"):
        await database.status(statement)
    async with database.engine.begin() as connection:
        await _create_model_family(connection, "mrf")
        await _seed_source_rows(connection, "mrf", 0)
    await _create_geo_dependencies(database, "mrf")
    await _create_alias_relations(database, "mrf", generation=0)
    await _seed_geo_dependencies(database, "mrf")
    bindings = await _hold_projection_inputs(database)
    monkeypatch.setattr(native, "db", database)
    await database.status("ALTER TABLE mrf.entity_address_unified ADD payer_positive_logits jsonb")
    await database.status(
        "UPDATE mrf.entity_address_unified SET payer_positive_logits = jsonb_build_object(location_key, 0.25)"
    )
    await database.status(f"CREATE UNLOGGED TABLE mrf.{_STAGE} (LIKE mrf.entity_address_unified INCLUDING ALL)")
    await database.status(f"INSERT INTO mrf.{_STAGE} SELECT * FROM mrf.entity_address_unified")
    return bindings


async def _read_rows(database, table):
    return await database.scalar(f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM mrf.{table} t")


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ("full", "sparse", "indexed", "receipt_failure"))
async def test_projection_preserves_every_column_and_recovers_on_failed_receipt(monkeypatch, mode):
    dsn, _ = _native_test_connection()
    async with _owned_native_database(dsn, monkeypatch) as database:
        bindings = await _prepare_stage(database, monkeypatch)
        original = await _read_rows(database, _STAGE)
        restore_by_field = {}
        await native._project_geo_assurance_transaction(
            "mrf", "entity_address_unified", force=True, dependency_bindings=bindings, context=restore_by_field
        )
        assert restore_by_field == {"geo_assurance_changed_rows": 5}
        expected = await _read_rows(database, "entity_address_unified")
        assert original != expected
        if mode == "indexed":
            await database.status(f"CREATE INDEX ON mrf.{_STAGE} (npi)")
        if mode == "sparse":
            await database.status(f"TRUNCATE mrf.{_STAGE}")
            await database.status(f"INSERT INTO mrf.{_STAGE} SELECT * FROM mrf.entity_address_unified")
            await database.status(f"UPDATE mrf.{_STAGE} SET geo_assurance_version = NULL WHERE location_key = 'nppes'")
        if mode == "receipt_failure":
            await _fail_after_replacement(database, bindings, original, monkeypatch)
        context_by_field = dict(_FRESH, geo_assurance_direct_logged=True)
        projected, invalid, _, forced = await native._project_geo_assurance_transaction(
            "mrf", _STAGE, force=False, dependency_bindings=bindings, context=context_by_field
        )
        assert (projected, invalid, forced) == (5, 0, True)
        assert context_by_field["geo_assurance_changed_rows"] == (1 if mode == "sparse" else 5)
        is_direct = mode in ("full", "receipt_failure")
        assert ("geo_assurance_direct_logged" in context_by_field) is is_direct
        assert context_by_field.get("geo_assurance_direct_logged", False) is is_direct
        assert await native._stage_table_persistence("mrf", _STAGE) == ("p" if is_direct else "u")
        assert await native._is_location_primary_key_validated("mrf", _STAGE)
        assert not await native._has_table("mrf", native._compact_stage_table_name(_STAGE))
        assert await _read_rows(database, _STAGE) == expected
        assert await _read_rows(database, "entity_address_unified") == expected


@pytest.mark.asyncio
async def test_busy_stage_cannot_replace_or_delete_rows(monkeypatch):
    dsn, _ = _native_test_connection()
    async with _owned_native_database(dsn, monkeypatch) as database:
        bindings = await _prepare_stage(database, monkeypatch)
        original = await _read_rows(database, _STAGE)
        async with database.engine.begin() as reader:
            await reader.execute(text(f"SELECT location_key FROM mrf.{_STAGE} LIMIT 1"))
            with pytest.raises(DBAPIError) as failed:
                await native._project_geo_assurance_transaction(
                    "mrf", _STAGE, force=False, context=dict(_FRESH), dependency_bindings=bindings
                )
            assert failed.value.orig.sqlstate == "55P03"
            assert await reader.scalar(text(f"SELECT count(*) FROM mrf.{_STAGE}")) == len(original)
        assert not await native._has_table("mrf", native._compact_stage_table_name(_STAGE))
        assert await _read_rows(database, _STAGE) == original


@pytest.mark.asyncio
async def test_equal_counts_with_one_unmatched_key_abort_the_copy(monkeypatch):
    dsn, _ = _native_test_connection()
    async with _owned_native_database(dsn, monkeypatch) as database:
        await _prepare_stage(database, monkeypatch)
        original = await _read_rows(database, _STAGE)
        compact = native._compact_stage_table_name(_STAGE)
        with pytest.raises(RuntimeError, match="did not cover the full stage"):
            async with database.transaction():
                await database.status(
                    "CREATE TEMP TABLE changed_keys AS "
                    "SELECT CASE WHEN location_key = 'nppes' THEN 'other' ELSE location_key END AS location_key, "
                    f"geo_evidence_source_id, geo_identity_coherent, geo_point_coherent FROM mrf.{_STAGE}"
                )
                await native.geo_rewrite.copy_if_complete(database, "mrf", _STAGE, compact, "changed_keys")
        assert not await native._has_table("mrf", compact)
        assert await _read_rows(database, _STAGE) == original


async def _fail_after_replacement(database, bindings, original, monkeypatch):
    """A missing receipt must undo even the private rename."""
    with monkeypatch.context() as fault:
        fault.setattr(
            native.prepared_doctors, "_geo_assurance_candidate_receipt_sql", lambda *args, **kwargs: "SELECT NULL"
        )
        with pytest.raises(RuntimeError, match="disappeared before receipt"):
            await native._project_geo_assurance_transaction(
                "mrf", _STAGE, force=False, context=dict(_FRESH), dependency_bindings=bindings
            )
    assert await native._stage_table_persistence("mrf", _STAGE) == "u"
    assert await _read_rows(database, _STAGE) == original
    assert not await native._has_table("mrf", native._compact_stage_table_name(_STAGE))


def _collect_plan_nodes(plan_node: dict) -> list[dict]:
    """Flatten every node in a PostgreSQL EXPLAIN (FORMAT JSON) plan tree."""
    collected_nodes = [plan_node]
    for child in plan_node.get("Plans") or ():
        collected_nodes.extend(_collect_plan_nodes(child))
    return collected_nodes


@pytest.mark.asyncio
@pytest.mark.parametrize("with_stage_ctid", (True, False))
async def test_duplicate_change_key_is_rejected_by_deferred_primary_key(monkeypatch, with_stage_ctid):
    """Deferred PK creation must still abort and roll back on duplicate change keys."""
    dsn, _ = _native_test_connection()
    async with _owned_native_database(dsn, monkeypatch) as database:
        await _prepare_stage(database, monkeypatch)
        original = await _read_rows(database, _STAGE)
        compact = native._compact_stage_table_name(_STAGE)
        ctid_prefix = "ctid AS stage_ctid, " if with_stage_ctid else ""
        with pytest.raises(DBAPIError) as failed:
            async with database.transaction():
                await database.status(
                    f"CREATE TEMP TABLE dup_changes AS "
                    f"(SELECT {ctid_prefix}location_key, 1::smallint AS geo_evidence_source_id, "
                    f"true AS geo_identity_coherent, true AS geo_point_coherent "
                    f"FROM mrf.{_STAGE} WHERE location_key <> 'nppes') "
                    f"UNION ALL "
                    f"(SELECT {ctid_prefix}location_key, 1::smallint, true, true "
                    f"FROM mrf.{_STAGE} WHERE location_key <> 'nppes' LIMIT 1)"
                )
                await native.geo_rewrite.copy_if_complete(database, "mrf", _STAGE, compact, "dup_changes")
        assert failed.value.orig.sqlstate == "23505"
        assert not await native._has_table("mrf", compact)
        assert await _read_rows(database, _STAGE) == original


@pytest.mark.asyncio
async def test_tid_range_copy_covers_all_pages_without_index_scan(monkeypatch):
    """Multi-chunk TID-range copy covers every page without scanning stage_pkey."""
    dsn, _ = _native_test_connection()
    async with _owned_native_database(dsn, monkeypatch) as database:
        await _prepare_stage(database, monkeypatch)
        await database.status(
            f"INSERT INTO mrf.{_STAGE} (location_key, entity_type, entity_id, type, checksum, first_line) "
            "SELECT 'pad_' || i, 'provider', 'p_' || i, 'practice', i, repeat('x', 1500) "
            "FROM generate_series(1, 30) AS i"
        )
        total_pages = int(
            await database.scalar(f"SELECT pg_relation_size('mrf.{_STAGE}') / current_setting('block_size')::bigint")
            or 0
        )
        assert total_pages >= 3
        compact = native._compact_stage_table_name(_STAGE)
        async with database.transaction():
            await database.status(
                f"CREATE TEMP TABLE paged_changes AS "
                "SELECT ctid AS stage_ctid, location_key, 2::smallint AS geo_evidence_source_id, "
                "true AS geo_identity_coherent, false AS geo_point_coherent "
                f"FROM mrf.{_STAGE} ORDER BY ctid"
            )
            copied_rows = await native.geo_rewrite.copy_if_complete(
                database, "mrf", _STAGE, compact, "paged_changes", pages_per_chunk=1
            )
            explain_plan = native.geo_rewrite._GeoCopyPlan(
                schema="mrf",
                stage=_STAGE,
                compact=compact,
                changes="paged_changes",
                select_sql="s.*",
            )
            explain_sql = native.geo_rewrite._tid_chunk_insert_sql(explain_plan, 0, 1)
            await database.status("SET LOCAL enable_nestloop = off")
            explain_json = await database.scalar(f"EXPLAIN (FORMAT JSON) {explain_sql}")
            await database.status("SET LOCAL enable_nestloop TO DEFAULT")
        assert copied_rows == 35
        assert await native._stage_table_persistence("mrf", compact) == "p"
        assert await native._is_location_primary_key_validated("mrf", compact)
        stage_nodes = [
            node for node in _collect_plan_nodes(explain_json[0]["Plan"]) if node.get("Relation Name") == _STAGE
        ]
        assert any(node.get("Node Type") == "Tid Range Scan" for node in stage_nodes)
        assert not any("Index" in (node.get("Node Type") or "") for node in stage_nodes)
        distinct_projection = await database.scalar(
            f"SELECT count(*) FROM mrf.{compact} "
            "WHERE geo_assurance_version = 1 AND geo_evidence_source_id = 2 "
            "AND geo_identity_coherent IS TRUE AND geo_point_coherent IS FALSE"
        )
        assert distinct_projection == 35
