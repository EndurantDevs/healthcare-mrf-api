# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL tests for direct-logged partial replacement, TID geo updates, and scratch cleanup."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from api import ptg2_geo_projection as projection
from db.connection import Database
from db.models.entity_address_unified import EntityAddressUnified
from process import control_lifecycle, import_free_space
from process import entity_address_cutover_contract as cutover_contract
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_ordinary_preparation as ordinary_preparation
from process import entity_address_pre_cutover as pre_cutover
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_replacement as replacement
from process import entity_address_scratch_cleanup as scratch_cleanup
from process.control_cancel import ImportCancelledError
from process.import_free_space import LowFreeSpaceError
from tests.ptg2_serving_address_evidence_postgres_support import _schema_sql
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_entity_address_replacement_postgres import (
    _connect_test_schema,
    _create_unified_table,
    _seed_unified_rows,
)
from tests.test_entity_address_snapshot_stage_postgres import _native_test_connection
from tests.test_entity_address_unified_no_live_mutation import _mock_shutdown_dependencies, _shutdown_context
from tests.test_geo_assurance_dependency_bindings import _example_bindings
from tests.test_geo_assurance_projection import (
    _insert_projection_addresses,
    _insert_projection_evidence,
    _insert_projection_references,
)
from tests.test_geo_assurance_projection_durability import _temporary_schema

native = importlib.import_module("process.entity_address_unified")


def _collect_plan_nodes(plan_node: dict[str, Any]) -> list[str]:
    node_names = [str(plan_node.get("Node Type") or "")]
    for child in plan_node.get("Plans") or ():
        node_names.extend(_collect_plan_nodes(child))
    return node_names


def _resolve_test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN", "").strip()
    if dsn:
        return dsn
    native_dsn, _ = _native_test_connection()
    return native_dsn


async def _create_import_run_table(database: Any, schema: str) -> None:
    await database.status(
        f'CREATE TABLE "{schema}".import_run ('
        "run_id varchar PRIMARY KEY, importer varchar NOT NULL, status varchar NOT NULL, "
        "import_id varchar, created_at timestamp NOT NULL, progress jsonb)"
    )


def test_replacement_stage_sql_and_logged_eligibility_gate(monkeypatch: pytest.MonkeyPatch):
    """Direct LOGGED replacement applies only to ordinary publishable runs."""
    default_sql = replacement.create_replacement_stage_sql(
        "mrf", replacement_stage_table="stage_pd_replacement", stage_table="stage"
    )
    logged_sql = replacement.create_replacement_stage_sql(
        "mrf", replacement_stage_table="stage_pd_replacement", stage_table="stage", logged=True
    )
    assert "CREATE UNLOGGED TABLE mrf.stage_pd_replacement" in default_sql
    assert "CREATE TABLE mrf.stage_pd_replacement" in logged_sql
    assert "UNLOGGED" not in logged_sql

    assert replacement.should_use_logged_replacement_stage(native, {"publish_requested": True}) is True
    assert replacement.should_use_logged_replacement_stage(native, {"publish_requested": False}) is False

    monkeypatch.setattr(native.candidate_preparation, "current", lambda: object())
    assert replacement.should_use_logged_replacement_stage(native, {"publish_requested": True}) is False
    monkeypatch.setattr(native.candidate_preparation, "current", lambda: None)

    admission_var: Any = preparation_admission._ADMISSION
    admission_token = admission_var.set(object())
    try:
        assert replacement.should_use_logged_replacement_stage(native, {"publish_requested": True}) is False
    finally:
        admission_var.reset(admission_token)

    monkeypatch.setattr(ordinary_preparation, "current", lambda: object())
    assert replacement.should_use_logged_replacement_stage(native, {"publish_requested": True}) is False
    monkeypatch.setattr(ordinary_preparation, "current", lambda: None)


@pytest.mark.asyncio
@pytest.mark.parametrize("workers", ("1", "4"))
async def test_direct_logged_replacement_heap_sequential_and_parallel_on_postgres(
    monkeypatch: pytest.MonkeyPatch,
    workers: str,
):
    """Sequential and parallel copies populate a permanent heap and verify relpersistence='p'."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_name = "entity_address_unified_20261222"
        rep_name = "entity_address_unified_20261222_pd_replacement"
        affected_name = "entity_address_unified_20261222_pd_live_locations"
        await _create_unified_table(database, schema, "entity_address_unified", include_logits=True)
        await _create_unified_table(database, schema, stage_name, include_logits=True)
        await database.status(f'ALTER TABLE "{schema}"."{stage_name}" SET UNLOGGED')
        await _seed_unified_rows(
            database, schema, "entity_address_unified", key_prefix="live", count=40, pad_bytes=1600
        )
        await _seed_unified_rows(database, schema, stage_name, key_prefix="live", count=10, pad_bytes=1600)
        await database.status(f'CREATE UNLOGGED TABLE "{schema}"."{affected_name}" (location_key varchar PRIMARY KEY)')
        await database.status(
            f'INSERT INTO "{schema}"."{affected_name}" (location_key) '
            f'SELECT location_key FROM "{schema}"."{stage_name}"'
        )
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_MIN_PAGES", "1")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", workers)

        await database.status(
            replacement.create_replacement_stage_sql(
                schema, replacement_stage_table=rep_name, stage_table=stage_name, logged=True
            )
        )
        context_by_field: dict[str, Any] = {"unlogged_stage": True, "partial_replacement_logged": True}
        copied_live, copied_stage = await replacement.compose_replacement_stage_rows(
            native,
            replacement.ReplacementComposeRequest(
                db_schema=schema,
                live_table="entity_address_unified",
                stage_table=stage_name,
                replacement_stage_table=rep_name,
                affected_location_table=affected_name,
                affected_live_locations=10,
                has_live_logits=True,
                has_stage_logits=True,
            ),
            context=context_by_field,
        )
        assert (copied_live, copied_stage) == (30, 10)
        await preparation_admission.replace_compacted_stage(schema, stage_name, rep_name, context_by_field)
        stage_cls = native.make_class(EntityAddressUnified, "20261222")
        await native._ensure_stage_primary_key(stage_cls, schema, context=context_by_field, synchronous_commit=True)
        await native._verify_logged_replacement_stage(schema, stage_name, context_by_field)

        assert await native._stage_table_persistence(schema, stage_name) == "p"
        assert context_by_field["unlogged_stage"] is False
        assert await database.scalar(f'SELECT COUNT(*) FROM "{schema}"."{stage_name}"') == 40
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed_pct", (2.0, 10.0, 15.5, 25.0))
async def test_direct_logged_compaction_vacuums_without_rewrite_across_change_ratios(
    monkeypatch: pytest.MonkeyPatch,
    changed_pct: float,
):
    """Direct-logged partial replacements run VACUUM (ANALYZE), never SET LOGGED or VACUUM FULL."""
    ddl_statements: list[str] = []
    promote_mock = AsyncMock()
    monkeypatch.setattr(native, "_stage_table_persistence", AsyncMock(return_value="p"))
    monkeypatch.setattr(native, "_ensure_promoted_stage_logged", promote_mock)
    monkeypatch.setattr(native, "_emit_phase_progress", AsyncMock())
    monkeypatch.setattr(native, "db", SimpleNamespace(execute_ddl=AsyncMock(side_effect=ddl_statements.append)))

    stage_rows = 1000
    context_by_field: dict[str, Any] = {
        "partial_replacement_logged": True,
        "geo_assurance_changed_rows": int(stage_rows * changed_pct / 100.0),
    }
    plan = pre_cutover.PreCutoverFinalizationPlan(
        db_schema="fixture",
        stage_cls=SimpleNamespace(__tablename__="entity_address_unified_20261222"),
        support_stage_class_map={},
        coordinate_scope_table="",
        geo_dependency_options_dict={},
        stage_rows=stage_rows,
        context=context_by_field,
        run_id="run-1",
        prepare_only=False,
        protected_publication=False,
        has_named_preparation=False,
        defer_publish_validation=False,
    )
    await pre_cutover.run_geo_compaction_phase(native, plan)
    assert context_by_field["geo_assurance_compaction"] == "vacuum"
    assert ddl_statements == ["VACUUM (ANALYZE) fixture.entity_address_unified_20261222;"]
    promote_mock.assert_not_awaited()

    monkeypatch.setattr(native, "_stage_table_persistence", AsyncMock(return_value="u"))
    with pytest.raises(RuntimeError, match="unexpectedly unlogged"):
        await pre_cutover.run_geo_compaction_phase(native, plan)
    promote_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_explicit_synchronous_commit_on_geo_and_cutover(monkeypatch: pytest.MonkeyPatch):
    """Both geo projection and cutover explicitly enable synchronous_commit before committing."""
    geo_events: list[str] = []

    class FakeGeoDB:
        depth = 0

        def _transaction_binding(self):
            return self if self.depth else None

        @asynccontextmanager
        async def transaction(self):
            self.depth += 1
            try:
                yield
            finally:
                self.depth -= 1

        async def status(self, statement):
            geo_events.append(str(statement))
            return 1 if "UPDATE fixture.stage AS target" in str(statement) else 0

        async def scalar(self, statement):
            text_sql = str(statement)
            geo_events.append(text_sql)
            if "SELECT COUNT(*)" in text_sql:
                return 3 if text_sql == "SELECT COUNT(*) FROM fixture.stage;" else 0
            if "entity_address_geo_assurance_state" in text_sql:
                return 1
            return True

    monkeypatch.setattr(native, "db", FakeGeoDB())
    monkeypatch.setattr(native, "_entity_address_sql_settings", lambda: [("synchronous_commit", "off")])
    monkeypatch.setattr(native, "_emit_phase_progress", AsyncMock())
    await native._materialize_geo_assurance(
        "fixture",
        "stage",
        force=False,
        context={"partial_replacement_logged": True},
        run_id="run-1",
        stage_rows=3,
        record_candidate=False,
    )
    assert "SET LOCAL synchronous_commit = on;" in geo_events

    cutover_statements: list[str] = []
    monkeypatch.setattr(native, "_apply_cutover_support_patches", AsyncMock())
    monkeypatch.setattr(native, "_activate_named_geo_candidate", AsyncMock())
    monkeypatch.setattr(
        native.result_generation, "publish_cutover_entity_address_generation", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(native.serving_recovery, "after_address", AsyncMock())
    monkeypatch.setattr(native, "db", SimpleNamespace(status=AsyncMock(side_effect=cutover_statements.append)))
    await native._finish_cutover_after_swap("mrf", [], {}, None)
    assert cutover_statements == ["SET LOCAL synchronous_commit = on;"]


async def _prepare_staged_geo_fixture(database: Any, schema: str, stage_table: str) -> None:
    """Create a staged table with NPPES, MRF, CMS, NULL-NPI, overlapping ZCTA, and filler rows."""
    await _insert_projection_references(database, schema)
    await database.status(
        f"INSERT INTO {schema}.zcta5 (zcta5ce, the_geom) "
        f"SELECT zcta5ce, the_geom FROM {schema}.zcta5 WHERE zcta5ce = '00001'"
    )
    await _insert_projection_addresses(database, schema)
    await _insert_projection_evidence(database, schema)
    await database.status(
        f"INSERT INTO {schema}.entity_address_unified "
        "(location_key, npi, address_key, premise_key, type, address_source_mask, "
        "state_name, state_code, postal_code, zip5, country_code, lat, long, checksum) "
        "VALUES ('null_npi', NULL, '00000000-0000-0000-0000-000000000999'::uuid, "
        "'00000000-0000-0000-0000-000000000998'::uuid, 'practice', 0, "
        "'TS', 'TS', '00001', '00001', 'US', 42.0, -83.0, 999)"
    )
    await database.status(f"CREATE TABLE {schema}.{stage_table} (LIKE {schema}.entity_address_unified INCLUDING ALL)")
    await database.status(f"INSERT INTO {schema}.{stage_table} SELECT * FROM {schema}.entity_address_unified")
    filler = "z" * 400
    await database.status(
        f"""
        INSERT INTO {schema}.{stage_table} (
            location_key, npi, address_key, premise_key, type, address_source_mask,
            state_name, state_code, postal_code, zip5, country_code, lat, long, checksum,
            geo_evidence_source_id, geo_identity_coherent, geo_point_coherent, geo_assurance_version
        )
        SELECT
            'filler_' || lpad(g::text, 4, '0'),
            NULL,
            '00000000-0000-0000-0000-000000000999'::uuid,
            '00000000-0000-0000-0000-000000000998'::uuid,
            'practice',
            0,
            '{filler}', 'ZZ', '99999', '99999', 'US', NULL, NULL, 1000 + g,
            0, false, false, {projection.GEO_ASSURANCE_VERSION}
          FROM generate_series(1, 200) AS g
        """
    )
    await database.status(
        f"INSERT INTO {schema}.entity_address_unified "
        f"SELECT * FROM {schema}.{stage_table} WHERE location_key LIKE 'filler_%'"
    )
    await database.status(f"ANALYZE {schema}.{stage_table}")


def _patch_schema_projection_sql(monkeypatch: pytest.MonkeyPatch, database: Any, schema: str) -> None:
    orig_lock = projection.projection_dependency_lock_sql
    orig_sig = projection.projection_relation_signature_sql
    orig_ev = projection.projection_evidence_ctes_sql
    orig_ref = geo_rewrite._geo_projection_reference_sql
    monkeypatch.setattr(native, "db", database)
    monkeypatch.setattr(projection, "projection_dependency_lock_sql", lambda _s: _schema_sql(orig_lock(schema), schema))
    monkeypatch.setattr(
        projection,
        "projection_relation_signature_sql",
        lambda _s, **kw: _schema_sql(orig_sig(schema, **kw), schema),
    )
    monkeypatch.setattr(
        projection,
        "projection_evidence_ctes_sql",
        lambda _s, stage, **kw: _schema_sql(orig_ev(schema, stage, **kw), schema),
    )
    monkeypatch.setattr(
        geo_rewrite,
        "_geo_projection_reference_sql",
        lambda _s, **kw: tuple(_schema_sql(part, schema) for part in orig_ref(schema, **kw)),
    )


async def _assert_tid_scan_plan(database: Any, schema: str, stage_table: str) -> None:
    async with database.transaction():
        assert await geo_rewrite.has_locked_tid_geo_update(native, schema, stage_table) is True
        await database.status(
            native._materialize_geo_assurance_sql(schema, stage_table, force=True, order_by_ctid=True)
        )
        await database.status(f"ANALYZE pg_temp.{native.GEO_ASSURANCE_CHANGES_TABLE};")
        for setting_name, setting_value in geo_rewrite._TID_UPDATE_SETTINGS:
            await database.status(f"SET LOCAL {setting_name} = {native._sql_literal(setting_value)};")
        plan_json = await database.scalar(
            "EXPLAIN (FORMAT JSON) "
            + geo_rewrite.ordered_tid_geo_update_sql(schema, stage_table, native.GEO_ASSURANCE_CHANGES_TABLE)
        )
        parsed_plan = json.loads(plan_json) if isinstance(plan_json, str) else plan_json
        assert "Tid Scan" in _collect_plan_nodes(parsed_plan[0]["Plan"])
        await database.status(f"DROP TABLE pg_temp.{native.GEO_ASSURANCE_CHANGES_TABLE};")


@pytest.mark.asyncio
async def test_ordered_tid_geo_update_uses_tid_scan_and_matches_baseline(monkeypatch: pytest.MonkeyPatch):
    """Ordered ctid update selects Tid Scan, deduplicates overlapping ZCTAs, handles NULL NPIs, and preserves GUCs."""
    async with _temporary_schema() as (database, schema):
        stage_table = "entity_address_unified_20261222"
        await _prepare_staged_geo_fixture(database, schema, stage_table)
        _patch_schema_projection_sql(monkeypatch, database, schema)
        monkeypatch.setattr(native, "_emit_phase_progress", AsyncMock())

        await _assert_tid_scan_plan(database, schema, stage_table)

        # Verify caller enable_nestloop=off is preserved across classification + ordered TID update.
        async with database.transaction():
            await database.status("SET LOCAL enable_nestloop = off;")
            await native._apply_geo_assurance_projection(
                schema, stage_table, rewrite=False, force=True, use_ordered_tid=True
            )
            assert await database.scalar("SELECT current_setting('enable_nestloop')") == "off"
            await database.status(f"UPDATE {schema}.{stage_table} SET geo_assurance_version = NULL")

        stage_context_by_field: dict[str, Any] = {}
        projected_rows = await native._materialize_geo_assurance(
            schema, stage_table, force=False, context=stage_context_by_field, run_id="", stage_rows=206
        )
        assert projected_rows == 206
        assert stage_context_by_field["geo_assurance_changed_rows"] == 206
        assert stage_context_by_field["invalid_geo_assurance_rows"] == 0

        baseline_context_by_field: dict[str, Any] = {}
        await native._materialize_geo_assurance(
            schema, "entity_address_unified", force=False, context=baseline_context_by_field, run_id="", stage_rows=206
        )
        stage_rows = await database.all(
            f"SELECT location_key, geo_evidence_source_id, geo_identity_coherent, geo_point_coherent, "
            f"geo_assurance_version FROM {schema}.{stage_table} ORDER BY location_key"
        )
        baseline_rows = await database.all(
            f"SELECT location_key, geo_evidence_source_id, geo_identity_coherent, geo_point_coherent, "
            f"geo_assurance_version FROM {schema}.entity_address_unified ORDER BY location_key"
        )
        assert [tuple(stage_row) for stage_row in stage_rows] == [tuple(base_row) for base_row in baseline_rows]
        null_npi_row = next(tuple(stage_row) for stage_row in stage_rows if stage_row[0] == "null_npi")
        assert null_npi_row == ("null_npi", 0, True, True, projection.GEO_ASSURANCE_VERSION)

        second_context_by_field: dict[str, Any] = {}
        assert (
            await native._materialize_geo_assurance(
                schema, stage_table, force=False, context=second_context_by_field, run_id="", stage_rows=206
            )
            == 206
        )
        assert second_context_by_field["geo_assurance_changed_rows"] == 0
        assert second_context_by_field["invalid_geo_assurance_rows"] == 0


async def _assert_concurrent_writer_blocked(database: Any, schema: str, stage_table: str) -> None:
    other_db = Database()
    await other_db.connect()
    try:
        async with database.transaction():
            await database.status("SET LOCAL enable_hashjoin = on;")
            await database.status("SET LOCAL lock_timeout = '2s';")
            assert await geo_rewrite.has_locked_tid_geo_update(native, schema, stage_table) is True
            assert await database.scalar("SELECT current_setting('lock_timeout')") == "2s"
            assert await other_db.scalar(f"SELECT COUNT(*) FROM {schema}.{stage_table}") == 206
            with pytest.raises(Exception) as exc_info:
                async with other_db.transaction():
                    await other_db.status("SET LOCAL lock_timeout = '100ms';")
                    await other_db.status(
                        f"UPDATE {schema}.{stage_table} SET checksum = checksum + 1 WHERE location_key = 'nppes'"
                    )
            assert native.postgres_sqlstate(exc_info.value) == "55P03"
    finally:
        await other_db.disconnect()


async def _assert_inherited_and_admitted_rejected(database: Any, schema: str, stage_table: str) -> None:
    await database.status(f"CREATE TABLE {schema}.inh_parent (location_key varchar PRIMARY KEY)")
    await database.status(f"CREATE TABLE {schema}.inh_child () INHERITS ({schema}.inh_parent)")
    await database.status(f"ALTER TABLE {schema}.inh_child ADD PRIMARY KEY (location_key)")
    async with database.transaction():
        assert await geo_rewrite.has_locked_tid_geo_update(native, schema, "inh_parent") is False
        assert await geo_rewrite.has_locked_tid_geo_update(native, schema, "inh_child") is False
        assert await geo_rewrite.is_rewrite_fallback_tid_eligible(native, schema, "inh_child") is False

    admission_var: Any = preparation_admission._ADMISSION
    admission_token = admission_var.set(object())
    try:
        async with database.transaction():
            assert await geo_rewrite.has_locked_tid_geo_update(native, schema, stage_table) is False
            assert await geo_rewrite.is_rewrite_fallback_tid_eligible(native, schema, stage_table) is False
    finally:
        admission_var.reset(admission_token)


async def _assert_inherited_rewrite_preserves_colliding_ctids(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Verify unlogged inheritance parent+child with colliding CTID (0,1) both get accurate geo updates."""
    parent_stage = "entity_address_unified_20261222inh"
    child_stage = "entity_address_unified_20261222inh_child"
    await database.status(
        f"CREATE UNLOGGED TABLE {schema}.{parent_stage} (LIKE {schema}.entity_address_unified INCLUDING ALL)"
    )
    await database.status(f"CREATE UNLOGGED TABLE {schema}.{child_stage} () INHERITS ({schema}.{parent_stage})")
    await database.status(f"ALTER TABLE {schema}.{child_stage} ADD PRIMARY KEY (location_key)")
    for target_table, location_key, checksum_value in (
        (parent_stage, "inh_parent_loc", 7001),
        (child_stage, "inh_child_loc", 7002),
    ):
        await database.status(
            f"INSERT INTO {schema}.{target_table} "
            "(location_key, npi, address_key, premise_key, type, address_source_mask, "
            "state_name, state_code, postal_code, zip5, country_code, lat, long, checksum, "
            "geo_assurance_version, geo_evidence_source_id, geo_identity_coherent, geo_point_coherent) VALUES "
            f"('{location_key}', NULL, '00000000-0000-0000-0000-000000000999'::uuid, "
            "'00000000-0000-0000-0000-000000000998'::uuid, 'practice', 0, "
            f"'TS', 'TS', '00001', '00001', 'US', 42.0, -83.0, {checksum_value}, "
            f"{projection.GEO_ASSURANCE_VERSION}, 0, false, false)"
        )
    # Confirm parent and child rows share physical ctid (0,1).
    ctid_rows = await database.all(
        f"SELECT location_key, ctid::text FROM {schema}.{parent_stage} ORDER BY location_key"
    )
    assert [ctid_row[1] for ctid_row in ctid_rows] == ["(0,1)", "(0,1)"]
    _patch_schema_projection_sql(monkeypatch, database, schema)
    monkeypatch.setattr(native, "_emit_phase_progress", AsyncMock())
    fresh_ctx_by_field: dict[str, Any] = {
        "refresh_mode": "full",
        "stage_prepared": True,
        "unlogged_stage": True,
        "stage_reused": False,
    }
    async with database.transaction():
        assert await native._can_rewrite_locked_geo_stage(schema, parent_stage, fresh_ctx_by_field) is False
    projected_rows = await native._materialize_geo_assurance(
        schema, parent_stage, force=True, context=fresh_ctx_by_field, run_id="", stage_rows=2
    )
    assert projected_rows == 2
    assert fresh_ctx_by_field["geo_assurance_changed_rows"] == 2
    updated_rows = await database.all(
        f"SELECT location_key, geo_identity_coherent, geo_point_coherent "
        f"FROM {schema}.{parent_stage} ORDER BY location_key"
    )
    assert [tuple(updated_row) for updated_row in updated_rows] == [
        ("inh_child_loc", True, True),
        ("inh_parent_loc", True, True),
    ]


async def _assert_copy_by_tid_preserves_nestloop(database: Any, schema: str) -> None:
    """Verify full-copy rewrite preserves caller enable_nestloop=off instead of resetting to default."""
    stage_table = "entity_address_unified_20261222copy"
    compact_table = "entity_address_unified_20261222copy_cmp"
    await _create_unified_table(database, schema, stage_table)
    await database.status(f"ALTER TABLE {schema}.{stage_table} SET UNLOGGED")
    await _seed_unified_rows(database, schema, stage_table, key_prefix="copy", count=1)
    async with database.transaction():
        await database.status("SET LOCAL enable_nestloop = off;")
        await database.status(
            f"CREATE TEMPORARY TABLE geo_copy_changes ON COMMIT DROP AS "
            f"SELECT ctid AS stage_ctid, location_key, 1::smallint AS geo_evidence_source_id, "
            f"true AS geo_identity_coherent, true AS geo_point_coherent FROM {schema}.{stage_table}"
        )
        copied = await geo_rewrite.copy_if_complete(database, schema, stage_table, compact_table, "geo_copy_changes")
        assert copied == 1
        assert await database.scalar("SELECT current_setting('enable_nestloop')") == "off"


async def _assert_nosuper_bound_geo_settings(
    database: Any,
    schema: str,
    stage_table: str,
    plan: pre_cutover.PreCutoverFinalizationPlan,
    bound_ctx_by_field: dict[str, Any],
) -> None:
    """Under a NOSUPERUSER role, bound geo projection skips temp_file_limit and restores caller GUCs."""
    role_name = f"test_geo_nosuper_{uuid4().hex[:10]}"
    await database.status(f'CREATE ROLE "{role_name}" NOSUPERUSER NOLOGIN')
    await database.status(f'GRANT USAGE, CREATE ON SCHEMA "{schema}" TO "{role_name}"')
    await database.status(f'GRANT ALL ON ALL TABLES IN SCHEMA "{schema}" TO "{role_name}"')
    await database.status(f'ALTER TABLE "{schema}"."{stage_table}" OWNER TO "{role_name}"')
    try:
        async with asyncio.timeout(5):
            async with database.transaction():
                await database.status(f'SET LOCAL ROLE "{role_name}";')
                await database.status("SET LOCAL lock_timeout = '150ms';")
                await database.status("SET LOCAL synchronous_commit = off;")
                projected = await native._materialize_geo_assurance(
                    schema, stage_table, force=False, context=bound_ctx_by_field, run_id="", stage_rows=1
                )
                assert projected == 1
                await pre_cutover.run_geo_compaction_phase(native, plan)
                assert await database.scalar("SELECT current_setting('lock_timeout')") == "150ms"
                assert await database.scalar("SELECT current_setting('synchronous_commit')") == "off"
                async with cutover_contract.entity_address_cutover_transaction(database, "500ms", native._sql_literal):
                    await database.status("SET LOCAL synchronous_commit = on;")
                    assert await database.scalar("SELECT current_setting('lock_timeout')") == "500ms"
                    assert await database.scalar("SELECT current_setting('synchronous_commit')") == "on"
                assert await database.scalar("SELECT current_setting('lock_timeout')") == "150ms"
                assert await database.scalar("SELECT current_setting('synchronous_commit')") == "off"
        assert bound_ctx_by_field["geo_assurance_compaction"] == "analyze_in_transaction"
        projected_row = await database.first(
            f"SELECT geo_identity_coherent, geo_point_coherent "
            f"FROM {schema}.{stage_table} WHERE location_key = 'bnd_loc'"
        )
        assert tuple(projected_row) == (True, True)
    finally:
        await database.status(f'ALTER TABLE "{schema}"."{stage_table}" OWNER TO CURRENT_USER')
        await database.status(f'REVOKE ALL ON ALL TABLES IN SCHEMA "{schema}" FROM "{role_name}"')
        await database.status(f'REVOKE ALL ON SCHEMA "{schema}" FROM "{role_name}"')
        await database.status(f'DROP ROLE "{role_name}"')


async def _assert_bound_geo_finalization(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Bound outer-transaction geo projection and compaction complete under NOSUPERUSER without GUC leaks."""
    stage_table = "entity_address_unified_20261222bnd"
    await database.status(f"CREATE TABLE {schema}.{stage_table} (LIKE {schema}.entity_address_unified INCLUDING ALL)")
    await database.status(
        f"INSERT INTO {schema}.{stage_table} "
        "(location_key, npi, address_key, premise_key, type, address_source_mask, "
        "state_name, state_code, postal_code, zip5, country_code, lat, long, checksum) VALUES "
        "('bnd_loc', NULL, '00000000-0000-0000-0000-000000000999'::uuid, "
        "'00000000-0000-0000-0000-000000000998'::uuid, 'practice', 0, "
        "'TS', 'TS', '00001', '00001', 'US', 42.0, -83.0, 8001)"
    )
    _patch_schema_projection_sql(monkeypatch, database, schema)
    monkeypatch.setattr(native, "_emit_phase_progress", AsyncMock())
    bound_ctx_by_field: dict[str, Any] = {"partial_replacement_logged": True}
    plan = pre_cutover.PreCutoverFinalizationPlan(
        db_schema=schema,
        stage_cls=SimpleNamespace(__tablename__=stage_table),
        support_stage_class_map={},
        coordinate_scope_table="",
        geo_dependency_options_dict={},
        stage_rows=1,
        context=bound_ctx_by_field,
        run_id="",
        prepare_only=False,
        protected_publication=False,
        has_named_preparation=False,
        defer_publish_validation=False,
    )
    await _assert_nosuper_bound_geo_settings(database, schema, stage_table, plan, bound_ctx_by_field)


@pytest.mark.asyncio
async def test_ordered_tid_geo_update_guards_locks_and_mismatches(monkeypatch: pytest.MonkeyPatch):
    """SHARE ROW EXCLUSIVE blocks writers; inherited/admitted heaps, colliding CTIDs, and bound compaction hold."""
    async with _temporary_schema() as (database, schema):
        stage_table = "entity_address_unified_20261222"
        await _prepare_staged_geo_fixture(database, schema, stage_table)
        monkeypatch.setattr(native, "db", database)

        await _assert_concurrent_writer_blocked(database, schema, stage_table)
        await _assert_inherited_and_admitted_rejected(database, schema, stage_table)
        await _assert_inherited_rewrite_preserves_colliding_ctids(monkeypatch, database, schema)
        await _assert_copy_by_tid_preserves_nestloop(database, schema)
        await _assert_bound_geo_finalization(monkeypatch, database, schema)

        with pytest.raises(RuntimeError, match="duplicate stage_ctid"):
            async with database.transaction():
                await database.status(
                    f"CREATE TEMPORARY TABLE geo_dup_test ON COMMIT DROP AS "
                    f"SELECT ctid AS stage_ctid, location_key, 1::smallint AS geo_evidence_source_id, "
                    f"true AS geo_identity_coherent, true AS geo_point_coherent "
                    f"FROM {schema}.{stage_table} WHERE location_key = 'nppes' "
                    f"UNION ALL "
                    f"SELECT ctid AS stage_ctid, location_key, 1::smallint, true, true "
                    f"FROM {schema}.{stage_table} WHERE location_key = 'nppes'"
                )
                await geo_rewrite.apply_ordered_tid_geo_update(native, schema, stage_table, "geo_dup_test")

        with pytest.raises(RuntimeError, match="count mismatch"):
            async with database.transaction():
                await database.status(
                    f"CREATE TEMPORARY TABLE geo_mismatch_test ON COMMIT DROP AS "
                    f"SELECT ctid AS stage_ctid, "
                    f"CASE WHEN location_key = 'null_npi' THEN 'wrong_key' ELSE location_key END AS location_key, "
                    f"0::smallint AS geo_evidence_source_id, true AS geo_identity_coherent, true AS geo_point_coherent "
                    f"FROM {schema}.{stage_table} WHERE location_key IN ('nppes', 'null_npi')"
                )
                await geo_rewrite.apply_ordered_tid_geo_update(native, schema, stage_table, "geo_mismatch_test")
        assert (
            await database.scalar(
                f"SELECT geo_assurance_version IS NULL FROM {schema}.{stage_table} WHERE location_key = 'nppes'"
            )
            is True
        )
        with pytest.raises(RuntimeError, match="6 staged rows have incomplete geo assurance"):
            await geo_rewrite._count_and_validate_geo_stage(native, schema, stage_table)


@pytest.mark.asyncio
async def test_ordinary_gather_cancels_and_drains_siblings_before_raising():
    """Ordinary preparation_admission.gather cancels and awaits sibling tasks before raising."""
    sibling_cleaned = asyncio.Event()

    async def failing_worker():
        await asyncio.sleep(0.01)
        raise RuntimeError("worker boom")

    async def slow_sibling():
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(0.02)
            sibling_cleaned.set()
            raise

    with pytest.raises(RuntimeError, match="worker boom"):
        await preparation_admission.gather(failing_worker(), slow_sibling())
    assert sibling_cleaned.is_set()

    cancel_cleaned = asyncio.Event()

    async def wait_forever():
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(0.02)
            cancel_cleaned.set()
            raise

    outer_task = asyncio.create_task(preparation_admission.gather(wait_forever(), wait_forever()))
    await asyncio.sleep(0.01)
    outer_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await outer_task
    assert cancel_cleaned.is_set()


async def _assert_fail_closed_without_import_run(database: Any, schema: str) -> None:
    unique_id = "20261222uaaaabbbbcc"
    stage_name = f"entity_address_unified_{unique_id}"
    await database.status(f'CREATE TABLE "{schema}"."{stage_name}" (id int)')
    missing_ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
        "_control_attempt_id": "run_missing:att_1",
        "_control_attempt_started_at": "2026-12-22T10:00:00Z",
    }
    with pytest.raises(RuntimeError, match="no registry"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            missing_ctx_by_field,
            db_schema=schema,
            import_date=unique_id,
            run_id="run_missing",
            is_attempt_unique=True,
        ) as ledger:
            assert ledger is not None
            ledger.register(native, schema, stage_name, role="stage")
            raise RuntimeError("no registry")
    assert missing_ctx_by_field["scratch_cleanup"]["skipped_reason"] == "import_run_missing"
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{stage_name}") is True
    await database.status(f'DROP TABLE "{schema}"."{stage_name}"')


async def _assert_cleanup_skipped(
    database: Any,
    schema: str,
    context_by_field: dict[str, Any],
    *,
    import_date: str,
    run_id: str,
    is_attempt_unique: bool,
    expected_reason: str,
) -> None:
    """Assert abort cleanup fails closed with expected_reason and keeps the stage table intact."""
    stage_name = f"entity_address_unified_{import_date}"
    stage_rel = f"{schema}.{stage_name}"
    with pytest.raises(RuntimeError, match="expected skip"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            context_by_field,
            db_schema=schema,
            import_date=import_date,
            run_id=run_id,
            is_attempt_unique=is_attempt_unique,
        ) as ledger:
            assert ledger is not None
            ledger.register(native, schema, stage_name, role="stage")
            raise RuntimeError("expected skip")
    assert context_by_field["scratch_cleanup"]["skipped_reason"] == expected_reason
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=stage_rel) is True


async def _assert_shared_names_fail_closed(database: Any, schema: str) -> None:
    """Verify non-unique shared import_date fails closed for both controlled and uncontrolled runs."""
    partial_mode = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    await database.status(f'CREATE TABLE "{schema}"."entity_address_unified_20261222" (id int)')
    for run_id, ctx_by_field in (
        (
            "run_1",
            {
                "refresh_mode": partial_mode,
                "_control_attempt_id": "run_1:att_b",
                "_control_attempt_started_at": "2026-12-22T10:01:00Z",
            },
        ),
        ("", {"refresh_mode": partial_mode}),
    ):
        await _assert_cleanup_skipped(
            database,
            schema,
            ctx_by_field,
            import_date="20261222",
            run_id=run_id,
            is_attempt_unique=False,
            expected_reason="shared_import_date_not_attempt_unique",
        )
    await database.status(f'DROP TABLE "{schema}"."entity_address_unified_20261222"')


async def _assert_hyphenated_sibling_conflict(database: Any, schema: str, unique_id: str) -> None:
    """Verify hyphenated import_id on a newer sibling matches normalized unique_id and fails closed."""
    partial_mode = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    hyphenated_id = f"2026-12-22-{unique_id[8:]}"
    await database.status(
        f'INSERT INTO "{schema}".import_run VALUES '
        f"('run_hyphen', 'entity-address-unified', 'failed', '{hyphenated_id}', "
        "TIMESTAMP '2026-12-22 10:02:00', '{}'::jsonb)"
    )
    await _assert_cleanup_skipped(
        database,
        schema,
        {
            "refresh_mode": partial_mode,
            "_control_attempt_id": "run_1:att_b",
            "_control_attempt_started_at": "2026-12-22T10:01:00Z",
        },
        import_date=unique_id,
        run_id="run_1",
        is_attempt_unique=True,
        expected_reason="superseded_by_newer_attempt",
    )
    await database.status(f"DELETE FROM \"{schema}\".import_run WHERE run_id = 'run_hyphen'")


async def _assert_controlled_currency_guards(database: Any, schema: str) -> None:
    """Verify incomplete identity, supersession, missing row, and hyphenated sibling conflicts fail closed."""
    unique_id = "20261222uaaaabbbbcc"
    partial_mode = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    await _create_import_run_table(database, schema)
    await database.status(
        f'INSERT INTO "{schema}".import_run VALUES '
        f"('run_1', 'entity-address-unified', 'running', '{unique_id}', TIMESTAMP '2026-12-22 10:00:00', "
        '\'{"attempt_id": "run_1:att_b", "attempt_started_at": "2026-12-22T10:01:00Z"}\'::jsonb)'
    )
    await database.status(f'CREATE TABLE "{schema}"."entity_address_unified_{unique_id}" (id int)')
    await _assert_shared_names_fail_closed(database, schema)
    skip_cases = (
        ("run_1", {"refresh_mode": partial_mode, "_control_attempt_id": "run_1:att_b"}, "incomplete_attempt_identity"),
        (
            "run_1",
            {"refresh_mode": partial_mode, "_control_attempt_started_at": "2026-12-22T10:01:00Z"},
            "incomplete_attempt_identity",
        ),
        (
            "run_1",
            {
                "refresh_mode": partial_mode,
                "_control_attempt_id": "run_1:att_a",
                "_control_attempt_started_at": "2026-12-22T10:00:00Z",
            },
            "superseded_by_newer_attempt",
        ),
        (
            "run_ghost",
            {
                "refresh_mode": partial_mode,
                "_control_attempt_id": "run_ghost:att_1",
                "_control_attempt_started_at": "2026-12-22T10:00:00Z",
            },
            "run_row_missing",
        ),
    )
    for run_id, ctx_by_field, expected_reason in skip_cases:
        await _assert_cleanup_skipped(
            database,
            schema,
            ctx_by_field,
            import_date=unique_id,
            run_id=run_id,
            is_attempt_unique=True,
            expected_reason=expected_reason,
        )
    await _assert_hyphenated_sibling_conflict(database, schema, unique_id)


async def _assert_override_suffixes_refused(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
    id_b: str,
    stage_b: str,
) -> None:
    """Exact, uppercase, and 26-char Base32 overrides are all refused without dropping occupied stages."""
    protected_suffix = "mfrggzdfmztwq2lknnvg633pnf"
    protected_stage = f"entity_address_unified_{protected_suffix}"
    await database.status(f'CREATE TABLE "{schema}"."{protected_stage}" (id int)')
    try:
        for override_id, target_stage in (
            (id_b, stage_b),
            (id_b.upper(), stage_b.upper()),
            (protected_suffix, protected_stage),
        ):
            override_ctx_by_field: dict[str, Any] = {"context": {}}
            monkeypatch.setenv("HLTHPRT_IMPORT_ID_OVERRIDE", override_id)
            scratch_cleanup.initialize_startup_import_date(native, override_ctx_by_field)
            scratch_cleanup.bind_ordinary_attempt_import_date(native, override_ctx_by_field, {})
            async with scratch_cleanup.ordinary_build_scope(
                native, override_ctx_by_field["context"], db_schema=schema, import_date=override_id, run_id=""
            ):
                with pytest.raises(RuntimeError, match="name occupied"):
                    await preparation_admission.create_stage_sql(
                        schema, target_stage, f'CREATE TABLE "{schema}"."{target_stage.lower()}" (id int)'
                    )
    finally:
        monkeypatch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
        await database.status(f'DROP TABLE "{schema}"."{protected_stage}"')


async def _assert_two_uncontrolled_workers_isolated(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Two uncontrolled CLI workers get distinct attempt-unique stages; overrides cannot clobber occupied stages."""
    monkeypatch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE", raising=False)
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_RAW_STAGE", raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    worker_a_by_field: dict[str, Any] = {"context": {}}
    worker_b_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, worker_a_by_field)
    scratch_cleanup.initialize_startup_import_date(native, worker_b_by_field)
    scratch_cleanup.bind_ordinary_attempt_import_date(native, worker_a_by_field, {})
    scratch_cleanup.bind_ordinary_attempt_import_date(native, worker_b_by_field, {})
    id_a, id_b = worker_a_by_field["import_date"], worker_b_by_field["import_date"]
    assert id_a != id_b and scratch_cleanup.is_attempt_unique_import_date(id_a)
    assert scratch_cleanup.is_attempt_unique_import_date(id_b)
    stage_a, stage_b = f"entity_address_unified_{id_a}", f"entity_address_unified_{id_b}"
    worker_a_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    worker_b_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL

    async with scratch_cleanup.ordinary_build_scope(
        native, worker_b_by_field["context"], db_schema=schema, import_date=id_b, run_id=""
    ):
        await preparation_admission.create_stage_sql(schema, stage_b, f'CREATE TABLE "{schema}"."{stage_b}" (id int)')
        await _assert_override_suffixes_refused(monkeypatch, database, schema, id_b, stage_b)
    with pytest.raises(RuntimeError, match="worker A abort"):
        async with scratch_cleanup.ordinary_build_scope(
            native, worker_a_by_field["context"], db_schema=schema, import_date=id_a, run_id=""
        ):
            await preparation_admission.create_stage_sql(
                schema, stage_a, f'CREATE TABLE "{schema}"."{stage_a}" (id int)'
            )
            raise RuntimeError("worker A abort")
    assert worker_a_by_field["context"]["scratch_cleanup"]["dropped"] == [stage_a]
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{stage_a}") is False
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{stage_b}") is True
    await database.status(f'DROP TABLE "{schema}"."{stage_b}"')


async def _assert_bound_transaction_collision_protection(database: Any, schema: str) -> None:
    """Bound outer transactions still enforce collision refusal and advisory-locked compaction swaps."""
    unique_id = scratch_cleanup.new_ordinary_attempt_import_date()
    stage_name = f"entity_address_unified_{unique_id}"
    compact_name = f"{stage_name}_compact"
    bound_ctx_by_field: dict[str, Any] = {"_ordinary_unique_import_date": unique_id}
    async with database.transaction():
        async with scratch_cleanup.ordinary_build_scope(
            native, bound_ctx_by_field, db_schema=schema, import_date=unique_id, run_id="", is_attempt_unique=True
        ):
            await preparation_admission.create_stage_sql(
                schema, stage_name, f'CREATE TABLE "{schema}"."{stage_name}" (id int)'
            )
            with pytest.raises(RuntimeError, match="name occupied"):
                await preparation_admission.create_stage_sql(
                    schema, stage_name, f'CREATE TABLE "{schema}"."{stage_name}" (id int)'
                )
            await preparation_admission.create_stage_sql(
                schema, compact_name, f'CREATE TABLE "{schema}"."{compact_name}" (id int)'
            )
            await database.status("SET LOCAL lock_timeout = '150ms';")
            await preparation_admission.replace_compacted_stage(schema, stage_name, compact_name, bound_ctx_by_field)
            assert await database.scalar("SELECT current_setting('lock_timeout')") == "150ms"
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{stage_name}") is True
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{compact_name}") is False
    await database.status(f'DROP TABLE "{schema}"."{stage_name}"')


async def _assert_protected_targets_never_dropped(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Protected live, rollback (*_old), and retained tables are rejected before DROP TABLE IF EXISTS."""
    await database.status(f'INSERT INTO "{schema}"."entity_address_unified_old" VALUES (42)')
    monkeypatch.setenv("HLTHPRT_IMPORT_ID_OVERRIDE", "old")
    try:
        old_cls = native.make_class(native.EntityAddressUnified, "old", schema_override=schema)
        for target_name in (
            "entity_address_unified",
            "entity_address_unified_old",
            "entity_address_unified_retained_abc123",
        ):
            with pytest.raises(RuntimeError, match="protected entity-address relation"):
                await preparation_admission.create_stage_sql(
                    schema, target_name, f'CREATE TABLE "{schema}"."{target_name}" (id int)'
                )
        with pytest.raises(RuntimeError, match="protected entity-address relation"):
            await preparation_admission.create_stage_table(schema, old_cls)
        with pytest.raises(RuntimeError, match="protected entity-address relation"):
            await preparation_admission.drop_stage(schema, "entity_address_unified_old")
        for reused_target in (
            "entity_address_unified",
            "entity_address_unified_old",
            "entity_address_unified_retained_abc123",
            "entity_address_unified_mfrggzdfmztwq2lknnvg633pnf",
        ):
            with pytest.raises(RuntimeError, match="Refusing to reuse protected"):
                scratch_cleanup.require_reusable_stage_target(native, schema, reused_target)
        assert await database.scalar(f'SELECT COUNT(*) FROM "{schema}"."entity_address_unified_old"') == 1
    finally:
        monkeypatch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
        await database.status(f'DELETE FROM "{schema}"."entity_address_unified_old"')


async def _assert_reuse_stage_rebuilds_support_tables(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """REUSE_STAGE=1 rebuilds active ordinary support/helper tables while refusing main, Base32, and foreign ones."""
    unique_id = scratch_cleanup.new_ordinary_attempt_import_date()
    foreign_id = scratch_cleanup.new_ordinary_attempt_import_date()
    base32_id = "mfrggzdfmztwq2lknnvg633pnf"
    main_cls = native.make_class(native.EntityAddressUnified, unique_id, schema_override=schema)
    support_cls = native.make_class(native.EntityAddressEvidence, unique_id, schema_override=schema)
    base32_support_cls = native.make_class(native.EntityAddressEvidence, base32_id, schema_override=schema)
    foreign_support_cls = native.make_class(native.EntityAddressEvidence, foreign_id, schema_override=schema)
    helper_name = f"entity_address_unified_{unique_id}_evidence"
    base32_helper = f"entity_address_unified_{base32_id}_evidence"
    foreign_helper = f"entity_address_unified_{foreign_id}_evidence"
    seeded_tables = (
        main_cls.__tablename__,
        support_cls.__tablename__,
        base32_support_cls.__tablename__,
        foreign_support_cls.__tablename__,
        helper_name,
        base32_helper,
        foreign_helper,
    )
    for table_name in seeded_tables:
        await database.status(f'CREATE TABLE "{schema}"."{table_name}" (id int)')
    monkeypatch.setenv("HLTHPRT_IMPORT_ID_OVERRIDE", unique_id)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE", "1")
    try:
        resume_ctx_by_field: dict[str, Any] = {"context": {}}
        scratch_cleanup.initialize_startup_import_date(native, resume_ctx_by_field)
        async with scratch_cleanup.ordinary_build_scope(
            native, resume_ctx_by_field["context"], db_schema=schema, import_date=unique_id, run_id=""
        ):
            scratch_cleanup.bind_ordinary_attempt_import_date(native, resume_ctx_by_field, {})
            for refused_cls in (main_cls, base32_support_cls, foreign_support_cls):
                with pytest.raises(RuntimeError, match="name occupied"):
                    await preparation_admission.create_stage_table(schema, refused_cls)
            for refused_sql in (main_cls.__tablename__, base32_helper, foreign_helper):
                with pytest.raises(RuntimeError, match="name occupied"):
                    await preparation_admission.create_stage_sql(
                        schema, refused_sql, f'CREATE TABLE "{schema}"."{refused_sql}" (id int)'
                    )
            await preparation_admission.create_stage_table(schema, support_cls)
            await preparation_admission.create_stage_sql(
                schema, helper_name, f'CREATE TABLE "{schema}"."{helper_name}" (id int)'
            )
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{support_cls.__tablename__}")
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{helper_name}")
    finally:
        monkeypatch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
        monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE", raising=False)
        for table_name in seeded_tables:
            await database.status(f'DROP TABLE IF EXISTS "{schema}"."{table_name}"')


def _assert_controlled_job_copy_suffixes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Controlled worker copies get distinct suffixes; caller overrides and reuse_raw_stage stay preserved."""
    monkeypatch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE", raising=False)
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_RAW_STAGE", raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    worker_ctx_by_field: dict[str, Any] = {"context": {}}
    startup_date = scratch_cleanup.initialize_startup_import_date(native, worker_ctx_by_field)
    first_job_by_field = control_lifecycle._isolated_control_job_context(worker_ctx_by_field, "ctrl_run_1")
    second_job_by_field = control_lifecycle._isolated_control_job_context(worker_ctx_by_field, "ctrl_run_2")
    scratch_cleanup.bind_ordinary_attempt_import_date(native, first_job_by_field, {})
    scratch_cleanup.bind_ordinary_attempt_import_date(native, second_job_by_field, {})
    assert first_job_by_field["import_date"] != second_job_by_field["import_date"]
    assert startup_date not in {first_job_by_field["import_date"], second_job_by_field["import_date"]}
    assert scratch_cleanup.effective_import_date(first_job_by_field) == first_job_by_field["import_date"]

    custom_ctx_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, custom_ctx_by_field)
    custom_ctx_by_field["import_date"] = "pdncustom2026"
    scratch_cleanup.bind_ordinary_attempt_import_date(native, custom_ctx_by_field, {})
    assert custom_ctx_by_field["import_date"] == "pdncustom2026"
    reuse_job_by_field = control_lifecycle._isolated_control_job_context(worker_ctx_by_field, "reuse_run")
    reuse_job_by_field["context"]["stage_prepared"] = True
    reuse_job_by_field["context"]["_active_import_date"] = first_job_by_field["import_date"]
    scratch_cleanup.bind_ordinary_attempt_import_date(native, reuse_job_by_field, {"reuse_raw_stage": True})
    assert reuse_job_by_field["import_date"] == startup_date
    assert reuse_job_by_field["context"]["stage_prepared"] is False

    # Controlled job after a prior CLI build on the same worker never inherits the CLI suffix or ledger.
    cli_done_worker_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, cli_done_worker_by_field)
    cli_job_by_field = {**cli_done_worker_by_field}
    scratch_cleanup.bind_ordinary_attempt_import_date(native, cli_job_by_field, {})
    cli_id = cli_job_by_field["import_date"]
    cli_done_worker_by_field["context"]["stage_prepared"] = True
    cli_done_worker_by_field["context"]["run"] = 1
    ctrl_after_cli_by_field = control_lifecycle._isolated_control_job_context(
        cli_done_worker_by_field, "ctrl_after_cli"
    )
    scratch_cleanup.bind_ordinary_attempt_import_date(native, ctrl_after_cli_by_field, {})
    assert ctrl_after_cli_by_field["import_date"] != cli_id
    assert ctrl_after_cli_by_field["context"]["stage_prepared"] is False
    assert ctrl_after_cli_by_field["context"]["run"] == 0


async def _assert_succeeded_second_partial_retires_first(
    database: Any,
    schema: str,
    cli_worker_by_field: dict[str, Any],
    retry_stage: str,
) -> None:
    """Succeeding second partial job supersedes and drops job 1's completed stage cleanly."""
    third_copy_by_field = {**cli_worker_by_field}
    third_copy_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    async with scratch_cleanup.ordinary_build_scope(
        native,
        third_copy_by_field["context"],
        db_schema=schema,
        import_date=third_copy_by_field["import_date"],
        run_id="",
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, third_copy_by_field, {})
        third_id = third_copy_by_field["import_date"]
        third_stage = f"entity_address_unified_{third_id}"
        await preparation_admission.create_stage_sql(
            schema, third_stage, f'CREATE TABLE "{schema}"."{third_stage}" (id int)'
        )
        third_copy_by_field["context"]["stage_prepared"] = True
        third_copy_by_field["context"]["run"] = 2
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{retry_stage}") is False
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{third_stage}") is True
    assert scratch_cleanup.effective_import_date(cli_worker_by_field) == third_id
    await database.status(f'DROP TABLE "{schema}"."{third_stage}"')


async def _assert_failed_second_partial_restores_first(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
    cli_worker_by_field: dict[str, Any],
    retry_id: str,
    retry_stage: str,
) -> None:
    """Failed early/late second jobs via real process_data preserve job 1's full context for shutdown."""
    retry_scope = f"{retry_stage}_pd_live_locations"
    cli_worker_by_field["context"].update(
        publish_requested=True,
        test_mode=False,
        serving_only_refresh=True,
        address_alias_generation=7,
        partial_provider_directory_coordinate_scope_table=retry_scope,
    )
    monkeypatch.setattr(native.serving_recovery, "resume_address", AsyncMock(return_value=None))
    with pytest.raises(ValueError, match="Unsupported entity-address-unified refresh_mode"):
        await native.process_data({**cli_worker_by_field}, {"refresh_mode": "invalid-mode"})
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{retry_stage}") is True
    assert cli_worker_by_field["context"]["run"] == 1
    assert cli_worker_by_field["context"]["publish_requested"] is True

    second_copy_by_field = {**cli_worker_by_field}
    second_copy_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    with pytest.raises(RuntimeError, match="partial job2 fail"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            second_copy_by_field["context"],
            db_schema=schema,
            import_date=second_copy_by_field["import_date"],
            run_id="",
        ):
            second_copy_by_field["context"].update(test_mode=True, publish_requested=False, address_alias_generation=99)
            scratch_cleanup.bind_ordinary_attempt_import_date(native, second_copy_by_field, {})
            second_id = second_copy_by_field["import_date"]
            assert second_id != retry_id
            second_stage = f"entity_address_unified_{second_id}"
            second_copy_by_field["context"]["partial_provider_directory_coordinate_scope_table"] = (
                f"{second_stage}_pd_live_locations"
            )
            await preparation_admission.create_stage_sql(
                schema, second_stage, f'CREATE TABLE "{schema}"."{second_stage}" (id int)'
            )
            raise RuntimeError("partial job2 fail")
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{second_stage}") is False
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{retry_stage}") is True
    assert scratch_cleanup.effective_import_date(cli_worker_by_field) == retry_id
    assert cli_worker_by_field["context"]["publish_requested"] is True
    assert cli_worker_by_field["context"]["test_mode"] is False
    assert cli_worker_by_field["context"]["address_alias_generation"] == 7
    assert cli_worker_by_field["context"]["partial_provider_directory_coordinate_scope_table"] == retry_scope
    assert cli_worker_by_field["context"]["run"] == 1 and cli_worker_by_field["context"]["stage_prepared"] is True
    await _assert_succeeded_second_partial_retires_first(database, schema, cli_worker_by_field, retry_stage)


async def _assert_cli_shallow_copy_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Verify ARQ shallow-copied CLI retry publishes the retry suffix and failed partial job 2 restores job 1."""
    _assert_controlled_job_copy_suffixes(monkeypatch)
    cli_worker_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, cli_worker_by_field)

    failed_copy_by_field = {**cli_worker_by_field}
    failed_copy_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    with pytest.raises(RuntimeError, match="first try fail"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            failed_copy_by_field["context"],
            db_schema=schema,
            import_date=failed_copy_by_field["import_date"],
            run_id="",
        ):
            scratch_cleanup.bind_ordinary_attempt_import_date(native, failed_copy_by_field, {})
            failed_stage = f"entity_address_unified_{failed_copy_by_field['import_date']}"
            await preparation_admission.create_stage_sql(
                schema, failed_stage, f'CREATE TABLE "{schema}"."{failed_stage}" (id int)'
            )
            raise RuntimeError("first try fail")
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{failed_stage}") is False

    retry_copy_by_field = {**cli_worker_by_field}
    retry_copy_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    async with scratch_cleanup.ordinary_build_scope(
        native,
        retry_copy_by_field["context"],
        db_schema=schema,
        import_date=retry_copy_by_field["import_date"],
        run_id="",
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, retry_copy_by_field, {})
        retry_id = retry_copy_by_field["import_date"]
        retry_stage = f"entity_address_unified_{retry_id}"
        await preparation_admission.create_stage_sql(
            schema, retry_stage, f'CREATE TABLE "{schema}"."{retry_stage}" (id int)'
        )
        retry_copy_by_field["context"]["stage_prepared"] = True
        retry_copy_by_field["context"]["run"] = 1
    assert scratch_cleanup.effective_import_date(cli_worker_by_field) == retry_id
    await _assert_failed_second_partial_restores_first(
        monkeypatch, database, schema, cli_worker_by_field, retry_id, retry_stage
    )


async def _assert_outer_transaction_cleanup_skip(database: Any, schema: str) -> None:
    """Verify outer-transaction aborts record outer_transaction_active directly without spawning a child task."""
    unique_id = "20261222uddddeeeeff"
    stage_name = f"entity_address_unified_{unique_id}"
    await database.status(f'CREATE TABLE "{schema}"."{stage_name}" (id int)')
    tx_ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
    }
    async with database.transaction():
        with pytest.raises(RuntimeError, match="in outer tx"):
            async with scratch_cleanup.ordinary_build_scope(
                native,
                tx_ctx_by_field,
                db_schema=schema,
                import_date=unique_id,
                run_id="",
                is_attempt_unique=True,
            ) as ledger:
                assert ledger is not None
                ledger.register(native, schema, stage_name, role="stage")
                raise RuntimeError("in outer tx")
    assert tx_ctx_by_field["scratch_cleanup"]["skipped_reason"] == "outer_transaction_active"
    await database.status(f'DROP TABLE "{schema}"."{stage_name}"')


async def _assert_busy_scope_lock_retry(database: Any, schema: str) -> None:
    """Verify tracked creation retries across a brief scope lock held on another connection."""
    unique_id = "20261222uddddeeeeff"
    stage_name = f"entity_address_unified_{unique_id}"
    blocker_db = database_for_dsn(_resolve_test_dsn())
    await blocker_db.connect()
    try:
        lock_held = asyncio.Event()

        async def _hold_lock() -> None:
            async with blocker_db.transaction():
                assert await scratch_cleanup.has_scratch_scope_lock(blocker_db, schema, unique_id, exclusive=True)
                lock_held.set()
                await asyncio.sleep(0.12)

        holder = asyncio.create_task(_hold_lock())
        await lock_held.wait()
        retry_ctx_by_field: dict[str, Any] = {}
        async with scratch_cleanup.ordinary_build_scope(
            native,
            retry_ctx_by_field,
            db_schema=schema,
            import_date=unique_id,
            run_id="",
            is_attempt_unique=True,
        ):
            await preparation_admission.create_stage_sql(
                schema, stage_name, f'CREATE TABLE "{schema}"."{stage_name}" (id int)'
            )
        await holder
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{stage_name}") is True
        await database.status(f'DROP TABLE "{schema}"."{stage_name}"')
    finally:
        await blocker_db.disconnect()


async def _assert_current_attempt_drops(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> dict[str, Any]:
    """Verify a current unique attempt drops only its own scratch in priority order and keeps live tables."""
    unique_id = "20261222uaaaabbbbcc"
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
        "_control_attempt_id": "run_1:att_b",
        "_control_attempt_started_at": "2026-12-22T10:01:00Z",
    }
    owned_entries = (
        (f"entity_address_unified_{unique_id}", "stage"),
        (f"entity_address_unified_{unique_id}_raw", "raw"),
        (f"entity_address_unified_{unique_id}_pd_replacement", "helper"),
        ("entity_address_unified", "stage"),
        ("entity_address_unified_old", "helper"),
        ("entity_address_unified_retained_abc123", "helper"),
    )
    with pytest.raises(RuntimeError, match="current fail"):
        async with scratch_cleanup.ordinary_build_scope(
            native, ctx_by_field, db_schema=schema, import_date=unique_id, run_id="run_1", is_attempt_unique=True
        ) as ledger:
            assert ledger is not None
            ctx_by_field.update(stage_prepared=True, stage_indexes_prepared=True, run=1)
            for name, role in owned_entries:
                if name.startswith(f"entity_address_unified_{unique_id}_"):
                    await database.status(f'CREATE TABLE "{schema}"."{name}" (id int)')
                ledger.register(native, schema, name, role=role)
            raise RuntimeError("current fail")
    assert ctx_by_field["stage_prepared"] is False and ctx_by_field["run"] == 0
    assert ctx_by_field["scratch_cleanup"]["dropped"] == [
        f"entity_address_unified_{unique_id}_pd_replacement",
        f"entity_address_unified_{unique_id}_raw",
        f"entity_address_unified_{unique_id}",
    ]
    for protected in ("entity_address_unified", "entity_address_unified_old", "entity_address_unified_retained_abc123"):
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{protected}") is True
    return ctx_by_field


async def _assert_sequential_context_reset(
    schema: str,
    ctx_by_field: dict[str, Any],
) -> None:
    """Verify reused contexts get a fresh ledger and failed SQL creation is never registered."""
    unique_id = "20261222uaaaabbbbcc"
    ctx_by_field["cutover_committed"] = True
    ctx_by_field["cutover_commit_state"] = "committed"
    with pytest.raises(Exception):
        async with scratch_cleanup.ordinary_build_scope(
            native, ctx_by_field, db_schema=schema, import_date=unique_id, run_id="run_1", is_attempt_unique=True
        ) as fresh_ledger:
            assert fresh_ledger is not None and not fresh_ledger.all_disarmed
            assert "cutover_committed" not in ctx_by_field
            await preparation_admission.create_stage_sql(
                schema, f"entity_address_unified_{unique_id}_bad", "CREATE TABLE invalid syntax (("
            )
    assert f"entity_address_unified_{unique_id}_bad" not in ctx_by_field["_ordinary_scratch_ledger"].owned_by_name


@pytest.mark.asyncio
async def test_pre_cutover_scratch_cleanup_attempt_safety_on_postgres(monkeypatch: pytest.MonkeyPatch):
    """Abort cleanup enforces attempt-unique isolation, per-drop currency, lock retry, and sequential resets."""
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_scratch_clean_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    try:
        for protected in (
            "entity_address_unified",
            "entity_address_unified_old",
            "entity_address_unified_retained_abc123",
        ):
            await database.status(f'CREATE TABLE "{schema}"."{protected}" (id int)')
        await _assert_fail_closed_without_import_run(database, schema)
        await _assert_controlled_currency_guards(database, schema)
        await _assert_two_uncontrolled_workers_isolated(monkeypatch, database, schema)
        await _assert_bound_transaction_collision_protection(database, schema)
        await _assert_protected_targets_never_dropped(monkeypatch, database, schema)
        await _assert_reuse_stage_rebuilds_support_tables(monkeypatch, database, schema)
        await _assert_cli_shallow_copy_lifecycle(monkeypatch, database, schema)
        await _assert_outer_transaction_cleanup_skip(database, schema)
        await _assert_busy_scope_lock_retry(database, schema)
        reusable_ctx_by_field = await _assert_current_attempt_drops(monkeypatch, database, schema)
        await _assert_sequential_context_reset(schema, reusable_ctx_by_field)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_secondary_cancellation_during_cleanup_preserves_original_error(monkeypatch: pytest.MonkeyPatch):
    """A cancellation arriving during cleanup drains cleanup and preserves the original RuntimeError."""
    cleanup_started = asyncio.Event()
    cleanup_finished = asyncio.Event()

    async def slow_cleanup(_native, _ledger, _context, _targets):
        cleanup_started.set()
        await asyncio.sleep(0.05)
        cleanup_finished.set()
        return {"dropped": ["entity_address_unified_20261222"], "leftover": [], "skipped_reason": None}

    monkeypatch.setattr(scratch_cleanup, "_execute_abort_cleanup", slow_cleanup)
    ctx_by_field: dict[str, Any] = {"refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL}

    async def run_and_fail():
        async with scratch_cleanup.ordinary_build_scope(
            native, ctx_by_field, db_schema="mrf", import_date="20261222", run_id="run_1"
        ) as ledger:
            assert ledger is not None
            ledger.register(native, "mrf", "entity_address_unified_20261222", role="stage")
            raise RuntimeError("triggering failure")

    worker = asyncio.create_task(run_and_fail())
    await asyncio.wait_for(cleanup_started.wait(), timeout=2)
    worker.cancel()
    with pytest.raises(RuntimeError, match="triggering failure"):
        await worker
    assert cleanup_finished.is_set()
    assert ctx_by_field["scratch_cleanup"]["dropped"] == ["entity_address_unified_20261222"]


@pytest.mark.asyncio
async def test_repeated_cancellation_during_cleanup_still_restores_completed_context(monkeypatch: pytest.MonkeyPatch):
    """A second cancellation during cancellation-triggered cleanup still restores job 1's completed context."""
    cleanup_started = asyncio.Event()
    cleanup_finished = asyncio.Event()

    async def slow_cleanup(_native, _ledger, _context, _targets):
        cleanup_started.set()
        await asyncio.sleep(0.05)
        cleanup_finished.set()
        return {"dropped": ["entity_address_unified_job2"], "leftover": [], "skipped_reason": None}

    monkeypatch.setattr(scratch_cleanup, "_execute_abort_cleanup", slow_cleanup)
    prior_ledger = scratch_cleanup.OrdinaryScratchLedger(
        db_schema="mrf", import_date="20261222u1111111111", run_id="", is_attempt_unique=True
    )
    ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
        "run": 1,
        "stage_prepared": True,
        "publish_requested": True,
        "test_mode": False,
        "_active_import_date": "20261222u1111111111",
        "_ordinary_scratch_ledger": prior_ledger,
        "phase_timings": {"agg": {"rows": 1000}},
    }

    async def cancel_job2():
        async with scratch_cleanup.ordinary_build_scope(
            native,
            ctx_by_field,
            db_schema="mrf",
            import_date="20261222u2222222222",
            run_id="",
            is_attempt_unique=True,
        ) as ledger:
            assert ledger is not None
            ledger.register(native, "mrf", "entity_address_unified_job2", role="stage")
            ctx_by_field.update(publish_requested=False, test_mode=True, _active_import_date="20261222u2222222222")
            ctx_by_field["phase_timings"]["agg"]["rows"] = 9999
            raise asyncio.CancelledError("first cancel")

    worker = asyncio.create_task(cancel_job2())
    await asyncio.wait_for(cleanup_started.wait(), timeout=2)
    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker
    assert cleanup_finished.is_set()
    assert ctx_by_field["run"] == 1 and ctx_by_field["stage_prepared"] is True
    assert ctx_by_field["publish_requested"] is True and ctx_by_field["test_mode"] is False
    assert ctx_by_field["_active_import_date"] == "20261222u1111111111"
    assert ctx_by_field["_ordinary_scratch_ledger"] is prior_ledger
    assert ctx_by_field["phase_timings"] == {"agg": {"rows": 1000}}


def test_pre_cutover_cleanup_disarmed_for_handoff_prepare_committed_and_uncertain_states(
    monkeypatch: pytest.MonkeyPatch,
):
    """Selection honors ImportCancelledError, stage_reused, prepare_only, handoff, committing, and committed states."""
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    ledger = scratch_cleanup.OrdinaryScratchLedger(db_schema="mrf", import_date="20261222", run_id="run_1")
    ledger.register(native, "mrf", "entity_address_unified_20261222", role="stage")
    ledger.register(native, "mrf", "entity_address_evidence_20261222", role="support")
    ledger.register(native, "mrf", "entity_address_unified_20261222_pd_live_locations", role="helper")

    full_ctx_by_field = {"refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_FULL, "run": 1}
    assert scratch_cleanup.select_tables_to_drop(native, ledger, full_ctx_by_field, RuntimeError("lock timeout")) == [
        ("entity_address_unified_20261222_pd_live_locations", "helper")
    ]
    assert len(scratch_cleanup.select_tables_to_drop(native, ledger, full_ctx_by_field, LowFreeSpaceError("disk"))) == 3
    assert (
        len(scratch_cleanup.select_tables_to_drop(native, ledger, full_ctx_by_field, ImportCancelledError("cancel")))
        == 3
    )

    reused_ctx_by_field = {**full_ctx_by_field, "stage_reused": True}
    assert scratch_cleanup.select_tables_to_drop(native, ledger, reused_ctx_by_field, LowFreeSpaceError("disk")) == [
        ("entity_address_unified_20261222_pd_live_locations", "helper")
    ]
    scratch_cleanup.record_swap_started(
        native, "mrf", "entity_address_unified_20261222", "entity_address_unified_20261222_compact", reused_ctx_by_field
    )
    assert "entity_address_unified_20261222_compact" not in ledger.owned_by_name

    partial_ctx_by_field = {"refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL, "run": 1}
    committing_ctx_by_field = {**partial_ctx_by_field, "cutover_commit_state": "committing"}
    assert scratch_cleanup.select_tables_to_drop(native, ledger, committing_ctx_by_field, RuntimeError("ack")) == [
        ("entity_address_unified_20261222_pd_live_locations", "helper")
    ]

    committed_ctx_by_field = {**partial_ctx_by_field, "cutover_commit_state": "committed", "cutover_committed": True}
    assert scratch_cleanup.select_tables_to_drop(native, ledger, committed_ctx_by_field, RuntimeError("post")) == []

    ledger.disarm_stage_and_support("protected_publication_handoff")
    assert scratch_cleanup.select_tables_to_drop(native, ledger, partial_ctx_by_field, LowFreeSpaceError("disk")) == [
        ("entity_address_unified_20261222_pd_live_locations", "helper")
    ]

    admission_var: Any = preparation_admission._ADMISSION
    admission_token = admission_var.set(object())
    try:
        assert scratch_cleanup.is_ordinary_cleanup_active(native) is False
    finally:
        admission_var.reset(admission_token)


def _configure_guarded_publish_harness(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[tuple[str, str]] = []
    _mock_shutdown_dependencies(monkeypatch, events)

    @asynccontextmanager
    async def selected(*_args, **_kwargs):
        yield _example_bindings()

    monkeypatch.setattr(native, "selected_publication_dependencies", selected)
    monkeypatch.setattr(import_free_space, "POLL_SECONDS", 0.01)
    monkeypatch.setenv(import_free_space.FREE_SPACE_PATH_SETTING, "/synthetic/disk")
    monkeypatch.setenv(import_free_space.MIN_FREE_BYTES_SETTING, "100")


@pytest.mark.asyncio
async def test_publish_free_space_guard_aborts_pre_cutover(monkeypatch: pytest.MonkeyPatch):
    """Pre-cutover finalization aborts on low disk and triggers cleanup before cutover."""
    _configure_guarded_publish_harness(monkeypatch)
    readings = iter([500, 500, 50, 50])
    monkeypatch.setattr(import_free_space.shutil, "disk_usage", lambda _p: SimpleNamespace(free=next(readings, 50)))
    cleanup_calls: list[tuple[str, type[BaseException]]] = []

    async def fake_cleanup(_native, context, error):
        cleanup_calls.append((str(context.get("refresh_mode")), type(error)))
        return {"dropped": ["entity_address_unified_20261222"], "leftover": [], "skipped_reason": None}

    async def slow_indexes(*_args, **_kwargs):
        await asyncio.sleep(10)

    cutover_mock = AsyncMock()
    monkeypatch.setattr(scratch_cleanup, "cleanup_on_abort", fake_cleanup)
    monkeypatch.setattr(native, "_create_stage_indexes", slow_indexes)
    monkeypatch.setattr(native, "_publish_staged_entity_address_tables", cutover_mock)

    abort_ctx_by_field = _shutdown_context(refresh_mode=native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL)
    with pytest.raises(LowFreeSpaceError):
        await native.publish_entity_address_unified_generation(abort_ctx_by_field)
    cutover_mock.assert_not_awaited()
    assert cleanup_calls == [(native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL, LowFreeSpaceError)]


@pytest.mark.asyncio
async def test_publish_leaves_cutover_unguarded_and_respects_bound_sessions(monkeypatch: pytest.MonkeyPatch):
    """Cutover completes unguarded during low disk, and bound sessions avoid child tasks."""
    _configure_guarded_publish_harness(monkeypatch)
    phase_state_by_key = {"in_cutover": False}
    monkeypatch.setattr(
        import_free_space.shutil,
        "disk_usage",
        lambda _p: SimpleNamespace(free=10 if phase_state_by_key["in_cutover"] else 500),
    )
    monkeypatch.setattr(native, "_create_stage_indexes", AsyncMock())

    async def cutover_during_low_disk(*_args, **_kwargs):
        phase_state_by_key["in_cutover"] = True
        await asyncio.sleep(0.03)

    monkeypatch.setattr(native, "_publish_staged_entity_address_tables", cutover_during_low_disk)
    commit_ctx_by_field = _shutdown_context(refresh_mode=native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL)
    await native.publish_entity_address_unified_generation(commit_ctx_by_field)
    assert phase_state_by_key["in_cutover"] is True

    caller_task = asyncio.current_task()
    observed_tasks: list[asyncio.Task | None] = []

    async def record_index_task(index_name, *_args, **_kwargs):
        observed_tasks.append((index_name, asyncio.current_task()))

    monkeypatch.setattr(native, "_build_stage_index", record_index_task)
    monkeypatch.setattr(native, "_publish_staged_entity_address_tables", AsyncMock())
    monkeypatch.setattr(native.db, "_transaction_binding", lambda: object(), raising=False)
    # Bound sessions still run real _run_stage_index_statements serially in the owning task.
    await native._run_stage_index_statements(
        [("idx_a", "SELECT 1"), ("idx_b", "SELECT 1")],
        {},
        4,
        [],
    )
    assert observed_tasks == [("idx_a", caller_task), ("idx_b", caller_task)]

    # Bound sessions still enforce initial disk-floor protection before finalization.
    monkeypatch.setattr(import_free_space.shutil, "disk_usage", lambda _p: SimpleNamespace(free=10))
    bound_low_ctx_by_field = _shutdown_context(
        refresh_mode=native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    )
    with pytest.raises(LowFreeSpaceError):
        await native.publish_entity_address_unified_generation(bound_low_ctx_by_field)

    monkeypatch.setattr(import_free_space.shutil, "disk_usage", lambda _p: SimpleNamespace(free=500))
    observed_tasks.clear()

    async def record_stage_task(*_args, **_kwargs):
        observed_tasks.append(("finalize", asyncio.current_task()))

    monkeypatch.setattr(native, "_create_stage_indexes", record_stage_task)
    bound_ctx_by_field = _shutdown_context(refresh_mode=native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL)
    await native.publish_entity_address_unified_generation(bound_ctx_by_field)
    assert observed_tasks == [("finalize", caller_task)]


async def _assert_parallel_abort_defers_to_ledger(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Verify parallel replacement abort skips direct discard and lets the active ledger drop rep_heap."""
    unique_id = "20261222ueeeebbbbcc"
    discard_mock = AsyncMock()
    monkeypatch.setattr(replacement, "_discard_partial_replacement_heap", discard_mock)
    monkeypatch.setattr(
        replacement, "_execute_coordinator_parallel_passes", AsyncMock(side_effect=RuntimeError("copy fail"))
    )
    await database.status(
        f'INSERT INTO "{schema}".import_run VALUES '
        f"('run_par', 'entity-address-unified', 'running', '{unique_id}', TIMESTAMP '2026-12-22 10:10:00', "
        '\'{"attempt_id": "run_par:att_1", "attempt_started_at": "2026-12-22T10:10:00Z"}\'::jsonb)'
    )
    await _create_unified_table(database, schema, "entity_address_unified", include_logits=True)
    await _create_unified_table(database, schema, f"entity_address_unified_{unique_id}", include_logits=True)
    await _seed_unified_rows(database, schema, "entity_address_unified", key_prefix="live", count=10, pad_bytes=1600)
    await database.status(f'CREATE UNLOGGED TABLE "{schema}"."aff_loc" (location_key varchar PRIMARY KEY)')
    ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
        "_control_attempt_id": "run_par:att_1",
        "_control_attempt_started_at": "2026-12-22T10:10:00Z",
    }
    request = replacement.ReplacementComposeRequest(
        db_schema=schema,
        live_table="entity_address_unified",
        stage_table=f"entity_address_unified_{unique_id}",
        replacement_stage_table="rep_heap",
        affected_location_table="aff_loc",
        affected_live_locations=0,
        has_live_logits=True,
        has_stage_logits=True,
    )
    with pytest.raises(RuntimeError, match="copy fail"):
        async with scratch_cleanup.ordinary_build_scope(
            native, ctx_by_field, db_schema=schema, import_date=unique_id, run_id="run_par", is_attempt_unique=True
        ):
            await preparation_admission.create_stage_sql(
                schema,
                "rep_heap",
                replacement.create_replacement_stage_sql(
                    schema,
                    replacement_stage_table="rep_heap",
                    stage_table=f"entity_address_unified_{unique_id}",
                    logged=True,
                ),
            )
            await replacement._compose_replacement_parallel(
                native, request, requested_workers=2, min_pages=1, context=ctx_by_field, run_id="run_par"
            )
    discard_mock.assert_not_awaited()
    assert ctx_by_field["scratch_cleanup"]["dropped"] == ["rep_heap"]
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.rep_heap") is False


async def _assert_mid_loop_newcomer_halts(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Verify a newcomer arriving mid-loop halts remaining drops while keeping the stage intact."""
    unique_id = "20261222u1111222233"
    await _create_import_run_table(database, schema)
    await database.status(
        f'INSERT INTO "{schema}".import_run VALUES '
        f"('run_1', 'entity-address-unified', 'running', '{unique_id}', TIMESTAMP '2026-12-22 10:00:00', "
        '\'{"attempt_id": "run_1:att_1", "attempt_started_at": "2026-12-22T10:00:00Z"}\'::jsonb)'
    )
    rep_table, stage_table = f"entity_address_unified_{unique_id}_pd_replacement", f"entity_address_unified_{unique_id}"
    for table_name in (rep_table, stage_table):
        await database.status(f'CREATE TABLE "{schema}"."{table_name}" (id int)')
    original_drop = scratch_cleanup._drop_table_if_current_after_retry
    drop_attempts: list[str] = []

    async def _drop_then_spawn_newcomer(db_obj, ledger_obj, table_name):
        drop_outcome = await original_drop(db_obj, ledger_obj, table_name)
        drop_attempts.append(table_name)
        if len(drop_attempts) == 1:
            await db_obj.status(
                f'INSERT INTO "{schema}".import_run VALUES '
                f"('run_2', 'entity-address-unified', 'running', '{unique_id}', "
                "TIMESTAMP '2026-12-22 10:05:00', '{}'::jsonb)"
            )
        return drop_outcome

    monkeypatch.setattr(scratch_cleanup, "_drop_table_if_current_after_retry", _drop_then_spawn_newcomer)
    ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
        "_control_attempt_id": "run_1:att_1",
        "_control_attempt_started_at": "2026-12-22T10:00:00Z",
    }
    with pytest.raises(RuntimeError, match="abort mid-loop"):
        async with scratch_cleanup.ordinary_build_scope(
            native, ctx_by_field, db_schema=schema, import_date=unique_id, run_id="run_1", is_attempt_unique=True
        ) as ledger:
            assert ledger is not None
            ledger.register(native, schema, rep_table, role="helper")
            ledger.register(native, schema, stage_table, role="stage")
            raise RuntimeError("abort mid-loop")
    assert ctx_by_field["scratch_cleanup"]["dropped"] == [rep_table]
    assert ctx_by_field["scratch_cleanup"]["leftover"] == [stage_table]
    assert ctx_by_field["scratch_cleanup"]["skipped_reason"] == "superseded_by_newer_attempt"
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{stage_table}") is True


async def _run_aborted_second_job_on_worker(worker_by_field: dict[str, Any]) -> None:
    """Simulate a failing partial test-mode second job overwriting publish/scope fields in shared context."""
    with pytest.raises(RuntimeError, match="second job failed"):
        second_job_by_field = {**worker_by_field}
        async with scratch_cleanup.ordinary_build_scope(
            native,
            second_job_by_field["context"],
            db_schema="mrf",
            import_date=second_job_by_field["import_date"],
            run_id="",
        ):
            second_job_by_field["context"].update(
                refresh_mode=native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
                serving_only_refresh=True,
                publish_requested=False,
                test_mode=True,
                address_alias_generation=99,
            )
            scratch_cleanup.bind_ordinary_attempt_import_date(native, second_job_by_field, {})
            second_job_by_field["context"]["partial_provider_directory_coordinate_scope_table"] = "job2_dropped_scope"
            raise RuntimeError("second job failed")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first_refresh_mode",
    ("full", native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL),
)
async def test_failed_second_job_preserves_first_job_shutdown_publish(
    monkeypatch: pytest.MonkeyPatch,
    first_refresh_mode: str,
):
    """After job 2 fails (overwriting test_mode/publish/scope), real shutdown publishes job 1 intact."""
    for env_name in (
        "HLTHPRT_IMPORT_ID_OVERRIDE",
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE",
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_RAW_STAGE",
    ):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MIN_ROWS", "10")
    _mock_shutdown_dependencies(monkeypatch, [])
    published_calls: list[tuple[str, bool, int]] = []

    async def _capture_publish(_schema, stage_cls, support_map, **_kwargs):
        published_calls.append((stage_cls.__tablename__, bool(support_map), len(support_map)))

    monkeypatch.setattr(native, "_publish_staged_entity_address_tables", _capture_publish)
    worker_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, worker_by_field)
    first_job_by_field = {**worker_by_field}
    is_first_partial = first_refresh_mode == native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    first_job_by_field["context"].update(
        refresh_mode=first_refresh_mode,
        serving_only_refresh=is_first_partial,
        publish_requested=True,
        test_mode=False,
        address_alias_generation=0,
    )
    async with scratch_cleanup.ordinary_build_scope(
        native, first_job_by_field["context"], db_schema="mrf", import_date=first_job_by_field["import_date"], run_id=""
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, first_job_by_field, {})
        first_stage = f"entity_address_unified_{first_job_by_field['import_date']}"
        first_job_by_field["context"].update(
            stage_prepared=True,
            run=1,
            partial_provider_directory_coordinate_scope_table=f"{first_stage}_pd_live_locations"
            if is_first_partial
            else "",
        )
    await _run_aborted_second_job_on_worker(worker_by_field)
    await native.publish_entity_address_unified_generation(worker_by_field)
    assert published_calls == [
        (first_stage, not is_first_partial, 0 if is_first_partial else len(native.SUPPORT_TABLE_MODELS))
    ]


@pytest.mark.asyncio
async def test_mid_loop_newcomer_halts_remaining_drops_and_parallel_abort_uses_ledger(
    monkeypatch: pytest.MonkeyPatch,
):
    """Per-drop recheck halts remaining drops if a newcomer arrives mid-loop; parallel abort drops via ledger."""
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_mid_loop_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    try:
        await _assert_mid_loop_newcomer_halts(monkeypatch, database, schema)
        await _assert_parallel_abort_defers_to_ledger(monkeypatch, database, schema)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_first_worker_build(
    database: Any,
    schema: str,
    worker_by_field: dict[str, Any],
    first_refresh_mode: str,
) -> tuple[str, str, str]:
    """Create a real PG stage table with 2 rows for job 1 and return (id1, stage1, scope_table)."""
    is_partial = first_refresh_mode == native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    first_job_by_field = {**worker_by_field}
    first_job_by_field["context"].update(
        refresh_mode=first_refresh_mode,
        publish_requested=True,
        test_mode=False,
        partial_replacement_logged=is_partial,
        partial_provider_directory_replacement_publish=is_partial,
        support_stage_populated=not is_partial,
        hot_row_source_record_ids_compacted=not is_partial,
    )
    async with scratch_cleanup.ordinary_build_scope(
        native,
        first_job_by_field["context"],
        db_schema=schema,
        import_date=first_job_by_field["import_date"],
        run_id="",
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, first_job_by_field, {})
        first_id = first_job_by_field["import_date"]
        first_stage = f"entity_address_unified_{first_id}"
        scope_table = f"{first_stage}_pd_live_locations" if is_partial else ""
        await preparation_admission.create_stage_sql(
            schema, first_stage, f'CREATE TABLE "{schema}"."{first_stage}" (id int)'
        )
        await database.status(f'INSERT INTO "{schema}"."{first_stage}" VALUES (1), (2)')
        if scope_table:
            await preparation_admission.create_stage_sql(
                schema, scope_table, f'CREATE TABLE "{schema}"."{scope_table}" (location_key text)'
            )
        first_job_by_field["context"].update(
            stage_prepared=True,
            run=1,
            staged_rows=2,
            partial_replacement_logged=is_partial,
            partial_provider_directory_replacement_publish=is_partial,
            partial_provider_directory_coordinate_scope_table=scope_table,
            support_stage_populated=not is_partial,
            hot_row_source_record_ids_compacted=not is_partial,
            phase_timings={"agg": {"rows": 1000}},
        )
    return first_id, first_stage, scope_table


async def _assert_full_retry_keeps_first_rows(
    database: Any,
    schema: str,
    worker_by_field: dict[str, Any],
    first_id: str,
    first_stage: str,
    scope_table: str,
) -> None:
    """Failing full job 2 drops its own stage/support on RuntimeError and leaves job 1 rows intact."""
    second_job_by_field = {**worker_by_field}
    second_job_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_FULL
    with pytest.raises(RuntimeError, match="sql failure"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            second_job_by_field["context"],
            db_schema=schema,
            import_date=second_job_by_field["import_date"],
            run_id="",
        ):
            scratch_cleanup.bind_ordinary_attempt_import_date(native, second_job_by_field, {})
            second_id = second_job_by_field["import_date"]
            assert second_id != first_id
            assert second_job_by_field["context"]["run"] == 0
            assert second_job_by_field["context"]["stage_prepared"] is False
            assert second_job_by_field["context"]["partial_replacement_logged"] is False
            assert second_job_by_field["context"]["partial_provider_directory_replacement_publish"] is False
            assert second_job_by_field["context"]["partial_provider_directory_coordinate_scope_table"] == ""
            assert second_job_by_field["context"]["support_stage_populated"] is False
            assert second_job_by_field["context"]["phase_timings"] == {}
            second_stage = f"entity_address_unified_{second_id}"
            second_support = native.make_class(native.EntityAddressEvidence, second_id, schema_override=schema)
            await preparation_admission.create_stage_sql(
                schema, second_stage, f'CREATE TABLE "{schema}"."{second_stage}" (id int)'
            )
            await preparation_admission.create_stage_table(schema, second_support)
            await database.status(f'INSERT INTO "{schema}"."{second_stage}" VALUES (99)')
            second_job_by_field["context"]["phase_timings"]["agg"] = {"rows": 9999}
            raise RuntimeError("sql failure")
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{second_stage}") is False
    assert (
        await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{second_support.__tablename__}")
        is False
    )
    assert await database.scalar(f'SELECT COUNT(*) FROM "{schema}"."{first_stage}"') == 2
    assert scratch_cleanup.effective_import_date(worker_by_field) == first_id
    assert worker_by_field["context"]["run"] == 1
    assert worker_by_field["context"]["phase_timings"] == {"agg": {"rows": 1000}}
    assert worker_by_field["context"]["partial_provider_directory_coordinate_scope_table"] == scope_table
    if scope_table:
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{scope_table}") is True


async def _assert_shared_stage_overwrite_refused(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
) -> None:
    """Shared fixed-override or KEEP_RAW_STAGE builds refuse overwriting a completed unpublished stage."""
    monkeypatch.setenv("HLTHPRT_IMPORT_ID_OVERRIDE", "20261222shared")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "true")
    try:
        shared_worker_by_field: dict[str, Any] = {"context": {}}
        scratch_cleanup.initialize_startup_import_date(native, shared_worker_by_field)
        first_copy_by_field = {**shared_worker_by_field}
        shared_stage = "entity_address_unified_20261222shared"
        async with scratch_cleanup.ordinary_build_scope(
            native, first_copy_by_field["context"], db_schema=schema, import_date="20261222shared", run_id=""
        ):
            scratch_cleanup.bind_ordinary_attempt_import_date(native, first_copy_by_field, {})
            await preparation_admission.create_stage_sql(
                schema, shared_stage, f'CREATE TABLE "{schema}"."{shared_stage}" (id int)'
            )
            await database.status(f'INSERT INTO "{schema}"."{shared_stage}" VALUES (10), (20)')
            first_copy_by_field["context"].update(publish_requested=True, stage_prepared=True, run=1, staged_rows=2)
        second_copy_by_field = {**shared_worker_by_field}
        with pytest.raises(RuntimeError, match="Refusing to overwrite completed unpublished"):
            async with scratch_cleanup.ordinary_build_scope(
                native, second_copy_by_field["context"], db_schema=schema, import_date="20261222shared", run_id=""
            ):
                second_copy_by_field["context"]["publish_requested"] = False
                scratch_cleanup.bind_ordinary_attempt_import_date(native, second_copy_by_field, {})
        # Cross-run controlled job on the same worker also cannot overwrite the CLI publishable shared stage.
        ctrl_shared_by_field = control_lifecycle._isolated_control_job_context(
            shared_worker_by_field, "ctrl_shared_overwrite"
        )
        with pytest.raises(RuntimeError, match="Refusing to overwrite completed unpublished"):
            async with scratch_cleanup.ordinary_build_scope(
                native,
                ctrl_shared_by_field["context"],
                db_schema=schema,
                import_date="20261222shared",
                run_id="ctrl_shared_overwrite",
            ):
                ctrl_shared_by_field["context"]["publish_requested"] = False
                scratch_cleanup.bind_ordinary_attempt_import_date(native, ctrl_shared_by_field, {})
        assert await database.scalar(f'SELECT COUNT(*) FROM "{schema}"."{shared_stage}"') == 2
        assert shared_worker_by_field["context"]["publish_requested"] is True
        assert shared_worker_by_field["context"]["run"] == 1
        assert shared_worker_by_field["context"]["staged_rows"] == 2
        await _assert_stage_only_shared_lifecycle(schema)
    finally:
        monkeypatch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
        await database.status(f'DROP TABLE IF EXISTS "{schema}"."entity_address_unified_20261222shared"')


async def _assert_stage_only_shared_lifecycle(schema: str) -> None:
    """Shared publish=False build followed by publish=True: fail restores publish=False; pass clears stale support."""
    stage_only_worker_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, stage_only_worker_by_field)
    async with scratch_cleanup.ordinary_build_scope(
        native, stage_only_worker_by_field["context"], db_schema=schema, import_date="20261222shared", run_id=""
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, stage_only_worker_by_field, {})
        stage_only_worker_by_field["context"].update(
            publish_requested=False,
            stage_prepared=True,
            support_stage_prepared=True,
            support_stage_populated=True,
            support_counts={"evidence": 5},
            hot_row_source_record_ids_compacted=True,
            staged_rows=2,
            run=1,
        )
    with pytest.raises(RuntimeError, match="pub try failed"):
        async with scratch_cleanup.ordinary_build_scope(
            native, stage_only_worker_by_field["context"], db_schema=schema, import_date="20261222shared", run_id=""
        ):
            stage_only_worker_by_field["context"]["publish_requested"] = True
            scratch_cleanup.bind_ordinary_attempt_import_date(native, stage_only_worker_by_field, {})
            raise RuntimeError("pub try failed")
    assert stage_only_worker_by_field["context"]["publish_requested"] is False
    assert stage_only_worker_by_field["context"]["support_stage_populated"] is True
    async with scratch_cleanup.ordinary_build_scope(
        native, stage_only_worker_by_field["context"], db_schema=schema, import_date="20261222shared", run_id=""
    ):
        stage_only_worker_by_field["context"]["publish_requested"] = True
        scratch_cleanup.bind_ordinary_attempt_import_date(native, stage_only_worker_by_field, {})
        assert stage_only_worker_by_field["context"]["stage_prepared"] is False
        assert stage_only_worker_by_field["context"]["support_stage_populated"] is False
        assert stage_only_worker_by_field["context"]["support_counts"] == {}
        assert stage_only_worker_by_field["context"]["hot_row_source_record_ids_compacted"] is False
        assert "staged_rows" not in stage_only_worker_by_field["context"]
        stage_only_worker_by_field["context"].update(stage_prepared=True, run=2)
    assert stage_only_worker_by_field["context"]["publish_requested"] is True
    assert stage_only_worker_by_field["context"]["run"] == 2


async def _assert_failed_shared_retry_resets(monkeypatch: pytest.MonkeyPatch, schema: str) -> None:
    """A failed shared or caller-supplied build with run==0 never leaks stage/support/timing flags into retry."""
    for is_override, import_date in ((True, "20261222shared"), (False, "20261222supplied")):
        with monkeypatch.context() as scoped_patch:
            if is_override:
                scoped_patch.setenv("HLTHPRT_IMPORT_ID_OVERRIDE", import_date)
            else:
                scoped_patch.delenv("HLTHPRT_IMPORT_ID_OVERRIDE", raising=False)
            retry_context_by_field: dict[str, Any] = {"run": 0}
            worker_by_field: dict[str, Any] = {"context": retry_context_by_field}
            scratch_cleanup.initialize_startup_import_date(native, worker_by_field)
            if not is_override:
                worker_by_field["import_date"] = import_date
            with pytest.raises(RuntimeError, match="fail before run increment"):
                async with scratch_cleanup.ordinary_build_scope(
                    native, worker_by_field["context"], db_schema=schema, import_date=import_date, run_id=""
                ):
                    worker_by_field["context"].update(test_mode=True, publish_requested=False)
                    scratch_cleanup.bind_ordinary_attempt_import_date(native, {**worker_by_field}, {})
                    worker_by_field["context"].update(
                        stage_prepared=True,
                        support_stage_prepared=True,
                        support_stage_populated=True,
                        support_counts={"evidence": 5},
                        hot_row_source_record_ids_compacted=True,
                        phase_timings={"agg": {"rows": 50}},
                    )
                    raise RuntimeError("fail before run increment")
            async with scratch_cleanup.ordinary_build_scope(
                native, worker_by_field["context"], db_schema=schema, import_date=import_date, run_id=""
            ):
                worker_by_field["context"].update(test_mode=False, publish_requested=True)
                scratch_cleanup.bind_ordinary_attempt_import_date(native, {**worker_by_field}, {})
                assert worker_by_field["context"]["stage_prepared"] is False
                assert worker_by_field["context"]["support_stage_prepared"] is False
                assert worker_by_field["context"]["support_stage_populated"] is False
                assert worker_by_field["context"]["support_counts"] == {}
                assert worker_by_field["context"]["hot_row_source_record_ids_compacted"] is False
                assert worker_by_field["context"]["phase_timings"] == {}


async def _assert_test_mode_switch_skips_retire(database: Any, schema: str) -> None:
    """Switching test_mode=True -> test_mode=False does not drop the prior test_mode stage on the live DB."""
    worker_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, worker_by_field)
    test_job_by_field = {**worker_by_field}
    async with scratch_cleanup.ordinary_build_scope(
        native, test_job_by_field["context"], db_schema=schema, import_date=test_job_by_field["import_date"], run_id=""
    ):
        test_job_by_field["context"].update(publish_requested=False, test_mode=True)
        scratch_cleanup.bind_ordinary_attempt_import_date(native, test_job_by_field, {})
        test_stage = f"entity_address_unified_{test_job_by_field['import_date']}"
        await preparation_admission.create_stage_sql(
            schema, test_stage, f'CREATE TABLE "{schema}"."{test_stage}" (id int)'
        )
        test_job_by_field["context"].update(stage_prepared=True, run=1)
    prod_job_by_field = {**worker_by_field}
    async with scratch_cleanup.ordinary_build_scope(
        native, prod_job_by_field["context"], db_schema=schema, import_date=prod_job_by_field["import_date"], run_id=""
    ):
        prod_job_by_field["context"].update(publish_requested=True, test_mode=False)
        scratch_cleanup.bind_ordinary_attempt_import_date(native, prod_job_by_field, {})
        prod_stage = f"entity_address_unified_{prod_job_by_field['import_date']}"
        await preparation_admission.create_stage_sql(
            schema, prod_stage, f'CREATE TABLE "{schema}"."{prod_stage}" (id int)'
        )
        prod_job_by_field["context"].update(stage_prepared=True, run=1)
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{test_stage}") is True
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{prod_stage}") is True
    await database.status(f'DROP TABLE IF EXISTS "{schema}"."{test_stage}"')
    await database.status(f'DROP TABLE IF EXISTS "{schema}"."{prod_stage}"')


async def _assert_stage_only_unique_lifecycle(database: Any, schema: str) -> None:
    """Unique publish=False stages are preserved on job 2 failure (still publish=False) and retired on success."""
    worker_by_field: dict[str, Any] = {"context": {}}
    scratch_cleanup.initialize_startup_import_date(native, worker_by_field)
    first_copy_by_field = {**worker_by_field}
    async with scratch_cleanup.ordinary_build_scope(
        native,
        first_copy_by_field["context"],
        db_schema=schema,
        import_date=first_copy_by_field["import_date"],
        run_id="",
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, first_copy_by_field, {})
        first_id = first_copy_by_field["import_date"]
        first_stage = f"entity_address_unified_{first_id}"
        await preparation_admission.create_stage_sql(
            schema, first_stage, f'CREATE TABLE "{schema}"."{first_stage}" (id int)'
        )
        first_copy_by_field["context"].update(publish_requested=False, stage_prepared=True, run=1)
    second_copy_by_field = {**worker_by_field}
    with pytest.raises(RuntimeError, match="unique pub fail"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            second_copy_by_field["context"],
            db_schema=schema,
            import_date=second_copy_by_field["import_date"],
            run_id="",
        ):
            second_copy_by_field["context"]["publish_requested"] = True
            scratch_cleanup.bind_ordinary_attempt_import_date(native, second_copy_by_field, {})
            second_stage = f"entity_address_unified_{second_copy_by_field['import_date']}"
            await preparation_admission.create_stage_sql(
                schema, second_stage, f'CREATE TABLE "{schema}"."{second_stage}" (id int)'
            )
            raise RuntimeError("unique pub fail")
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{second_stage}") is False
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{first_stage}") is True
    assert worker_by_field["context"]["publish_requested"] is False
    third_copy_by_field = {**worker_by_field}
    async with scratch_cleanup.ordinary_build_scope(
        native,
        third_copy_by_field["context"],
        db_schema=schema,
        import_date=third_copy_by_field["import_date"],
        run_id="",
    ):
        third_copy_by_field["context"]["publish_requested"] = True
        scratch_cleanup.bind_ordinary_attempt_import_date(native, third_copy_by_field, {})
        third_stage = f"entity_address_unified_{third_copy_by_field['import_date']}"
        await preparation_admission.create_stage_sql(
            schema, third_stage, f'CREATE TABLE "{schema}"."{third_stage}" (id int)'
        )
        third_copy_by_field["context"].update(stage_prepared=True, run=1)
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{first_stage}") is False
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{third_stage}") is True
    await database.status(f'DROP TABLE IF EXISTS "{schema}"."{third_stage}"')


async def _assert_bound_cutover_defers_commit(monkeypatch: pytest.MonkeyPatch, database: Any, schema: str) -> None:
    """An ordinary cutover inside an active outer transaction does not mark cutover_committed before outer commit."""
    from process import entity_address_snapshot_adoption as adoption

    ctx_by_field: dict[str, Any] = {"address_alias_generation": 0}
    with monkeypatch.context() as scoped_patch:
        scoped_patch.setattr(native, "_require_geo_candidate_stage", lambda *_args, **_kwargs: None)
        scoped_patch.setattr(native, "lock_selected_publication_dependencies", AsyncMock())
        scoped_patch.setattr(native, "lock_address_source_fence", AsyncMock())
        scoped_patch.setattr(native, "_address_alias_generation", AsyncMock(return_value=0))
        scoped_patch.setattr(native, "_assert_provider_directory_overlay_alias_fence", AsyncMock())
        scoped_patch.setattr(native.serving_recovery, "prepare_address", AsyncMock())
        scoped_patch.setattr(native, "publish_context_source_stats", AsyncMock())
        scoped_patch.setattr(native, "_acquire_cutover_locks", AsyncMock())
        scoped_patch.setattr(adoption, "_prepare_protected_ordinary_rotation", AsyncMock(return_value=None))
        scoped_patch.setattr(adoption, "_require_protected_cutover", AsyncMock())
        scoped_patch.setattr(native, "_assert_cutover_has_no_dependent_views", AsyncMock())
        scoped_patch.setattr(native.serving_recovery, "before_address", AsyncMock())
        scoped_patch.setattr(adoption, "_publish_result_swaps", AsyncMock())
        scoped_patch.setattr(native, "_finish_cutover_after_swap", AsyncMock())
        async with database.transaction():
            await native._run_entity_address_cutover(
                schema, [], [], [], [], ctx_by_field, require_caller_owned_transaction=False
            )
            assert ctx_by_field.get("cutover_committed") is not True
            assert ctx_by_field.get("cutover_commit_state") == "committing"


async def _assert_controlled_early_failure_isolated(schema: str, worker_by_field: dict[str, Any]) -> None:
    """A controlled job after a CLI build clears CLI metrics immediately (before free-space guard) and on scope exit."""
    worker_by_field["context"].update(raw_stage_reused_rows=500, source_select_count=4)
    ctrl_fail_by_field = control_lifecycle._isolated_control_job_context(worker_by_field, "ctrl_early_fail")
    assert ctrl_fail_by_field["context"]["run"] == 0
    assert control_lifecycle._terminal_metrics_from_context(ctrl_fail_by_field["context"]) is None
    with pytest.raises(ValueError, match="early invalid mode"):
        async with scratch_cleanup.ordinary_build_scope(
            native,
            ctrl_fail_by_field["context"],
            db_schema=schema,
            import_date=ctrl_fail_by_field["import_date"],
            run_id="ctrl_early_fail",
        ):
            raise ValueError("early invalid mode")
    assert ctrl_fail_by_field["context"]["run"] == 0
    assert control_lifecycle._terminal_metrics_from_context(ctrl_fail_by_field["context"]) is None
    assert worker_by_field["context"]["staged_rows"] == 2
    assert worker_by_field["context"]["raw_stage_reused_rows"] == 500
    assert worker_by_field["context"]["phase_timings"] == {"agg": {"rows": 1000}}


async def _assert_controlled_full_scope_isolation(
    monkeypatch: pytest.MonkeyPatch,
    database: Any,
    schema: str,
    worker_by_field: dict[str, Any],
    first_stage: str,
    scope_table: str,
) -> None:
    """Verify controlled full jobs clear CLI partial state, ignore stale scope, and retiring full jobs drop job 1."""
    ctrl_job_by_field = control_lifecycle._isolated_control_job_context(worker_by_field, "ctrl_full_after_cli")
    ctrl_job_by_field["import_date"] = "mfrggzdfmztwq2lknnvg633pnf"
    ctrl_job_by_field["context"]["_address_stage_attempt"] = "ctrl_full_after_cli:att_1"
    scratch_cleanup.bind_ordinary_attempt_import_date(native, ctrl_job_by_field, {})
    assert ctrl_job_by_field["context"]["run"] == 0
    assert ctrl_job_by_field["context"]["partial_replacement_logged"] is False
    assert ctrl_job_by_field["context"]["partial_provider_directory_replacement_publish"] is False
    assert ctrl_job_by_field["context"]["partial_provider_directory_coordinate_scope_table"] == ""
    assert ctrl_job_by_field["context"]["phase_timings"] == {}
    if scope_table:
        captured_scopes: list[str] = []

        async def _capture_finalize(_native, plan):
            captured_scopes.append(plan.coordinate_scope_table)

        with monkeypatch.context() as scoped_patch:
            _mock_shutdown_dependencies(scoped_patch, [])
            scoped_patch.setattr(pre_cutover, "finalize_stage_before_cutover", _capture_finalize)
            scoped_patch.setattr(native, "_publish_staged_entity_address_tables", AsyncMock())
            stale_full_ctx_by_field = _shutdown_context(refresh_mode=native.ENTITY_ADDRESS_REFRESH_MODE_FULL)
            stale_full_ctx_by_field["context"]["partial_provider_directory_coordinate_scope_table"] = scope_table
            await native.publish_entity_address_unified_generation(stale_full_ctx_by_field)
        assert captured_scopes == [""]
        assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{scope_table}") is True
    third_job_by_field = {**worker_by_field}
    third_job_by_field["context"]["refresh_mode"] = native.ENTITY_ADDRESS_REFRESH_MODE_FULL
    async with scratch_cleanup.ordinary_build_scope(
        native,
        third_job_by_field["context"],
        db_schema=schema,
        import_date=third_job_by_field["import_date"],
        run_id="",
    ):
        scratch_cleanup.bind_ordinary_attempt_import_date(native, third_job_by_field, {})
        third_stage = f"entity_address_unified_{third_job_by_field['import_date']}"
        await preparation_admission.create_stage_sql(
            schema, third_stage, f'CREATE TABLE "{schema}"."{third_stage}" (id int)'
        )
        third_job_by_field["context"].update(stage_prepared=True, run=2)
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{first_stage}") is False
    assert await database.scalar("SELECT to_regclass(:r) IS NOT NULL", r=f"{schema}.{third_stage}") is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first_refresh_mode",
    (native.ENTITY_ADDRESS_REFRESH_MODE_FULL, native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL),
)
async def test_failed_full_second_job_preserves_first_rows_postgres(
    monkeypatch: pytest.MonkeyPatch,
    first_refresh_mode: str,
):
    """Full job 2 keeps job 1's physical PG rows, resets partial/nested state, and full publish keeps scope."""
    for env_name in (
        "HLTHPRT_IMPORT_ID_OVERRIDE",
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE",
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_RAW_STAGE",
    ):
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEEP_RAW_STAGE", "false")
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_full_iso_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    try:
        worker_by_field: dict[str, Any] = {"context": {}}
        scratch_cleanup.initialize_startup_import_date(native, worker_by_field)
        first_id, first_stage, scope_table = await _seed_first_worker_build(
            database, schema, worker_by_field, first_refresh_mode
        )
        await _assert_full_retry_keeps_first_rows(database, schema, worker_by_field, first_id, first_stage, scope_table)
        await _assert_controlled_early_failure_isolated(schema, worker_by_field)
        await _assert_shared_stage_overwrite_refused(monkeypatch, database, schema)
        await _assert_failed_shared_retry_resets(monkeypatch, schema)
        await _assert_stage_only_unique_lifecycle(database, schema)
        await _assert_test_mode_switch_skips_retire(database, schema)
        await _assert_bound_cutover_defers_commit(monkeypatch, database, schema)
        await _assert_controlled_full_scope_isolation(
            monkeypatch, database, schema, worker_by_field, first_stage, scope_table
        )
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()
