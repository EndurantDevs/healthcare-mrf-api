# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Real-PostgreSQL tests for trigger-compliant published compact v2 edition transfers."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import uuid
from decimal import Decimal
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from process.custom_import import snowflake_segmented_runner as runner
from process.custom_import.read_core import PinnedReadTarget
from process.custom_import.storage_layout import snapshot_schema
from tests.custom_import_postgres_support import _ROOT, _migration
from tests.test_custom_import_build_source_postgres import _source_case
from tests.test_custom_import_compact_v2_direct_postgres import (
    _grouped_hydration_summary,
    _install_compact_schema,
    _registered_derived_capture,
    _registered_root_only_capture,
)
from tests.test_custom_import_segmented_runner_postgres import _registered_capture

_EDITION_COPY_MIGRATION_PATH = _ROOT / "alembic" / "versions" / "20261224010000_custom_import_edition_copy.py"
_REGISTRY_TABLES_BEFORE_EXECUTION = (
    "custom_import_dataset",
    "custom_import_schema_revision",
    "custom_import_field_slot",
    "custom_import_child_collection",
    "custom_import_field",
    "custom_import_definition_revision",
    "custom_import_source_stream",
    "custom_import_field_alias",
    "custom_import_selection_profile",
    "custom_import_source_binding_revision",
)
_COPY_RECEIVER_TABLES = (
    *_REGISTRY_TABLES_BEFORE_EXECUTION,
    "custom_import_execution",
    "custom_import_capture_bundle",
    "custom_import_capture",
    "custom_import_generation",
    "custom_import_snapshot_family",
    "custom_import_family_block_layout",
    "custom_import_query_projection",
    "custom_import_generation_seal",
    "custom_import_publication_event",
    "custom_import_current_generation",
)


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _run_edition_copy_migration(sync_connection, schema_name: str, *, direction: str = "upgrade") -> None:
    module = _migration(_EDITION_COPY_MIGRATION_PATH, f"edition_copy_{direction}_{schema_name}")
    module._schema = lambda: schema_name
    module.op = Operations(MigrationContext.configure(sync_connection))
    if direction == "upgrade":
        module.upgrade()
    else:
        module.downgrade()


async def _install_edition_copy_schema(case) -> str:
    await _install_compact_schema(case)
    async with case.engine.begin() as connection:
        await connection.run_sync(_run_edition_copy_migration, case.schema_name, direction="upgrade")
    return f"{case.schema_name}_edition_copy"


async def _cleanup_copy_schema(case, copy_schema_name: str) -> None:
    async with case.engine.begin() as connection:
        await connection.execute(text(f"DROP SCHEMA IF EXISTS {_quote(copy_schema_name)} CASCADE"))


def _serialize_value(raw_value: Any) -> Any:
    if isinstance(raw_value, (bytes, bytearray, memoryview)):
        return bytes(raw_value).hex()
    if isinstance(raw_value, dt.datetime):
        return raw_value.astimezone(dt.timezone.utc).isoformat()
    return raw_value


def _serialize_row(row_by_col: dict[str, Any]) -> dict[str, Any]:
    return {col_name: _serialize_value(col_val) for col_name, col_val in row_by_col.items()}


async def _fetch_table_rows(connection, schema_name: str, table_name: str, order_by: str = "1") -> list[dict[str, Any]]:
    query_result = await connection.execute(
        text(f"SELECT * FROM {_quote(schema_name)}.{_quote(table_name)} ORDER BY {order_by}")
    )
    return [dict(row._mapping) for row in query_result.all()]


async def _insert_rows(connection, schema_name: str, table_name: str, row_entries: list[dict[str, Any]]) -> None:
    for row_by_col in row_entries:
        column_names = list(row_by_col.keys())
        col_sql = ", ".join(_quote(col) for col in column_names)
        param_tokens: list[str] = []
        params_by_name: dict[str, Any] = {}
        for idx, col_name in enumerate(column_names):
            col_val = row_by_col[col_name]
            if isinstance(col_val, (dict, list)):
                params_by_name[f"p_{idx}"] = json.dumps(col_val)
                param_tokens.append(f"CAST(:p_{idx} AS jsonb)")
            else:
                params_by_name[f"p_{idx}"] = col_val
                param_tokens.append(f":p_{idx}")
        await connection.execute(
            text(
                f"INSERT INTO {_quote(schema_name)}.{_quote(table_name)} ({col_sql}) VALUES ({', '.join(param_tokens)})"
            ),
            params_by_name,
        )


def _build_expected_contract(
    bundle_by_col: dict[str, Any],
    capture_rows: list[dict[str, Any]],
    generation_by_col: dict[str, Any],
    family_by_col: dict[str, Any],
    seal_by_col: dict[str, Any],
    event_by_col: dict[str, Any],
    pointer_by_col: dict[str, Any] | None,
) -> dict[str, Any]:
    return {
        "contract": "custom-import-edition-copy/v1",
        "pin_only": pointer_by_col is None,
        "dataset_id": generation_by_col["dataset_id"],
        "definition_revision_id": generation_by_col["definition_revision_id"],
        "schema_revision_id": generation_by_col["schema_revision_id"],
        "execution_id": generation_by_col["execution_id"],
        "capture_bundle_id": generation_by_col["capture_bundle_id"],
        "generation_id": generation_by_col["generation_id"],
        "family_id": family_by_col["family_id"],
        "producing_fence": generation_by_col["producing_fence"],
        "producing_token_sha256": bytes(generation_by_col["producing_token_sha256"]).hex(),
        "capture_bundle": _serialize_row(bundle_by_col),
        "captures": [_serialize_row(cap_row) for cap_row in capture_rows],
        "generation": _serialize_row(generation_by_col),
        "seal": _serialize_row(seal_by_col),
        "publication_event": _serialize_row(event_by_col),
        "current_pointer": _serialize_row(pointer_by_col) if pointer_by_col is not None else None,
    }


async def _extract_source_bundle(source_case, *, include_current_pointer: bool = True) -> dict[str, Any]:
    """Read one complete published compact v2 generation from a source schema."""
    schema_name = source_case.schema_name
    async with source_case.engine.connect() as conn:
        pre_rows_by_table = {
            table_name: await _fetch_table_rows(conn, schema_name, table_name)
            for table_name in _REGISTRY_TABLES_BEFORE_EXECUTION
        }
        executions = await _fetch_table_rows(conn, schema_name, "custom_import_execution", "execution_id")
        bundles = await _fetch_table_rows(conn, schema_name, "custom_import_capture_bundle", "capture_bundle_id")
        captures = await _fetch_table_rows(conn, schema_name, "custom_import_capture", "capture_bundle_id, stream_slot")
        generations = await _fetch_table_rows(conn, schema_name, "custom_import_generation", "generation_id")
        families = await _fetch_table_rows(conn, schema_name, "custom_import_snapshot_family", "family_id")
        layouts = await _fetch_table_rows(conn, schema_name, "custom_import_family_block_layout", "family_id")
        projections = await _fetch_table_rows(conn, schema_name, "custom_import_query_projection", "family_id")
        seals = await _fetch_table_rows(conn, schema_name, "custom_import_generation_seal", "generation_id")
        events = await _fetch_table_rows(conn, schema_name, "custom_import_publication_event", "publication_event_id")
        pointers = await _fetch_table_rows(conn, schema_name, "custom_import_current_generation", "dataset_id")

    assert len(generations) == 1 and len(families) == 1 and len(seals) == 1 and len(events) == 1
    pointer_row = pointers[0] if (include_current_pointer and pointers) else None
    expected_by_key = _build_expected_contract(
        bundles[0], captures, generations[0], families[0], seals[0], events[0], pointer_row
    )
    return {
        "pre_tables": pre_rows_by_table,
        "execution": executions[0],
        "bundle": bundles[0],
        "captures": captures,
        "generation": generations[0],
        "family": families[0],
        "layout": layouts[0],
        "projection": projections[0] if projections else None,
        "seal": seals[0],
        "event": events[0],
        "pointer": pointer_row,
        "expected_doc": expected_by_key,
    }


async def _capture_snapshot_schema_dump(engine, family_id: int) -> dict[str, Any]:
    """Extract independent DDL and row contents for all ordinary tables in ci_snapshot_<family_id>."""
    snap_name = snapshot_schema(family_id)
    async with engine.connect() as conn:
        table_names = list(
            (
                await conn.scalars(
                    text("SELECT tablename FROM pg_tables WHERE schemaname = :s ORDER BY tablename"),
                    {"s": snap_name},
                )
            ).all()
        )
        column_ddl_by_table: dict[str, list[str]] = {}
        rows_by_table: dict[str, list[dict[str, Any]]] = {}
        for table_name in table_names:
            col_rows = (
                await conn.execute(
                    text(
                        "SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS typ, a.attnotnull "
                        "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                        "JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = :s AND c.relname = :t AND a.attnum > 0 AND NOT a.attisdropped "
                        "ORDER BY a.attnum"
                    ),
                    {"s": snap_name, "t": table_name},
                )
            ).all()
            column_ddl_by_table[table_name] = [
                f"{_quote(col.attname)} {col.typ}{' NOT NULL' if col.attnotnull else ''}" for col in col_rows
            ]
            rows_by_table[table_name] = await _fetch_table_rows(conn, snap_name, table_name, "ctid")
    return {"schema_name": snap_name, "columns_by_table": column_ddl_by_table, "rows_by_table": rows_by_table}


async def _recreate_snapshot_schema_from_dump(engine, dump_by_key: dict[str, Any]) -> None:
    snap_q = _quote(dump_by_key["schema_name"])
    async with engine.begin() as conn:
        await conn.execute(text(f"CREATE SCHEMA {snap_q}"))
        for table_name, col_defs in dump_by_key["columns_by_table"].items():
            await conn.execute(text(f"CREATE TABLE {snap_q}.{_quote(table_name)} ({', '.join(col_defs)})"))
            await _insert_rows(conn, dump_by_key["schema_name"], table_name, dump_by_key["rows_by_table"][table_name])


async def _insert_capture_and_backpatch(
    conn, target_schema: str, bundle_by_key: dict[str, Any], skipped_steps: set[str]
) -> None:
    exec_by_col = dict(bundle_by_key["execution"])
    original_bundle_id = exec_by_col["capture_bundle_id"]
    exec_by_col["capture_bundle_id"] = None
    await _insert_rows(conn, target_schema, "custom_import_execution", [exec_by_col])
    await _insert_rows(conn, target_schema, "custom_import_capture_bundle", [bundle_by_key["bundle"]])
    capture_rows = bundle_by_key["captures"] if "one_capture" not in skipped_steps else bundle_by_key["captures"][:-1]
    await _insert_rows(conn, target_schema, "custom_import_capture", capture_rows)
    if "backpatch" not in skipped_steps:
        updated_exec_id = await conn.scalar(
            text(
                f"UPDATE {_quote(target_schema)}.custom_import_execution "
                "SET capture_bundle_id = :bundle_id "
                "WHERE execution_id = :exec_id AND capture_bundle_id IS NULL "
                "RETURNING execution_id"
            ),
            {"bundle_id": original_bundle_id, "exec_id": exec_by_col["execution_id"]},
        )
        assert updated_exec_id == exec_by_col["execution_id"]


async def _insert_snapshot_and_finality(
    conn, target_schema: str, bundle_by_key: dict[str, Any], skipped_steps: set[str]
) -> None:
    await _insert_rows(conn, target_schema, "custom_import_generation", [bundle_by_key["generation"]])
    if "family" not in skipped_steps:
        await _insert_rows(conn, target_schema, "custom_import_snapshot_family", [bundle_by_key["family"]])
    if "layout" not in skipped_steps:
        layout_by_col = dict(bundle_by_key["layout"])
        if "layout_closed" in skipped_steps:
            layout_by_col.update(
                {"phase": "closed", "validation_sha256": None, "source_record_count": None, "role_counts": None}
            )
        await _insert_rows(conn, target_schema, "custom_import_family_block_layout", [layout_by_col])
    if bundle_by_key["projection"] is not None and "projection" not in skipped_steps:
        await _insert_rows(conn, target_schema, "custom_import_query_projection", [bundle_by_key["projection"]])
    if "seal" not in skipped_steps:
        await _insert_rows(conn, target_schema, "custom_import_generation_seal", [bundle_by_key["seal"]])
    if "event" not in skipped_steps:
        await _insert_rows(conn, target_schema, "custom_import_publication_event", [bundle_by_key["event"]])
    if bundle_by_key["pointer"] is not None and "pointer" not in skipped_steps:
        await _insert_rows(conn, target_schema, "custom_import_current_generation", [bundle_by_key["pointer"]])


async def _apply_edition_copy_tx(
    conn,
    target_schema: str,
    copy_schema: str,
    bundle_by_key: dict[str, Any],
    *,
    omit: set[str] | None = None,
    expected_override: dict[str, Any] | None = None,
    force_constraints: bool = True,
) -> None:
    """Apply a complete compact v2 edition transfer inside one READ COMMITTED transaction."""
    skipped_steps = omit or set()
    staged_by_key = expected_override if expected_override is not None else bundle_by_key["expected_doc"]
    if "stage_input" not in skipped_steps:
        await conn.execute(
            text(
                f"INSERT INTO {_quote(copy_schema)}.input (generation_id, expected) "
                "VALUES (:gen_id, CAST(:expected AS jsonb))"
            ),
            {"gen_id": bundle_by_key["generation"]["generation_id"], "expected": json.dumps(staged_by_key)},
        )
    for table_name in _REGISTRY_TABLES_BEFORE_EXECUTION:
        await _insert_rows(conn, target_schema, table_name, bundle_by_key["pre_tables"][table_name])
    await _insert_capture_and_backpatch(conn, target_schema, bundle_by_key, skipped_steps)
    await _insert_snapshot_and_finality(conn, target_schema, bundle_by_key, skipped_steps)
    if force_constraints:
        await conn.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))


async def _read_grouped_summary(case, generation_by_col: dict[str, Any], *, profile_id: str) -> dict[str, tuple]:
    pinned_target = PinnedReadTarget(
        dataset_id=generation_by_col["dataset_id"],
        definition_revision_id=generation_by_col["definition_revision_id"],
        schema_revision_id=generation_by_col["schema_revision_id"],
        generation_id=generation_by_col["generation_id"],
        profile_id=profile_id,
    )
    async with case.sessions() as session:
        return await _grouped_hydration_summary(session, pinned_target)


async def _assert_copy_fails(
    dst_case, copy_schema: str, bundle_by_key: dict[str, Any], expected_err: str, **apply_kwargs: Any
) -> None:
    with pytest.raises(DBAPIError) as exc_info:
        async with dst_case.engine.begin() as conn:
            await _apply_edition_copy_tx(conn, dst_case.schema_name, copy_schema, bundle_by_key, **apply_kwargs)
    assert expected_err in str(exc_info.value)


async def _assert_permission_denied(conn, statement_sql: str) -> None:
    with pytest.raises(DBAPIError) as exc_info:
        async with conn.begin_nested():
            await conn.execute(text(statement_sql))
    assert "permission denied" in str(exc_info.value).lower()


async def _grant_receiver_privileges(conn, target_schema: str, copy_schema: str, receiver_role: str) -> None:
    dst_q = _quote(target_schema)
    copy_q = _quote(copy_schema)
    role_q = _quote(receiver_role)
    await conn.execute(text(f"CREATE ROLE {role_q} NOLOGIN"))
    await conn.execute(text(f"GRANT USAGE ON SCHEMA {dst_q} TO {role_q}"))
    await conn.execute(text(f"GRANT USAGE ON SCHEMA {copy_q} TO {role_q}"))
    await conn.execute(text(f"GRANT INSERT (generation_id, expected) ON {copy_q}.input TO {role_q}"))
    await conn.execute(text(f"GRANT SELECT ON {copy_q}.ready TO {role_q}"))
    for table_name in _COPY_RECEIVER_TABLES:
        await conn.execute(text(f"GRANT SELECT, INSERT ON {dst_q}.{_quote(table_name)} TO {role_q}"))
    await conn.execute(text(f"GRANT UPDATE (created_at) ON {dst_q}.custom_import_dataset TO {role_q}"))
    await conn.execute(text(f"GRANT UPDATE (capture_bundle_id) ON {dst_q}.custom_import_execution TO {role_q}"))
    await conn.execute(text(f"GRANT SELECT ON {dst_q}.custom_import_build_attempt TO {role_q}"))
    await conn.execute(text(f"GRANT SELECT ON {dst_q}.custom_import_lease TO {role_q}"))
    await conn.execute(text(f"GRANT SELECT ON {dst_q}.custom_import_snapshot_retirement TO {role_q}"))


def _clone_bundle(source_bundle: dict[str, Any]) -> dict[str, Any]:
    return {
        **source_bundle,
        "layout": dict(source_bundle["layout"]),
        "projection": dict(source_bundle["projection"]) if source_bundle["projection"] is not None else None,
        "seal": dict(source_bundle["seal"]),
        "event": dict(source_bundle["event"]),
        "pointer": dict(source_bundle["pointer"]) if source_bundle["pointer"] is not None else None,
        "generation": dict(source_bundle["generation"]),
        "expected_doc": json.loads(json.dumps(source_bundle["expected_doc"])),
    }


@pytest.mark.asyncio
async def test_edition_copy_migration_roundtrip_and_column_acl_hardening(monkeypatch):
    """Upgrade revokes stale column-only grants, validates downgrade/re-upgrade, and keeps producer working."""
    rogue_role = f"ci_col_acl_{uuid.uuid4().hex[:10]}"
    async with _source_case() as case:
        copy_schema = await _install_edition_copy_schema(case)
        copy_q = _quote(copy_schema)
        try:
            async with case.engine.begin() as conn:
                await conn.execute(text(f"CREATE ROLE {_quote(rogue_role)} NOLOGIN"))
                await conn.execute(text(f"GRANT USAGE ON SCHEMA {copy_q} TO {_quote(rogue_role)}"))
                await conn.execute(text(f"GRANT INSERT (tx) ON {copy_q}.input TO {_quote(rogue_role)}"))
                await conn.run_sync(_run_edition_copy_migration, case.schema_name, direction="upgrade")
            async with case.engine.begin() as conn:
                await conn.execute(text(f"SET LOCAL ROLE {_quote(rogue_role)}"))
                await _assert_permission_denied(
                    conn,
                    f"INSERT INTO {copy_q}.input (tx) VALUES (pg_current_xact_id())",
                )
            async with case.engine.begin() as conn:
                await conn.run_sync(_run_edition_copy_migration, case.schema_name, direction="downgrade")
                assert await conn.scalar(text("SELECT to_regclass(:rel)"), {"rel": f"{copy_q}.input"}) is None
                await conn.run_sync(_run_edition_copy_migration, case.schema_name, direction="upgrade")
                assert await conn.scalar(text("SELECT to_regclass(:rel)"), {"rel": f"{copy_q}.ready"}) is not None
            connector, request, policy, _cursor, _connection, _key = await _registered_capture(case, monkeypatch)
            outcome = await runner.run_segmented_snowflake_candidate(
                case.sessions, connector, request, processing_policy=policy, direct_compact=True
            )
            assert outcome.status == "activated"
        finally:
            async with case.engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA IF EXISTS {copy_q} CASCADE"))
                await conn.execute(text(f"DROP ROLE IF EXISTS {_quote(rogue_role)}"))


@pytest.mark.asyncio
async def test_edition_copy_independent_snapshot_and_derived_projection_parity(monkeypatch):
    """Independent recreated snapshot + derived query projection copies and serves identically."""
    async with _source_case() as src_case, _source_case() as dst_case:
        await _install_compact_schema(src_case)
        copy_schema = await _install_edition_copy_schema(dst_case)
        snap_name = None
        try:
            connector, request, policy = await _registered_derived_capture(
                src_case, monkeypatch, idempotency_key="derived-copy-1"
            )
            outcome = await runner.run_segmented_snowflake_candidate(
                src_case.sessions, connector, request, processing_policy=policy, direct_compact=True
            )
            assert outcome.status == "activated"
            source_bundle = await _extract_source_bundle(src_case, include_current_pointer=True)
            assert source_bundle["projection"] is not None
            profile_id = str(source_bundle["pre_tables"]["custom_import_selection_profile"][0]["profile_id"])
            src_summary_by_entity = await _read_grouped_summary(
                src_case, source_bundle["generation"], profile_id=profile_id
            )
            assert len(src_summary_by_entity) > 0

            # Extract independent snapshot data and DROP the source snapshot schema so nothing is shared.
            family_id = source_bundle["family"]["family_id"]
            snap_dump = await _capture_snapshot_schema_dump(src_case.engine, family_id)
            snap_name = snap_dump["schema_name"]
            async with src_case.engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA {_quote(snap_name)} CASCADE"))

            # Missing target snapshot schema MUST fail closed before seal publication.
            await _assert_copy_fails(dst_case, copy_schema, source_bundle, "custom_import_edition_copy_incomplete")

            # Empty target snapshot tables with nonzero seal counts MUST fail closed.
            empty_snapshot_map = {
                "schema_name": snap_dump["schema_name"],
                "columns_by_table": snap_dump["columns_by_table"],
                "rows_by_table": {tbl: [] for tbl in snap_dump["columns_by_table"]},
            }
            await _recreate_snapshot_schema_from_dump(dst_case.engine, empty_snapshot_map)
            await _assert_copy_fails(dst_case, copy_schema, source_bundle, "custom_import_edition_copy_layout_mismatch")
            async with dst_case.engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA {_quote(snap_name)} CASCADE"))

            # Recreate independent target snapshot schema from extracted rows and commit edition copy.
            await _recreate_snapshot_schema_from_dump(dst_case.engine, snap_dump)
            async with dst_case.engine.begin() as conn:
                await _apply_edition_copy_tx(conn, dst_case.schema_name, copy_schema, source_bundle)

            dst_summary_by_entity = await _read_grouped_summary(
                dst_case, source_bundle["generation"], profile_id=profile_id
            )
            assert dst_summary_by_entity == src_summary_by_entity
        finally:
            if snap_name is not None:
                async with dst_case.engine.begin() as conn:
                    await conn.execute(text(f"DROP SCHEMA IF EXISTS {_quote(snap_name)} CASCADE"))
            await _cleanup_copy_schema(dst_case, copy_schema)


async def _assert_projection_negative_guards(dst_case, copy_schema: str, base_bundle: dict) -> None:
    missing_proj = _clone_bundle(base_bundle)
    for col in (
        "query_projection_contract",
        "query_projection_capability_sha256",
        "query_projection_sha256",
        "query_projection_root_count",
        "query_projection_child_count",
    ):
        missing_proj["seal"][col] = None
        missing_proj["expected_doc"]["seal"][col] = None
    await _assert_copy_fails(
        dst_case,
        copy_schema,
        missing_proj,
        "custom_import_edition_copy_projection_mismatch",
        omit={"projection"},
    )

    bad_def_proj = _clone_bundle(base_bundle)
    bad_def_proj["projection"]["definition_sha256"] = b"\x00" * 32
    await _assert_copy_fails(dst_case, copy_schema, bad_def_proj, "custom_import_edition_copy_projection_mismatch")

    bad_chain_proj = _clone_bundle(base_bundle)
    bad_chain_proj["projection"]["digest_chain_sha256"] = b"\x11" * 32
    await _assert_copy_fails(dst_case, copy_schema, bad_chain_proj, "custom_import_edition_copy_projection_mismatch")

    zero_idx_proj = _clone_bundle(base_bundle)
    zero_idx_proj["projection"]["index_count"] = 0
    await _assert_copy_fails(dst_case, copy_schema, zero_idx_proj, "custom_import_edition_copy_projection_mismatch")


async def _assert_seal_evidence_negative_guards(dst_case, copy_schema: str, base_bundle: dict) -> None:
    bad_layout = _clone_bundle(base_bundle)
    bad_layout["layout"]["validation_sha256"] = b"\x22" * 32
    await _assert_copy_fails(dst_case, copy_schema, bad_layout, "custom_import_edition_copy_layout_mismatch")

    bad_evidence = _clone_bundle(base_bundle)
    bad_evidence["seal"]["verification_evidence"] = {}
    bad_evidence["expected_doc"]["seal"]["verification_evidence"] = {}
    await _assert_copy_fails(dst_case, copy_schema, bad_evidence, "custom_import_edition_copy_seal_mismatch")

    null_seed = _clone_bundle(base_bundle)
    null_seed["seal"]["verification_evidence"] = {
        **null_seed["seal"]["verification_evidence"],
        "seed_sha256": None,
    }
    null_seed["expected_doc"]["seal"]["verification_evidence"] = dict(null_seed["seal"]["verification_evidence"])
    await _assert_copy_fails(dst_case, copy_schema, null_seed, "custom_import_edition_copy_seal_mismatch")

    dup_root = _clone_bundle(base_bundle)
    coverage_entries = list(dup_root["seal"]["verification_evidence"]["coverage"])
    root_coverage_entry = next(entry for entry in coverage_entries if entry["kind"] == "root")
    dup_root["seal"]["verification_evidence"] = {
        **dup_root["seal"]["verification_evidence"],
        "coverage": [*coverage_entries, dict(root_coverage_entry)],
    }
    dup_root["expected_doc"]["seal"]["verification_evidence"] = dict(dup_root["seal"]["verification_evidence"])
    await _assert_copy_fails(dst_case, copy_schema, dup_root, "custom_import_edition_copy_seal_mismatch")


@pytest.mark.asyncio
async def test_edition_copy_projection_and_seal_evidence_guards(monkeypatch):
    """Missing/corrupted query projection, layout digest mismatch, and empty evidence fail closed."""
    async with _source_case() as src_case, _source_case() as dst_case:
        await _install_compact_schema(src_case)
        copy_schema = await _install_edition_copy_schema(dst_case)
        try:
            connector, request, policy = await _registered_derived_capture(
                src_case, monkeypatch, idempotency_key="derived-neg-1"
            )
            outcome = await runner.run_segmented_snowflake_candidate(
                src_case.sessions, connector, request, processing_policy=policy, direct_compact=True
            )
            assert outcome.status == "activated"
            base_bundle = await _extract_source_bundle(src_case, include_current_pointer=True)
            await _assert_projection_negative_guards(dst_case, copy_schema, base_bundle)
            await _assert_seal_evidence_negative_guards(dst_case, copy_schema, base_bundle)
        finally:
            await _cleanup_copy_schema(dst_case, copy_schema)


async def _assert_pin_mode_negative_guards(dst_case, copy_schema: str, full_bundle: dict) -> None:
    bad_ptr = _clone_bundle(full_bundle)
    bad_ptr["pointer"]["pointer_version"] = 42
    bad_ptr["expected_doc"]["current_pointer"]["pointer_version"] = 42
    await _assert_copy_fails(dst_case, copy_schema, bad_ptr, "custom_import_edition_copy_incomplete")

    missing_ptr_key = _clone_bundle(full_bundle)
    del missing_ptr_key["expected_doc"]["current_pointer"]
    await _assert_copy_fails(
        dst_case, copy_schema, missing_ptr_key, "custom_import_edition_copy_incomplete", omit={"pointer"}
    )

    self_base = _clone_bundle(full_bundle)
    self_base["generation"]["base_generation_id"] = self_base["generation"]["generation_id"]
    self_base["generation"]["base_dataset_id"] = self_base["generation"]["dataset_id"]
    self_base["expected_doc"]["generation"]["base_generation_id"] = self_base["generation"]["generation_id"]
    self_base["expected_doc"]["generation"]["base_dataset_id"] = self_base["generation"]["dataset_id"]
    await _assert_copy_fails(dst_case, copy_schema, self_base, "custom_import_edition_copy_base_invalid")

    noncanon_ev = _clone_bundle(full_bundle)
    padded_ev = " " + str(noncanon_ev["event"]["canonical_event"])
    padded_sha = hashlib.sha256(b"custom-import/v1\x00event\x00" + padded_ev.encode("utf-8")).digest()
    noncanon_ev["event"]["canonical_event"] = padded_ev
    noncanon_ev["event"]["event_sha256"] = padded_sha
    noncanon_ev["expected_doc"]["publication_event"]["canonical_event"] = padded_ev
    noncanon_ev["expected_doc"]["publication_event"]["event_sha256"] = padded_sha.hex()
    await _assert_copy_fails(dst_case, copy_schema, noncanon_ev, "custom_import_edition_copy_incomplete")

    smuggled_pin = _clone_bundle(full_bundle)
    smuggled_pin["expected_doc"]["pin_only"] = True
    smuggled_pin["expected_doc"]["current_pointer"] = None
    await _assert_copy_fails(dst_case, copy_schema, smuggled_pin, "custom_import_edition_copy_incomplete")


@pytest.mark.asyncio
async def test_edition_copy_pin_mode_history_and_multigen_atomicity(monkeypatch):
    """Pin-only mode succeeds; incomplete multi-gen, bad pointer version, and bad event/base fail closed."""
    async with _source_case() as src_case, _source_case() as dst_case:
        await _install_compact_schema(src_case)
        copy_schema = await _install_edition_copy_schema(dst_case)
        try:
            root_tuples = [("1003000126", Decimal("4.50"), True), ("1234567893", Decimal("3.25"), False)]
            connector, request, policy = await _registered_root_only_capture(src_case, monkeypatch, root_tuples)
            outcome = await runner.run_segmented_snowflake_candidate(
                src_case.sessions, connector, request, processing_policy=policy, direct_compact=True
            )
            assert outcome.status == "activated"
            full_bundle = await _extract_source_bundle(src_case, include_current_pointer=True)

            # Multi-generation atomicity: staging a second incomplete generation aborts the entire transaction.
            with pytest.raises(DBAPIError) as exc_info:
                async with dst_case.engine.begin() as conn:
                    await conn.execute(
                        text(
                            f"INSERT INTO {_quote(copy_schema)}.input (generation_id, expected) "
                            "VALUES (:gen_id, CAST(:expected AS jsonb))"
                        ),
                        {"gen_id": 9999, "expected": json.dumps({"contract": "custom-import-edition-copy/v1"})},
                    )
                    await _apply_edition_copy_tx(conn, dst_case.schema_name, copy_schema, full_bundle)
            assert "custom_import_edition_copy_incomplete" in str(exc_info.value)

            await _assert_pin_mode_negative_guards(dst_case, copy_schema, full_bundle)

            # Pin-only copy commits cleanly at commit time without modifying current_generation.
            pin_bundle = await _extract_source_bundle(src_case, include_current_pointer=False)
            async with dst_case.engine.begin() as conn:
                await _apply_edition_copy_tx(
                    conn, dst_case.schema_name, copy_schema, pin_bundle, force_constraints=False
                )
            async with dst_case.engine.connect() as conn:
                dst_q = _quote(dst_case.schema_name)
                assert await conn.scalar(text(f"SELECT count(*) FROM {dst_q}.custom_import_current_generation")) == 0
                assert await conn.scalar(text(f"SELECT count(*) FROM {dst_q}.custom_import_generation")) == 1
        finally:
            await _cleanup_copy_schema(dst_case, copy_schema)


@pytest.mark.asyncio
async def test_edition_copy_native_role_isolation():
    """Verify producer cannot stage input and receiver cannot override tx, read input, or delete input."""
    suffix = uuid.uuid4().hex[:10]
    producer_role = f"ci_probe_prod_{suffix}"
    receiver_role = f"ci_probe_recv_{suffix}"
    async with _source_case() as case:
        copy_schema = await _install_edition_copy_schema(case)
        copy_q = _quote(copy_schema)
        try:
            async with case.engine.begin() as conn:
                for role_name in (producer_role, receiver_role):
                    await conn.execute(text(f"CREATE ROLE {_quote(role_name)} NOLOGIN"))
                    await conn.execute(text(f"GRANT USAGE ON SCHEMA {copy_q} TO {_quote(role_name)}"))
                    await conn.execute(text(f"GRANT SELECT ON {copy_q}.ready TO {_quote(role_name)}"))
                await conn.execute(
                    text(f"GRANT INSERT (generation_id, expected) ON {copy_q}.input TO {_quote(receiver_role)}")
                )
            async with case.engine.begin() as conn:
                await conn.execute(text(f"SET LOCAL ROLE {_quote(producer_role)}"))
                await _assert_permission_denied(
                    conn, f"INSERT INTO {copy_q}.input (generation_id, expected) VALUES (1, '{{}}'::jsonb)"
                )
                await _assert_permission_denied(conn, f"SELECT * FROM {copy_q}.input")
                await conn.execute(text("CREATE TEMP TABLE input (tx xid8, generation_id bigint, expected jsonb)"))
                await conn.execute(text("INSERT INTO pg_temp.input VALUES (pg_current_xact_id(), 1, '{}'::jsonb)"))
                assert await conn.scalar(text(f"SELECT count(*) FROM {copy_q}.ready")) == 0
                await conn.execute(text("DROP TABLE pg_temp.input"))
            async with case.engine.begin() as conn:
                await conn.execute(text(f"SET LOCAL ROLE {_quote(receiver_role)}"))
                await _assert_permission_denied(
                    conn,
                    f"INSERT INTO {copy_q}.input (tx, generation_id, expected) VALUES (pg_current_xact_id(), 1, '{{}}'::jsonb)",
                )
                await conn.execute(
                    text(
                        f"INSERT INTO {copy_q}.input (generation_id, expected) "
                        'VALUES (99, \'{"contract":"custom-import-edition-copy/v1"}\'::jsonb)'
                    )
                )
                ready_row = (await conn.execute(text(f"SELECT generation_id, is_complete FROM {copy_q}.ready"))).one()
                assert tuple(ready_row) == (99, False)
                await _assert_permission_denied(conn, f"SELECT * FROM {copy_q}.input")
                await _assert_permission_denied(conn, f"DELETE FROM {copy_q}.input")
            async with case.engine.connect() as conn:
                assert await conn.scalar(text(f"SELECT count(*) FROM {copy_q}.ready")) == 0
                assert await conn.scalar(text(f"SELECT count(*) FROM {copy_q}.input")) == 1
        finally:
            async with case.engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA IF EXISTS {copy_q} CASCADE"))
                await conn.execute(text(f"DROP OWNED BY {_quote(producer_role)}"))
                await conn.execute(text(f"DROP OWNED BY {_quote(receiver_role)}"))
                await conn.execute(text(f"DROP ROLE IF EXISTS {_quote(producer_role)}"))
                await conn.execute(text(f"DROP ROLE IF EXISTS {_quote(receiver_role)}"))


@pytest.mark.asyncio
async def test_edition_copy_restricted_receiver_role_end_to_end(monkeypatch):
    """A non-owner restricted receiver role completes the full 22-table copy with narrow grants."""
    receiver_role = f"ci_probe_full_{uuid.uuid4().hex[:10]}"
    async with _source_case() as src_case, _source_case() as dst_case:
        await _install_compact_schema(src_case)
        copy_schema = await _install_edition_copy_schema(dst_case)
        try:
            connector, request, policy, _cursor, _connection, _key = await _registered_capture(src_case, monkeypatch)
            outcome = await runner.run_segmented_snowflake_candidate(
                src_case.sessions, connector, request, processing_policy=policy, direct_compact=True
            )
            assert outcome.status == "activated"
            source_bundle = await _extract_source_bundle(src_case, include_current_pointer=True)
            async with dst_case.engine.begin() as conn:
                await _grant_receiver_privileges(conn, dst_case.schema_name, copy_schema, receiver_role)
            async with dst_case.engine.begin() as conn:
                await conn.execute(text(f"SET LOCAL ROLE {_quote(receiver_role)}"))
                await _apply_edition_copy_tx(conn, dst_case.schema_name, copy_schema, source_bundle)
            async with dst_case.engine.connect() as conn:
                dst_q = _quote(dst_case.schema_name)
                assert await conn.scalar(text(f"SELECT count(*) FROM {dst_q}.custom_import_current_generation")) == 1
                assert await conn.scalar(text(f"SELECT count(*) FROM {_quote(copy_schema)}.ready")) == 0
        finally:
            async with dst_case.engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA IF EXISTS {_quote(copy_schema)} CASCADE"))
                await conn.execute(text(f"DROP OWNED BY {_quote(receiver_role)}"))
                await conn.execute(text(f"DROP ROLE IF EXISTS {_quote(receiver_role)}"))
