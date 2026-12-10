# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Allow pack-only V4 finalizer map roots without redundant per-target anchor rows."""

from __future__ import annotations

import os
import re
import time

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from alembic import op

revision = "20261210013000_ptg_v4_pack_only_finalizer_targets"
down_revision = "20261210010000_serving_read_path_concurrent_indexes"
branch_labels = None
depends_on = None

_PACKED_OBJECT_KINDS = (
    "by_code_price_dictionary",
    "by_code_price_page_v4",
    "by_code_provider_shard_v1",
    "provider_set_codes_v3",
    "provider_set_count_dictionary",
    "provider_set_page_v3_s2",
)

_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOCK_TIMEOUT_SQLSTATES = frozenset({"55P03"})
_LOCK_RETRY_ATTEMPTS = 8
_LOCK_RETRY_BASE_SECONDS = 0.05


def _schema() -> str:
    schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
    if not _SAFE_IDENTIFIER.fullmatch(schema):
        raise ValueError(f"Unsafe schema identifier: {schema!r}")
    return schema


def _q(identifier: str) -> str:
    if not _SAFE_IDENTIFIER.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _qt(schema: str, identifier: str) -> str:
    return f"{_q(schema)}.{_q(identifier)}"


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _kind_list_sql() -> str:
    return ", ".join(_sql_literal(kind) for kind in _PACKED_OBJECT_KINDS)


def _offline_context():
    try:
        context = op.get_context()
    except NameError:
        return None
    return context if getattr(context, "as_sql", False) else None


_PACK_ONLY_TARGET_CHECK_SQL = """
                OR (
                    observed_target_block_count = 0
                    AND (
                        NEW.target_block_count <= 0
                        OR NEW.target_block_count > observed_coordinate_count
                    )
                )
                OR (
                    observed_target_block_count > 0
                    AND (
                        NEW.target_block_count <> observed_target_block_count
                        OR observed_target_block_count <> resolved_target_block_count
                    )
                )
"""

_STRICT_TARGET_CHECK_SQL = """
                OR NEW.target_block_count <> observed_target_block_count
                OR observed_target_block_count <> resolved_target_block_count
"""

_ROOT_GUARD_SQL_TEMPLATE = """
        CREATE OR REPLACE FUNCTION {guard_fn}()
        RETURNS trigger LANGUAGE plpgsql
        AS $function$ DECLARE
            layout_generation varchar(32); layout_state varchar(16);
            observed_kind_count bigint; observed_pack_count bigint;
            observed_coordinate_count bigint; observed_entry_count bigint;
            observed_logical_byte_count bigint;
            observed_stored_map_byte_count bigint;
            resolved_map_block_count bigint; observed_target_block_count bigint;
            resolved_target_block_count bigint;
        BEGIN
            IF TG_OP = 'DELETE' THEN
                IF OLD.state = 'complete' AND pg_trigger_depth() = 1 THEN
                    RAISE EXCEPTION 'ptg2_v4_finalizer_map_root_sealed_delete'
                        USING ERRCODE = '55000';
                END IF;
                RETURN OLD;
            END IF;
            SELECT candidate.generation, candidate.state
              INTO layout_generation, layout_state
              FROM {layout_table} AS candidate
             WHERE candidate.snapshot_key = NEW.snapshot_key
             FOR UPDATE;
            IF layout_generation IS NULL THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_layout_missing'
                    USING ERRCODE = '23503';
            END IF;
            IF layout_generation <> 'shared_blocks_v4'
               OR layout_state <> 'building' THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_layout_not_building'
                    USING ERRCODE = '55000';
            END IF;
            IF TG_OP = 'INSERT' THEN
                IF NEW.state <> 'building' THEN
                    RAISE EXCEPTION 'ptg2_v4_finalizer_map_root_transition_invalid'
                        USING ERRCODE = '55000';
                END IF;
                RETURN NEW;
            END IF;
            IF OLD.state <> 'building' OR NEW.state <> 'complete' THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_root_transition_invalid'
                    USING ERRCODE = '55000';
            END IF;
            IF OLD.snapshot_key IS DISTINCT FROM NEW.snapshot_key
               OR OLD.contract IS DISTINCT FROM NEW.contract
               OR OLD.map_format IS DISTINCT FROM NEW.map_format
               OR OLD.object_kind_count IS DISTINCT FROM NEW.object_kind_count
               OR OLD.created_at IS DISTINCT FROM NEW.created_at THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_root_identity_changed'
                    USING ERRCODE = '55000';
            END IF;
            SELECT COUNT(DISTINCT mapping.object_kind), COUNT(*),
                   COALESCE(SUM(mapping.coordinate_count), 0),
                   COALESCE(SUM(mapping.entry_count), 0),
                   COALESCE(SUM(mapping.logical_byte_count), 0),
                   COALESCE(SUM(cas.stored_byte_count), 0),
                   COUNT(cas.block_hash) FILTER (
                       WHERE cas.format_version = 2
                         AND cas.object_kind = 'snapshot_coordinate_map_v1'
                         AND cas.codec = 'none'
                         AND cas.entry_count = mapping.coordinate_count
                         AND cas.raw_byte_count = cas.stored_byte_count
                         AND octet_length(cas.payload) = cas.stored_byte_count
                   )
              INTO observed_kind_count, observed_pack_count,
                   observed_coordinate_count, observed_entry_count,
                   observed_logical_byte_count, observed_stored_map_byte_count,
                   resolved_map_block_count
              FROM {pack_table} AS mapping
              LEFT JOIN {cas_table} AS cas
                ON cas.block_hash = mapping.map_block_hash
             WHERE mapping.snapshot_key = NEW.snapshot_key;
            SELECT COUNT(*), COUNT(cas.block_hash) FILTER (
                       WHERE cas.format_version = 2
                         AND cas.object_kind IN ({kinds})
                         AND cas.codec IN ('none', 'zlib')
                         AND cas.entry_count >= 0 AND cas.raw_byte_count >= 0
                         AND cas.stored_byte_count >= 0
                         AND octet_length(cas.payload) = cas.stored_byte_count
                         AND (
                             cas.codec <> 'none'
                             OR cas.raw_byte_count = cas.stored_byte_count
                         )
                   )
              INTO observed_target_block_count, resolved_target_block_count
              FROM {target_table} AS anchor
              LEFT JOIN {cas_table} AS cas
                ON cas.block_hash = anchor.block_hash
             WHERE anchor.snapshot_key = NEW.snapshot_key;
            IF observed_kind_count <> {expected_kind_count}
               OR observed_pack_count <> resolved_map_block_count
               OR NEW.object_kind_count <> observed_kind_count
               OR NEW.map_pack_count <> observed_pack_count
               OR NEW.coordinate_count <> observed_coordinate_count
               OR NEW.entry_count <> observed_entry_count
               OR NEW.logical_byte_count <> observed_logical_byte_count
               OR NEW.stored_map_byte_count <> observed_stored_map_byte_count
               {target_check_sql}
            THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_root_summary_mismatch'
                    USING ERRCODE = '23514';
            END IF;
            IF EXISTS (
                SELECT 1 FROM (
                    SELECT mapping.object_kind, mapping.pack_no,
                           mapping.first_block_key, mapping.first_fragment_no,
                           ROW_NUMBER() OVER (
                               PARTITION BY mapping.object_kind
                               ORDER BY mapping.pack_no
                           ) - 1 AS expected_pack_no,
                           LAG(mapping.last_block_key) OVER (
                               PARTITION BY mapping.object_kind
                               ORDER BY mapping.pack_no
                           ) AS previous_last_block_key,
                           LAG(mapping.last_fragment_no) OVER (
                               PARTITION BY mapping.object_kind
                               ORDER BY mapping.pack_no
                           ) AS previous_last_fragment_no
                      FROM {pack_table} AS mapping
                     WHERE mapping.snapshot_key = NEW.snapshot_key
                ) AS ordered
                WHERE ordered.pack_no <> ordered.expected_pack_no OR (
                    ordered.previous_last_block_key IS NOT NULL
                    AND ROW(
                            ordered.first_block_key,
                            ordered.first_fragment_no
                        ) <= ROW(
                            ordered.previous_last_block_key,
                            ordered.previous_last_fragment_no
                        )
                )
            ) THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_pack_sequence_invalid'
                    USING ERRCODE = '23514';
            END IF;
            IF EXISTS (
                SELECT 1 FROM {snapshot_block_table}
                 WHERE snapshot_key = NEW.snapshot_key
                   AND object_kind IN ({kinds})
            ) THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_mixed_storage'
                    USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END;
        $function$;
"""


def _root_guard_function_sql(schema: str, *, allow_pack_only_targets: bool) -> str:
    """Render DDL for guard_ptg2_v4_finalizer_map_root in pack-only or strict mode."""
    target_check_sql = _PACK_ONLY_TARGET_CHECK_SQL if allow_pack_only_targets else _STRICT_TARGET_CHECK_SQL
    return _ROOT_GUARD_SQL_TEMPLATE.format(
        guard_fn=_qt(schema, "guard_ptg2_v4_finalizer_map_root"),
        layout_table=_qt(schema, "ptg2_v3_snapshot_layout"),
        pack_table=_qt(schema, "ptg2_v4_finalizer_map_pack"),
        cas_table=_qt(schema, "ptg2_v3_block"),
        target_table=_qt(schema, "ptg2_v4_finalizer_map_target"),
        snapshot_block_table=_qt(schema, "ptg2_v3_snapshot_block"),
        kinds=_kind_list_sql(),
        expected_kind_count=len(_PACKED_OBJECT_KINDS),
        target_check_sql=target_check_sql,
    )


def _is_lock_timeout(exc: DBAPIError) -> bool:
    orig = getattr(exc, "orig", None)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    return str(sqlstate or "") in _LOCK_TIMEOUT_SQLSTATES


def _execute_with_subsecond_lock_timeout(bind, statement: str) -> None:
    for attempt in range(_LOCK_RETRY_ATTEMPTS):
        savepoint = bind.begin_nested()
        try:
            bind.exec_driver_sql("SET LOCAL lock_timeout = '200ms'")
            bind.exec_driver_sql(statement)
            savepoint.commit()
            return
        except DBAPIError as exc:
            savepoint.rollback()
            if not _is_lock_timeout(exc) or attempt + 1 >= _LOCK_RETRY_ATTEMPTS:
                raise
            time.sleep(_LOCK_RETRY_BASE_SECONDS * (attempt + 1))


def _has_finalizer_root_table(bind, schema: str) -> bool:
    root_regclass = _qt(schema, "ptg2_v4_finalizer_map_root")
    return bind.execute(text("SELECT to_regclass(:rel)"), {"rel": root_regclass}).scalar() is not None


def upgrade() -> None:
    """Permit pack-only V4 finalizer roots while preserving legacy target anchor checks."""
    schema = _schema()
    statement = _root_guard_function_sql(schema, allow_pack_only_targets=True)
    if _offline_context() is not None:
        op.execute("SET LOCAL lock_timeout = '200ms'")
        op.execute(statement)
        return
    bind = op.get_bind()
    if _has_finalizer_root_table(bind, schema):
        _execute_with_subsecond_lock_timeout(bind, statement)


def downgrade() -> None:
    """Restore strict target-table row parity when no pack-only roots are persisted."""
    schema = _schema()
    statement = _root_guard_function_sql(schema, allow_pack_only_targets=False)
    guard_sql = f"""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                  FROM {_qt(schema, "ptg2_v4_finalizer_map_root")} AS root
                 WHERE root.state = 'complete'
                   AND NOT EXISTS (
                       SELECT 1
                         FROM {_qt(schema, "ptg2_v4_finalizer_map_target")} AS anchor
                        WHERE anchor.snapshot_key = root.snapshot_key
                   )
                 LIMIT 1
            ) THEN
                RAISE EXCEPTION 'ptg2_v4_finalizer_map_downgrade_requires_target_rows';
            END IF;
        END
        $$;
    """
    if _offline_context() is not None:
        op.execute("SET LOCAL lock_timeout = '200ms'")
        op.execute(guard_sql)
        op.execute(statement)
        return
    bind = op.get_bind()
    if _has_finalizer_root_table(bind, schema):
        _execute_with_subsecond_lock_timeout(bind, guard_sql)
        _execute_with_subsecond_lock_timeout(bind, statement)
