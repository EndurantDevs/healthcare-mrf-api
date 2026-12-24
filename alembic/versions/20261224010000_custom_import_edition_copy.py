# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Support trigger-compliant published compact custom-import edition transfers.

Revision ID: 20261224010000_custom_import_edition_copy
Revises: 20261222180000_grant_terminology_and_places_reader
"""

from __future__ import annotations

import os
import re
import time
from pathlib import Path

from sqlalchemy import text

from alembic import op

revision = "20261224010000_custom_import_edition_copy"
down_revision = "20261222180000_grant_terminology_and_places_reader"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_RESOURCES = Path(__file__).resolve().parents[1] / "sql" / "custom_import_edition_copy"
_BOUNDARY = "\n-- statement boundary --\n"
_MARKER_BEGIN = "-- custom-import-edition-copy/v1 begin"
_MARKER_END = "-- custom-import-edition-copy/v1 end"
_LOCK_TIMEOUT = "250ms"
_LOCK_RETRIES = 5
_LOCK_RETRY_DELAY_SECONDS = 0.25

_SEGMENTED_HEADER_ANCHOR = (
    "            FOREACH key IN ARRAY ARRAY['committed_part_count','committed_byte_count',"
    "'committed_decoded_byte_count','committed_arrow_byte_count','committed_record_count',"
    "'committed_manifest_byte_count'] LOOP"
)
_GENERATION_INSERT_ANCHOR = (
    "        EXECUTE format(\n"
    "            'SELECT fence, token_sha256, expires_at FROM %I.custom_import_lease '\n"
    "            || 'WHERE execution_id = $1 FOR UPDATE',\n"
    "            TG_TABLE_SCHEMA\n"
    "        ) INTO locked_fence, locked_token_sha256, locked_expires_at USING NEW.execution_id;"
)
_GENERATION_SEAL_ANCHOR = (
    "        EXECUTE format(\n"
    "            'SELECT %I.lock_custom_import_snapshot_finality($1,$2,$3,$4,$5,$6,$7,$8)',\n"
    "            TG_TABLE_SCHEMA\n"
    "        )"
)
_BUILD_LINK_ANCHOR = "        IF b.build_id IS NULL THEN RETURN NEW; END IF;"

_GUARD_SPECS = (
    ("guard_custom_import_segmented_header", "segmented_header_branch.sql", _SEGMENTED_HEADER_ANCHOR),
    ("guard_custom_import_generation_insert", "generation_insert_branch.sql", _GENERATION_INSERT_ANCHOR),
    ("guard_custom_import_generation_seal_insert", "generation_seal_branch.sql", _GENERATION_SEAL_ANCHOR),
    ("check_custom_import_build_link", "build_link_branch.sql", _BUILD_LINK_ANCHOR),
)
_DEFINER_GUARDS = (
    "guard_custom_import_segmented_header",
    "guard_custom_import_generation_insert",
    "guard_custom_import_generation_seal_insert",
)
_INPUT_SHAPE_SQL = """
SELECT c.relkind::text,
       (SELECT array_agg(format('%s %s %s %s', a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
           coalesce(pg_get_expr(ad.adbin, ad.adrelid), '')) ORDER BY a.attnum)
        FROM pg_catalog.pg_attribute a
        LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
       (SELECT array_agg(definition ORDER BY definition) FROM (
           SELECT regexp_replace(pg_get_constraintdef(con.oid), '::(character varying|text)(\\[\\])?|[() ]', '', 'g')
           FROM pg_catalog.pg_constraint con WHERE con.conrelid = c.oid) AS constraints(definition))
FROM pg_catalog.pg_class c WHERE c.oid = CAST(:relation AS regclass)
"""
_VIEW_SHAPE_SQL = """
SELECT c.relkind::text,
       coalesce(c.reloptions, ARRAY[]::text[]),
       pg_catalog.pg_get_viewdef(c.oid, true)
FROM pg_catalog.pg_class c WHERE c.oid = CAST(:relation AS regclass)
"""


def _schema() -> str:
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    schema_name = runtime_schema or legacy_schema or "mrf"
    if not _SAFE_IDENTIFIER_RE.fullmatch(schema_name):
        raise ValueError(f"Unsafe schema identifier: {schema_name!r}")
    return schema_name


def _copy_schema(schema_name: str) -> str:
    copy_name = "edition_copy" if schema_name == "mrf" else f"{schema_name}_edition_copy"
    if not _SAFE_IDENTIFIER_RE.fullmatch(copy_name):
        raise ValueError(f"Unsafe copy schema identifier: {copy_name!r}")
    return copy_name


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _render_sql(filename: str, schema_name: str, copy_schema_name: str) -> str:
    raw = (_RESOURCES / filename).read_text(encoding="utf-8")
    return raw.replace("__SCHEMA__", _quote(schema_name)).replace("__COPY_SCHEMA__", _quote(copy_schema_name))


def _is_lock_timeout_error(error: Exception) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


def _execute_short_lock(connection, statement: str) -> None:
    previous_timeout = connection.scalar(text("SELECT current_setting('lock_timeout')"))
    try:
        for attempt in range(1, _LOCK_RETRIES + 1):
            try:
                with connection.begin_nested():
                    connection.execute(
                        text("SELECT set_config('lock_timeout', :timeout_value, true)"),
                        {"timeout_value": _LOCK_TIMEOUT},
                    )
                    connection.execute(text(statement))
                return
            except Exception as error:
                if not _is_lock_timeout_error(error) or attempt >= _LOCK_RETRIES:
                    raise
                time.sleep(_LOCK_RETRY_DELAY_SECONDS)
    finally:
        if previous_timeout is not None:
            with connection.begin_nested():
                connection.execute(
                    text("SELECT set_config('lock_timeout', :timeout_value, true)"),
                    {"timeout_value": str(previous_timeout)},
                )


def _revoke_non_owner_acl(connection, kind: str, relation_ref: str, owner: str) -> None:
    _execute_short_lock(connection, f"REVOKE ALL ON {kind} {relation_ref} FROM PUBLIC")
    if kind == "SCHEMA":
        grantees = (
            connection.execute(
                text(
                    "SELECT DISTINCT r.rolname FROM pg_catalog.pg_namespace n, "
                    "LATERAL pg_catalog.aclexplode(n.nspacl) acl "
                    "JOIN pg_catalog.pg_roles r ON r.oid = acl.grantee "
                    "WHERE n.nspname = :name AND r.rolname <> :owner"
                ),
                {"name": relation_ref.strip('"'), "owner": owner},
            )
            .scalars()
            .all()
        )
    else:
        grantees = (
            connection.execute(
                text(
                    "SELECT DISTINCT r.rolname FROM ("
                    "  SELECT acl.grantee FROM pg_catalog.pg_class c, "
                    "    LATERAL pg_catalog.aclexplode(c.relacl) acl "
                    "    WHERE c.oid = to_regclass(:name) "
                    "  UNION "
                    "  SELECT acl.grantee FROM pg_catalog.pg_attribute a, "
                    "    LATERAL pg_catalog.aclexplode(a.attacl) acl "
                    "    WHERE a.attrelid = to_regclass(:name) AND a.attnum > 0 AND NOT a.attisdropped"
                    ") grants "
                    "JOIN pg_catalog.pg_roles r ON r.oid = grants.grantee "
                    "WHERE r.rolname <> :owner"
                ),
                {"name": relation_ref, "owner": owner},
            )
            .scalars()
            .all()
        )
    for grantee in grantees:
        _execute_short_lock(connection, f"REVOKE ALL ON {kind} {relation_ref} FROM {_quote(grantee)}")


def _verify_existing_input_table(connection, existing_ref: str, create_sql: str, copy_schema_name: str) -> None:
    shape_flags = connection.execute(
        text(
            "SELECT c.relpersistence::text, "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid OR i.inhparent = c.oid), "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal), "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class = c.oid) "
            "FROM pg_catalog.pg_class c WHERE c.oid = CAST(:relation AS regclass)"
        ),
        {"relation": existing_ref},
    ).one()
    if shape_flags[0] != "u" or any(shape_flags[1:]):
        raise RuntimeError("custom_import_edition_copy_input_shape_mismatch")
    temp_sql = create_sql.replace(
        f"CREATE UNLOGGED TABLE {_quote(copy_schema_name)}.input",
        "CREATE TEMP TABLE _ci_edition_copy_input_shape",
        1,
    )
    _execute_short_lock(connection, "DROP TABLE IF EXISTS pg_temp._ci_edition_copy_input_shape")
    _execute_short_lock(connection, temp_sql)
    try:
        actual_shape_rows = tuple(connection.execute(text(_INPUT_SHAPE_SQL), {"relation": existing_ref}).one())
        expected_shape_rows = tuple(
            connection.execute(text(_INPUT_SHAPE_SQL), {"relation": "pg_temp._ci_edition_copy_input_shape"}).one()
        )
    finally:
        _execute_short_lock(connection, "DROP TABLE IF EXISTS pg_temp._ci_edition_copy_input_shape")
    if actual_shape_rows != expected_shape_rows:
        raise RuntimeError("custom_import_edition_copy_input_shape_mismatch")


def _verify_existing_ready_view(connection, existing_ref: str, create_view_sql: str, copy_schema_name: str) -> None:
    view_flags = connection.execute(
        text(
            "SELECT "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal), "
            "EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class = c.oid AND r.rulename <> '_RETURN') "
            "FROM pg_catalog.pg_class c WHERE c.oid = CAST(:relation AS regclass)"
        ),
        {"relation": existing_ref},
    ).one()
    if any(view_flags):
        raise RuntimeError("custom_import_edition_copy_ready_view_mismatch")
    temp_sql = create_view_sql.replace(f"{_quote(copy_schema_name)}.ready", "pg_temp._ci_edition_copy_ready_shape", 1)
    _execute_short_lock(connection, "DROP VIEW IF EXISTS pg_temp._ci_edition_copy_ready_shape")
    _execute_short_lock(connection, temp_sql)
    try:
        actual_shape_rows = tuple(connection.execute(text(_VIEW_SHAPE_SQL), {"relation": existing_ref}).one())
        expected_shape_rows = tuple(
            connection.execute(text(_VIEW_SHAPE_SQL), {"relation": "pg_temp._ci_edition_copy_ready_shape"}).one()
        )
    finally:
        _execute_short_lock(connection, "DROP VIEW IF EXISTS pg_temp._ci_edition_copy_ready_shape")
    if actual_shape_rows != expected_shape_rows:
        raise RuntimeError("custom_import_edition_copy_ready_view_mismatch")


def _discover_generation_inserters(connection, schema_name: str, owner: str) -> list[str]:
    gen_ref = f"{_quote(schema_name)}.custom_import_generation"
    grantees = (
        connection.execute(
            text(
                "SELECT DISTINCT r.rolname FROM ("
                "  SELECT acl.grantee FROM pg_catalog.pg_class c, "
                "    LATERAL pg_catalog.aclexplode(c.relacl) acl "
                "    WHERE c.oid = to_regclass(:name) AND acl.privilege_type = 'INSERT' "
                "  UNION "
                "  SELECT acl.grantee FROM pg_catalog.pg_attribute a, "
                "    LATERAL pg_catalog.aclexplode(a.attacl) acl "
                "    WHERE a.attrelid = to_regclass(:name) AND a.attnum > 0 "
                "      AND NOT a.attisdropped AND acl.privilege_type = 'INSERT'"
                ") grants "
                "JOIN pg_catalog.pg_roles r ON r.oid = grants.grantee "
                "WHERE r.rolname <> :owner ORDER BY r.rolname"
            ),
            {"name": gen_ref, "owner": owner},
        )
        .scalars()
        .all()
    )
    return [str(role_name) for role_name in grantees]


def _discover_definer_owners(connection, schema_name: str, owner: str) -> list[str]:
    quoted_schema = _quote(schema_name)
    owners: set[str] = set()
    for func_name in _DEFINER_GUARDS:
        func_owner = connection.scalar(
            text(
                "SELECT pg_catalog.pg_get_userbyid(proowner) "
                "FROM pg_catalog.pg_proc WHERE oid = to_regprocedure(:identity)"
            ),
            {"identity": f"{quoted_schema}.{func_name}()"},
        )
        if func_owner and str(func_owner) != owner:
            owners.add(str(func_owner))
    return sorted(owners)


def _install_staging_objects(connection, schema_name: str, copy_schema_name: str) -> str:
    quoted_schema = _quote(schema_name)
    quoted_copy = _quote(copy_schema_name)
    owner = connection.scalar(
        text("SELECT pg_catalog.pg_get_userbyid(relowner) FROM pg_catalog.pg_class WHERE oid = to_regclass(:name)"),
        {"name": f"{quoted_schema}.custom_import_snapshot_family"},
    )
    if not owner:
        raise RuntimeError("custom_import_edition_copy_snapshot_family_missing")
    owner_name = str(owner)

    statements = tuple(
        part.strip() for part in _render_sql("schema.sql", schema_name, copy_schema_name).split(_BOUNDARY)
    )
    _execute_short_lock(connection, statements[0])
    input_ref = f"{quoted_copy}.input"
    if connection.scalar(text("SELECT to_regclass(:rel)"), {"rel": input_ref}) is None:
        _execute_short_lock(connection, statements[1])
    else:
        _verify_existing_input_table(connection, input_ref, statements[1], copy_schema_name)

    ready_ref = f"{quoted_copy}.ready"
    if connection.scalar(text("SELECT to_regclass(:rel)"), {"rel": ready_ref}) is None:
        _execute_short_lock(connection, statements[2])
    else:
        _verify_existing_ready_view(connection, ready_ref, statements[2], copy_schema_name)

    quoted_owner = _quote(owner_name)
    _execute_short_lock(connection, f"ALTER SCHEMA {quoted_copy} OWNER TO {quoted_owner}")
    _execute_short_lock(connection, f"ALTER TABLE {input_ref} OWNER TO {quoted_owner}")
    _execute_short_lock(connection, f"ALTER VIEW {ready_ref} OWNER TO {quoted_owner}")

    _revoke_non_owner_acl(connection, "SCHEMA", quoted_copy, owner_name)
    _revoke_non_owner_acl(connection, "TABLE", input_ref, owner_name)
    _revoke_non_owner_acl(connection, "TABLE", ready_ref, owner_name)

    for definer_owner in _discover_definer_owners(connection, schema_name, owner_name):
        quoted_role = _quote(definer_owner)
        _execute_short_lock(connection, f"GRANT USAGE ON SCHEMA {quoted_copy} TO {quoted_role}")
        _execute_short_lock(connection, f"GRANT SELECT ON TABLE {input_ref} TO {quoted_role}")

    for writer_role in _discover_generation_inserters(connection, schema_name, owner_name):
        quoted_role = _quote(writer_role)
        _execute_short_lock(connection, f"GRANT USAGE ON SCHEMA {quoted_copy} TO {quoted_role}")
        _execute_short_lock(connection, f"GRANT SELECT ON TABLE {ready_ref} TO {quoted_role}")

    return owner_name


def _extract_marked_block(prosrc: str) -> str:
    start_idx = prosrc.index(_MARKER_BEGIN)
    line_start = prosrc.rfind("\n", 0, start_idx)
    block_start = 0 if line_start < 0 else line_start + 1
    end_marker_idx = prosrc.index(_MARKER_END, start_idx)
    line_end = prosrc.find("\n", end_marker_idx)
    block_end = len(prosrc) if line_end < 0 else line_end
    return prosrc[block_start:block_end]


def _splice_function_body(connection, identity: str, anchor: str, branch_sql: str) -> None:
    installed = connection.execute(
        text(
            "SELECT prosrc, pg_catalog.pg_get_functiondef(oid) AS definition "
            "FROM pg_catalog.pg_proc WHERE oid = to_regprocedure(:identity)"
        ),
        {"identity": identity},
    ).one_or_none()
    if installed is None:
        raise RuntimeError(f"custom_import_edition_copy_function_missing: {identity}")
    prosrc = str(installed.prosrc)
    definition = str(installed.definition)
    expected_block = branch_sql.rstrip()
    if _MARKER_BEGIN in prosrc or _MARKER_END in prosrc:
        if prosrc.count(_MARKER_BEGIN) != 1 or prosrc.count(_MARKER_END) != 1:
            raise RuntimeError(f"custom_import_edition_copy_marker_corrupted: {identity}")
        expected_anchored = f"{expected_block}\n{anchor}"
        if (
            _extract_marked_block(prosrc) == expected_block
            and prosrc.count(expected_anchored) == 1
            and prosrc.replace(expected_anchored, anchor, 1).count(anchor) == 1
        ):
            return
        raise RuntimeError(f"custom_import_edition_copy_branch_drift: {identity}")
    if prosrc.count(anchor) != 1:
        raise RuntimeError(f"custom_import_edition_copy_anchor_mismatch: {identity}")
    updated_src = prosrc.replace(anchor, f"{expected_block}\n{anchor}", 1)
    if definition.count(prosrc) != 1:
        raise RuntimeError(f"custom_import_edition_copy_definition_mismatch: {identity}")
    _execute_short_lock(connection, definition.replace(prosrc, updated_src, 1))


def _remove_spliced_body(connection, identity: str) -> None:
    installed = connection.execute(
        text(
            "SELECT prosrc, pg_catalog.pg_get_functiondef(oid) AS definition "
            "FROM pg_catalog.pg_proc WHERE oid = to_regprocedure(:identity)"
        ),
        {"identity": identity},
    ).one_or_none()
    if installed is None:
        return
    prosrc = str(installed.prosrc)
    definition = str(installed.definition)
    if _MARKER_BEGIN not in prosrc:
        return
    start_idx = prosrc.index(_MARKER_BEGIN)
    line_start = prosrc.rfind("\n", 0, start_idx)
    block_start = 0 if line_start < 0 else line_start + 1
    end_marker_idx = prosrc.index(_MARKER_END, start_idx)
    line_end = prosrc.find("\n", end_marker_idx)
    block_end = len(prosrc) if line_end < 0 else line_end + 1
    restored_src = prosrc[:block_start] + prosrc[block_end:]
    if definition.count(prosrc) != 1:
        raise RuntimeError(f"custom_import_edition_copy_downgrade_mismatch: {identity}")
    _execute_short_lock(connection, definition.replace(prosrc, restored_src, 1))


def upgrade() -> None:
    """Install transaction-scoped edition-copy staging and splice the four existing guards."""
    connection = op.get_bind()
    schema_name = _schema()
    copy_schema_name = _copy_schema(schema_name)
    _install_staging_objects(connection, schema_name, copy_schema_name)
    quoted_schema = _quote(schema_name)
    for func_name, sql_file, anchor in _GUARD_SPECS:
        branch_sql = _render_sql(sql_file, schema_name, copy_schema_name)
        _splice_function_body(connection, f"{quoted_schema}.{func_name}()", anchor, branch_sql)


def downgrade() -> None:
    """Restore original guard bodies and drop staging objects when drained."""
    connection = op.get_bind()
    schema_name = _schema()
    copy_schema_name = _copy_schema(schema_name)
    quoted_schema = _quote(schema_name)
    quoted_copy = _quote(copy_schema_name)
    input_ref = f"{quoted_copy}.input"

    if connection.scalar(text("SELECT to_regclass(:rel)"), {"rel": input_ref}) is not None:
        _execute_short_lock(connection, f"LOCK TABLE {input_ref} IN ACCESS EXCLUSIVE MODE")
        if connection.scalar(text(f"SELECT EXISTS (SELECT 1 FROM {input_ref})")):
            raise RuntimeError("custom_import_edition_copy_downgrade_blocked_active_input")

    for func_name, _sql_file, _anchor in reversed(_GUARD_SPECS):
        _remove_spliced_body(connection, f"{quoted_schema}.{func_name}()")

    _execute_short_lock(connection, f"DROP VIEW IF EXISTS {quoted_copy}.ready")
    _execute_short_lock(connection, f"DROP TABLE IF EXISTS {input_ref}")
    _execute_short_lock(connection, f"DROP SCHEMA IF EXISTS {quoted_copy}")
