# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared PostgreSQL stage-table grant mirroring and post-swap verification helpers."""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import text

logger = logging.getLogger(__name__)

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_ALLOWED_TABLE_PRIVILEGES = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE"})


def _quote_ident(identifier: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def quote_role_name(role_name: str) -> str:
    """Safely double-quote any valid PostgreSQL role name without trimming catalog identifiers."""
    if not isinstance(role_name, str) or not role_name or "\x00" in role_name or role_name.strip().upper() == "PUBLIC":
        raise ValueError(f"Unsafe PostgreSQL role name: {role_name!r}")
    escaped = role_name.replace('"', '""')
    return f'"{escaped}"'


def _configured_reader_roles() -> tuple[str, ...]:
    """Return configured read-only reader role names from environment variables."""
    configured_role_set: set[str] = set()
    for env_key in ("HLTHPRT_DB_READER_USER", "HLTHPRT_SNAPSHOT_EXPORT_READER_USER"):
        configured = os.environ.get(env_key, "").strip()
        if configured:
            configured_role_set.add(configured)
    for raw_extra in os.environ.get("HLTHPRT_DB_READER_ROLES", "").split(","):
        cleaned = raw_extra.strip()
        if cleaned:
            configured_role_set.add(cleaned)
    return tuple(sorted(name for name in configured_role_set if name.upper() != "PUBLIC" and "\x00" not in name))


async def _query_scalar(conn: Any, sql: str, params: Mapping[str, Any]) -> Any:
    if hasattr(conn, "status") and hasattr(conn, "scalar"):
        return await conn.scalar(text(sql), **params)
    if hasattr(conn, "status") and hasattr(conn, "first"):
        row = await conn.first(text(sql), **params)
        if row is None:
            return None
        mapping = getattr(row, "_mapping", None)
        if mapping is not None:
            return next(iter(mapping.values()))
        return row[0]
    result = await conn.execute(text(sql), dict(params))
    return result.scalar()


async def _query_all(conn: Any, sql: str, params: Mapping[str, Any]) -> list[Any]:
    if hasattr(conn, "status") and hasattr(conn, "all"):
        return list(await conn.all(text(sql), **params))
    result = await conn.execute(text(sql), dict(params))
    return list(result.all())


async def _exec_ddl(conn: Any, sql: str) -> None:
    if hasattr(conn, "status"):
        await conn.status(sql)
        return
    await conn.execute(text(sql))


def _row_grant(row: Any) -> tuple[str, str, bool]:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        raw_grantable = mapping.get("is_grantable", False)
        return str(mapping["rolname"]), str(mapping["priv"]).upper(), _is_grantable_flag(raw_grantable)
    raw_grantable = row[2] if len(row) > 2 else False
    return str(row[0]), str(row[1]).upper(), _is_grantable_flag(raw_grantable)


def _is_grantable_flag(raw_value: Any) -> bool:
    if isinstance(raw_value, bool):
        return raw_value
    return str(raw_value or "").strip().upper() in {"YES", "TRUE", "T", "1"}


def _row_first(row: Any) -> str:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None and "rolname" in mapping:
        return str(mapping["rolname"])
    return str(row[0])


async def existing_configured_reader_roles(conn: Any) -> tuple[str, ...]:
    """Return configured reader env roles that exist as non-superuser non-system roles in pg_roles."""
    configured = _configured_reader_roles()
    if not configured:
        return ()
    rows = await _query_all(
        conn,
        """
        SELECT r.rolname
        FROM pg_catalog.pg_roles AS r
        WHERE r.rolname = ANY(CAST(:role_names AS text[]))
          AND NOT r.rolsuper
          AND r.rolname <> current_user
          AND NOT starts_with(r.rolname, 'pg_')
        ORDER BY r.rolname
        """,
        {"role_names": list(configured)},
    )
    found_roles = tuple(_row_first(row) for row in rows if _row_first(row))
    missing_role_set = set(configured) - set(found_roles)
    if missing_role_set:
        logger.warning(
            "Configured reader roles missing from pg_catalog.pg_roles (skipped): %s",
            ", ".join(sorted(missing_role_set)),
        )
    return found_roles


async def collect_direct_select_grantees(conn: Any, schema: str, table_name: str) -> set[str]:
    """Return direct and non-inherited SELECT grantee role names on schema.table_name."""
    live_rel = f"{_quote_ident(schema)}.{_quote_ident(table_name)}"
    has_live = bool(await _query_scalar(conn, "SELECT to_regclass(:rel) IS NOT NULL", {"rel": live_rel}))
    if not has_live:
        return set()
    grant_rows = await _query_all(
        conn,
        """
        SELECT grantee AS rolname
        FROM information_schema.table_privileges
        WHERE table_schema = :schema_name
          AND table_name = :table_name
          AND grantee <> current_user
          AND grantee <> 'PUBLIC'
          AND NOT starts_with(grantee, 'pg_')
          AND privilege_type = 'SELECT'
        UNION
        SELECT r.rolname
        FROM pg_catalog.pg_roles AS r
        WHERE NOT r.rolsuper
          AND r.rolname <> current_user
          AND NOT starts_with(r.rolname, 'pg_')
          AND NOT pg_catalog.has_table_privilege('public', CAST(:live_rel AS regclass), 'SELECT')
          AND pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'SELECT')
          AND NOT EXISTS (
              SELECT 1
              FROM pg_catalog.pg_auth_members AS mem
              JOIN pg_catalog.pg_roles AS parent_role ON parent_role.oid = mem.roleid
              WHERE mem.member = r.oid
                AND mem.inherit_option
                AND NOT parent_role.rolsuper
                AND pg_catalog.has_table_privilege(parent_role.oid, CAST(:live_rel AS regclass), 'SELECT')
          )
        ORDER BY 1
        """,
        {"schema_name": schema, "table_name": table_name, "live_rel": live_rel},
    )
    return {
        role_name
        for grant_row in grant_rows
        if (role_name := _row_first(grant_row)) and role_name.strip().upper() != "PUBLIC"
    }


async def _collect_live_table_grants(conn: Any, schema: str, live_table: str) -> dict[tuple[str, str], bool]:
    """Read direct table privileges and grantability on live_table without flattening group memberships."""
    live_rel = f"{_quote_ident(schema)}.{_quote_ident(live_table)}"
    has_live = bool(await _query_scalar(conn, "SELECT to_regclass(:rel) IS NOT NULL", {"rel": live_rel}))
    if not has_live:
        return {}

    grant_rows = await _query_all(
        conn,
        """
        SELECT grantee AS rolname,
               privilege_type AS priv,
               BOOL_OR(is_grantable = 'YES') AS is_grantable
        FROM information_schema.table_privileges
        WHERE table_schema = :schema_name
          AND table_name = :table_name
          AND grantee <> current_user
          AND grantee <> 'PUBLIC'
          AND NOT starts_with(grantee, 'pg_')
          AND privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')
        GROUP BY grantee, privilege_type
        ORDER BY grantee, privilege_type
        """,
        {"schema_name": schema, "table_name": live_table},
    )
    grants_by_pair: dict[tuple[str, str], bool] = {}
    for grant_row in grant_rows:
        role_name, privilege_type, is_grantable = _row_grant(grant_row)
        if privilege_type in _ALLOWED_TABLE_PRIVILEGES and role_name and role_name.strip().upper() != "PUBLIC":
            pair = (role_name, privilege_type)
            grants_by_pair[pair] = grants_by_pair.get(pair, False) or is_grantable
    return grants_by_pair


async def mirror_stage_table_grants(
    conn: Any,
    schema: str,
    table_pairs: Sequence[tuple[str, str]],
    *,
    select_only: bool = False,
) -> dict[str, frozenset[str]]:
    """Mirror live table grants plus configured reader SELECT grants onto staged tables before swap.

    Runs outside the rename transaction so no lock_timeout budget is spent on GRANT DDL.
    Returns ``{live_table: frozenset(select_roles)}`` for post-swap privilege verification.
    """
    q_schema = _quote_ident(schema)
    configured_readers = await existing_configured_reader_roles(conn)
    expected_select_by_table: dict[str, frozenset[str]] = {}
    for live_table, stage_table in table_pairs:
        q_stage = _quote_ident(stage_table)
        grants_by_pair = await _collect_live_table_grants(conn, schema, live_table)
        if select_only:
            grants_by_pair = {
                (role_name, "SELECT"): False
                for (role_name, privilege_type) in grants_by_pair
                if privilege_type == "SELECT"
            }
        for reader_role in configured_readers:
            grants_by_pair.setdefault((reader_role, "SELECT"), False)
        for (role_name, privilege_type), is_grantable in sorted(grants_by_pair.items()):
            grant_opt = " WITH GRANT OPTION" if (is_grantable and not select_only) else ""
            await _exec_ddl(
                conn,
                f"GRANT {privilege_type} ON TABLE {q_schema}.{q_stage} TO {quote_role_name(role_name)}{grant_opt};",
            )
        expected_select_by_table[live_table] = frozenset(
            role_name for role_name, privilege_type in grants_by_pair if privilege_type == "SELECT"
        )
    return expected_select_by_table


async def verify_published_table_select_grants(
    conn: Any,
    schema: str,
    expected_select_by_table: Mapping[str, frozenset[str]],
) -> None:
    """Assert that every expected reader role retains effective SELECT access on each published live table."""
    q_schema = _quote_ident(schema)
    for live_table, expected_roles in expected_select_by_table.items():
        if not expected_roles:
            continue
        live_rel = f"{q_schema}.{_quote_ident(live_table)}"
        rows = await _query_all(
            conn,
            """
            SELECT r.rolname
            FROM pg_catalog.pg_roles AS r
            WHERE r.rolname = ANY(CAST(:role_names AS text[]))
              AND NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'SELECT')
            ORDER BY r.rolname
            """,
            {"role_names": sorted(expected_roles), "live_rel": live_rel},
        )
        missing_role_list = [_row_first(row) for row in rows if _row_first(row)]
        if missing_role_list:
            missing_text = ", ".join(missing_role_list)
            raise RuntimeError(
                f"Post-publish SELECT privilege check failed for {live_rel}; missing roles: {missing_text}"
            )
