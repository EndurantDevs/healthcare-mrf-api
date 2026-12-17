# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Replay V7 canonical address functions with compound-unit separator preservation.

Revision ID: 20261215120000_replay_address_canon_v7_compound_units
Revises: 20261215010000_grant_ptg_code_dict_privileges
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from alembic import op

revision = "20261215120000_replay_address_canon_v7_compound_units"
down_revision = "20261215010000_grant_ptg_code_dict_privileges"
branch_labels = None
depends_on = None


def _migration_module(filename: str, module_name: str):
    path = Path(__file__).with_name(filename)
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load migration module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _is_compound_unit_fix_current(bind, foundation, schema: str) -> bool:
    """Confirm SQL functions preserve compound-unit separators and reject spaced-digit joins."""
    qschema = foundation._quote_ident(schema)
    identity = f"{qschema}.addr_identity_key_v1"
    place = "'Austin', 'TX', '78701', 'US'"
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {identity}('100 Main St', 'Ste 1 & 2', {place})
                    <> {identity}('100 Main St', 'Ste 12', {place})
                AND {identity}('100 Main St', 'Ste 10/12', {place})
                    <> {identity}('100 Main St', 'Ste 1012', {place})
                AND {identity}('100 Main St', 'Ste A & B', {place})
                    <> {identity}('100 Main St', 'Ste AB', {place})
                AND (
                    (
                        {qschema}.addr_unit_norm_v1('100 Main St', 'Fl 1 2') = ''
                        AND {qschema}.addr_unit_norm_v1('100 Main St', 'Fl 12') = ''
                    )
                    OR {identity}('100 Main St', 'Fl 1 2', {place})
                        <> {identity}('100 Main St', 'Fl 12', {place})
                )
                AND {identity}('100 Main St', 'Ste 1 2', {place})
                    <> {identity}('100 Main St', 'Ste 12', {place})
                AND {identity}('100 Main St', 'Ste 1 & 2', {place})
                    = {identity}('100 Main St', 'Ste 1-2', {place})
                AND {identity}('100 Main St', 'Ste 1-A', {place})
                    = {identity}('100 Main St', 'Ste 1A', {place});
            """
        ).scalar()
    )


def upgrade() -> None:
    """Replay canonical address SQL functions to fix compound-unit over-merging."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v7_compound_replay",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay_v7_compound_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if _is_compound_unit_fix_current(bind, foundation, schema):
            return
        raise RuntimeError(
            "Canonical address SQL functions need the compound-unit replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema, ruleset_version=7))
    if not _is_compound_unit_fix_current(bind, foundation, schema):
        raise RuntimeError("Canonical V7 compound-unit SQL function replay did not take effect")


def downgrade() -> None:
    """Keep the replayed canonical functions; prior definitions over-merged compound units."""
    return None
