# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reapply canonical address functions with the V6 line-pair rules."""

from __future__ import annotations

import importlib.util
from pathlib import Path

from alembic import op

revision = "20261211090000_replay_address_canon_v6_functions"
down_revision = "20261210040000_catalog_writer_generation"
branch_labels = None
depends_on = None


def _migration_module(filename: str, module_name: str):
    path = Path(__file__).with_name(filename)
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load address canonical migration from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _is_canon_v6_current(bind, foundation, schema: str) -> bool:
    qschema = foundation._quote_ident(schema)
    identity = f"{qschema}.addr_identity_key_v1"
    place = "'Austin', 'TX', '78701', 'US'"
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {identity}('500 Oak Ave SE', 'Example Medical Group West', {place})
                    = {identity}('500 Oak Ave SE', '', {place})
                AND {identity}('Example Clinic Inc', '609 N 18th St', {place})
                    = {identity}('609 N 18th St', '', {place})
                AND {identity}('123 Main St', 'Example Tower, Suite 200', {place})
                    = {identity}('123 Main St', 'Ste 200', {place});
            """
        ).scalar()
    )


def upgrade() -> None:
    """Replay existing canonical address SQL functions and confirm V6 rules are live."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v6_replay",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay_v6_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if _is_canon_v6_current(bind, foundation, schema):
            return
        raise RuntimeError(
            "Canonical address SQL functions need the V6 canonicalization replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema))
    if not _is_canon_v6_current(bind, foundation, schema):
        raise RuntimeError("Canonical V6 address function replay did not take effect")


def downgrade() -> None:
    """Keep the replayed functions; prior definitions kept names from either line in the street."""
    return None
