# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reapply canonical address functions with V5 mile-word and inline-unit rules."""

from __future__ import annotations

import importlib.util
from pathlib import Path

from alembic import op

revision = "20261208120000_replay_address_canon_v5_functions"
down_revision = "20261207150000_address_payer_corroboration_columns"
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


def _is_canon_v5_current(bind, foundation, schema: str) -> bool:
    qschema = foundation._quote_ident(schema)
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {qschema}.addr_street_token_norm_context_v1('eight', 'mile') = '8'
                AND {qschema}.addr_premise_identity_key_v1(
                    '100 Main St 200',
                    '',
                    'Austin',
                    'TX',
                    '78701',
                    'US'
                ) = {qschema}.addr_premise_identity_key_v1(
                    '100 Main St',
                    '',
                    'Austin',
                    'TX',
                    '78701',
                    'US'
                );
            """
        ).scalar()
    )


def upgrade() -> None:
    """Replay existing canonical address SQL functions and confirm V5 rules are live."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v5_replay",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay_v5_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if _is_canon_v5_current(bind, foundation, schema):
            return
        raise RuntimeError(
            "Canonical address SQL functions need the V5 canonicalization replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema))
    if not _is_canon_v5_current(bind, foundation, schema):
        raise RuntimeError("Canonical V5 address function replay did not take effect")


def downgrade() -> None:
    """Keep the replayed functions; prior definitions split inline units and spelled mile roads."""
    return None
