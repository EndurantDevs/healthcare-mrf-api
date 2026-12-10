# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Align stored rate profiles with the supported provider-set size."""

import os
import time

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from alembic import op

revision = "20261210030000_pricing_membership_bound"
down_revision = "20261210020000_ptg_code_dict_and_storage_external"
branch_labels = None
depends_on = None

_CONSTRAINT = "plan_pricing_rate_profile_membership_ck"
_OLD_MAX = 16_384
_NEW_MAX = 49_152


def _execute_metadata_change(bind, statements):
    with bind.begin_nested():
        for statement in statements:
            bind.exec_driver_sql(statement)


def _existing_definition(bind, table):
    return bind.execute(
        text(
            "SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
            "WHERE conrelid = to_regclass(:relation) AND conname = :constraint AND contype = 'c'"
        ),
        {"relation": table, "constraint": _CONSTRAINT},
    ).scalar_one_or_none()


def _retry_metadata_change(bind, statements):
    for attempt in range(5):
        try:
            _execute_metadata_change(bind, statements)
            return
        except DBAPIError as error:
            code = getattr(error.orig, "sqlstate", None) or getattr(error.orig, "pgcode", None)
            if code != "55P03" or attempt == 4:
                raise
            time.sleep(0.1)


def _change_limit(maximum):
    schema = os.environ.get("HLTHPRT_DB_SCHEMA") or os.environ.get("DB_SCHEMA") or "mrf"
    table = '"' + schema.replace('"', '""') + '".plan_pricing_rate_profile'
    statements = []
    if maximum == _OLD_MAX:
        # Prevent a new oversized row between the reader-compatible scan and the switch.
        guard = "pricing_membership_downgrade_20261210030000"
        statements.extend(
            (
                f"LOCK TABLE {table} IN SHARE MODE NOWAIT",
                f"CREATE TEMP TABLE {guard} (membership_count integer CHECK (membership_count <= {_OLD_MAX})) ON COMMIT DROP",
                f"INSERT INTO pg_temp.{guard} SELECT membership_count FROM {table} WHERE membership_count > {_OLD_MAX} LIMIT 1",
            )
        )
    statements.extend(
        (
            f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT",
            f"ALTER TABLE {table} DROP CONSTRAINT {_CONSTRAINT}, ADD CONSTRAINT {_CONSTRAINT} "
            f"CHECK (membership_count BETWEEN 1 AND {maximum}) NOT VALID",
        )
    )
    context = op.get_context()
    if context.as_sql:
        for statement in statements:
            op.execute(statement)
    else:
        bind = op.get_bind()
        expected = f"CHECK (((membership_count >= 1) AND (membership_count <= {maximum})))"
        existing = _existing_definition(bind, table)
        if existing == expected:
            return
        if existing != expected + " NOT VALID":
            _retry_metadata_change(bind, statements)
    # Validation must start after releasing the exclusive metadata lock.
    with context.autocommit_block():
        op.execute(f"ALTER TABLE {table} VALIDATE CONSTRAINT {_CONSTRAINT}")


def upgrade():
    """Accept the full provider-set size supported by the builder."""
    _change_limit(_NEW_MAX)


def downgrade():
    """Restore the previous bound only when every stored profile fits."""
    _change_limit(_OLD_MAX)
