# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Order source and archive swaps that publish the same serving tables."""

import os

from sqlalchemy import text

from alembic import op

revision = "20261210040000_catalog_writer_generation"
down_revision = "20261210030000_pricing_membership_bound"
branch_labels = None
depends_on = None


def _table():
    schema = os.environ.get("HLTHPRT_DB_SCHEMA") or os.environ.get("DB_SCHEMA") or "mrf"
    return '"' + schema.replace('"', '""') + '".catalog_writer_generation'


def upgrade():
    """Initialize the current logical generation for each independently swappable family."""
    table = _table()
    if not op.get_context().as_sql and _has_installed_slots(table):
        return
    op.execute(f"CREATE TABLE {table} (importer text PRIMARY KEY, generation uuid)")
    op.execute(f"INSERT INTO {table} (importer) VALUES ('claims-pricing'), ('drug-claims'), ('clinical-reference')")


def _has_installed_slots(table):
    """Recognize the in-use slots when the normal migration chain reaches a scoped upgrade."""
    bind = op.get_bind()
    if not bind.execute(text("SELECT to_regclass(:name) IS NOT NULL"), {"name": table}).scalar_one():
        return False
    rows = bind.execute(text(f"SELECT importer, pg_typeof(generation)::text FROM {table}")).all()
    expected_rows = {(name, "uuid") for name in ("claims-pricing", "drug-claims", "clinical-reference")}
    if set(rows) != expected_rows or len(rows) != len(expected_rows):
        raise RuntimeError("installed writer generation slots differ")
    return True


def downgrade():
    """Only retire empty slots so an earlier rollback cannot undo a later publication."""
    table = _table()
    op.execute(f"LOCK TABLE {table} IN SHARE MODE NOWAIT")
    op.execute("CREATE TEMP TABLE catalog_writer_downgrade (inactive boolean CHECK (inactive)) ON COMMIT DROP")
    op.execute(
        f"INSERT INTO pg_temp.catalog_writer_downgrade SELECT NOT EXISTS (SELECT FROM {table} WHERE generation IS NOT NULL)"
    )
    op.execute(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT")
    op.execute(f"DROP TABLE {table} RESTRICT")
