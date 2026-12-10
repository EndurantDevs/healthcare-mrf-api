# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Register complete named pricing generations without altering serving tables."""

import os

from sqlalchemy import text

from alembic import op

revision = "20261210220000_pricing_factor_graph"
down_revision = "20261211090000_replay_address_canon_v6_functions"
branch_labels = None
depends_on = None


def _table():
    schema = os.environ.get("HLTHPRT_DB_SCHEMA") or os.environ.get("DB_SCHEMA") or "mrf"
    return '"' + schema.replace('"', '""') + '".plan_pricing_factor_generation'


_DEFINITION = """(
        projection_id text PRIMARY KEY CHECK (projection_id ~ '^[0-9a-f]{64}$'),
        contract_version text NOT NULL CHECK (contract_version='plan_pricing_factorized_v5'),
        state text NOT NULL CHECK (state='ready'),
        binding_manifest_digest text NOT NULL CHECK (binding_manifest_digest ~ '^[0-9a-f]{64}$'),
        binding_manifest jsonb NOT NULL CHECK (jsonb_typeof(binding_manifest)='array'),
        provider_signature text NOT NULL CHECK (provider_signature ~ '^[0-9a-f]{64}$'),
        content_digest text NOT NULL CHECK (content_digest ~ '^[0-9a-f]{64}$'),
        counts jsonb NOT NULL CHECK (jsonb_typeof(counts)='object'),
        build_seconds double precision NOT NULL CHECK (build_seconds >= 0 AND build_seconds < 'Infinity'::double precision)
    )"""
_SHAPE_SQL = text("""
SELECT c.relpersistence::text,c.relkind::text,
       (SELECT array_agg(ARRAY[a.attname::text, format_type(a.atttypid,a.atttypmod),
               a.attnotnull::text, a.attidentity::text, a.attgenerated::text, a.atthasdef::text] ORDER BY a.attnum)
          FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),
       (SELECT array_agg(pg_get_constraintdef(k.oid) ORDER BY pg_get_constraintdef(k.oid))
          FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype IN ('c','p','u','f','x'))
  FROM pg_catalog.pg_class c WHERE c.oid=to_regclass(:relation)
""")


def upgrade():
    """Install the registry once and verify equivalent native constraints on replay."""
    connection = op.get_bind()
    relation = _table()
    existing = connection.execute(_SHAPE_SQL, {"relation": relation}).one_or_none()
    if existing is None:
        op.execute(f"CREATE TABLE {relation} {_DEFINITION}")
        return
    op.execute(f"CREATE TEMP TABLE pricing_factor_registry_shape {_DEFINITION} ON COMMIT DROP")
    expected = connection.execute(_SHAPE_SQL, {"relation": "pg_temp.pricing_factor_registry_shape"}).one()
    if existing[0] != "p" or existing[1:] != expected[1:]:
        raise ValueError("pricing generation registry shape differs")
    op.execute("DROP TABLE pg_temp.pricing_factor_registry_shape")


def downgrade():
    """Preserve the additive registry under readers and across revision replay."""
    if op.get_bind().scalar(text(f"SELECT EXISTS(SELECT 1 FROM {_table()})")):
        raise ValueError("published pricing generations require this revision")
