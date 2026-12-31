"""Create client-managed custom_networks schema and cap standard network ID sequence.

Revision ID: 20261231010000_custom_client_networks
Revises: 20261230120000_ptg2_v4_shared_lifecycle_lock
"""

from __future__ import annotations

from alembic import op
from process.custom_network_schema import (
    ALL_CUSTOM_NETWORK_TABLES,
    CUSTOM_NETWORK_SCHEMA,
    CUSTOM_NETWORK_SEQUENCE,
    ensure_custom_networks_schema_sync,
)

revision = "20261231010000_custom_client_networks"
down_revision = "20261230120000_ptg2_v4_shared_lifecycle_lock"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Bootstrap custom_networks schema, tables (including taxonomy_array), indexes, sequence cap, and grants."""
    bind = op.get_bind()
    ensure_custom_networks_schema_sync(bind, include_indexes=True)


def downgrade() -> None:
    """Drop custom_networks tables, sequence, and schema without touching standard network identities."""
    for table_name in reversed(ALL_CUSTOM_NETWORK_TABLES):
        op.execute(f"DROP TABLE IF EXISTS {CUSTOM_NETWORK_SCHEMA}.{table_name}")
    op.execute(f"DROP SEQUENCE IF EXISTS {CUSTOM_NETWORK_SCHEMA}.{CUSTOM_NETWORK_SEQUENCE}")
    op.execute(f"DROP SCHEMA IF EXISTS {CUSTOM_NETWORK_SCHEMA}")
