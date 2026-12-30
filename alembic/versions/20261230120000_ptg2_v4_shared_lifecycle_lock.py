"""Use shared GC advisory lock in PTG attempt lifecycle triggers and guard.

Revision ID: 20261230120000_ptg2_v4_shared_lifecycle_lock
Revises: 20261226120000_fhir_formulary_named_edition_pointer
"""

from __future__ import annotations

import os

from alembic import op
from db.migration_ptg2_legacy_v3_guard_sql import common_attempt_guard_sql
from db.migration_ptg2_legacy_v3_metadata_reconcile import AUDIT_TABLE
from db.migration_ptg2_v4_attempt_fence import replace_lifecycle_lock_function

revision = "20261230120000_ptg2_v4_shared_lifecycle_lock"
down_revision = "20261226120000_fhir_formulary_named_edition_pointer"
branch_labels = None
depends_on = None


def _schema() -> str:
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must identify the same schema")
    return runtime_schema or legacy_schema or "mrf"


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _qt(schema: str, object_name: str) -> str:
    return f"{_q(schema)}.{_q(object_name)}"


def _replace_common_attempt_guard(schema: str, *, shared: bool) -> None:
    op.execute(
        common_attempt_guard_sql(
            guard=_qt(schema, "guard_ptg2_v4_attempt"),
            legacy_audit=_qt(schema, AUDIT_TABLE),
            snapshot=_qt(schema, "ptg2_snapshot"),
            internal_run=_qt(schema, "ptg2_import_run"),
            fence=_qt(schema, "ptg2_v4_attempt_fence"),
            shared_lifecycle_lock=shared,
        )
    )


def upgrade() -> None:
    """Acquire the global GC fence in SHARED mode so distinct sources never deadlock."""

    schema = _schema()
    replace_lifecycle_lock_function(op, schema, shared=True)
    _replace_common_attempt_guard(schema, shared=True)


def downgrade() -> None:
    """Restore EXCLUSIVE global advisory locking in the attempt lifecycle trigger and guard."""

    schema = _schema()
    replace_lifecycle_lock_function(op, schema, shared=False)
    _replace_common_attempt_guard(schema, shared=False)
