# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Admit exact producer label 3.0 under strict V3 hospital MRF validation.

Revision ID: 20261216190000_hospital_price_v3_0_label
Revises: 20261216120000_replay_address_canon_v8_subpremise_cleanup
"""

from __future__ import annotations

import importlib.util
import time
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from alembic import op

revision = "20261216190000_hospital_price_v3_0_label"
down_revision = "20261216120000_replay_address_canon_v8_subpremise_cleanup"
branch_labels = None
depends_on = None

_CURRENT = "bb8b427a158d00c4de9b7dca2cb97a25b5097b859404e4abe943483f47a1b184"
_V3_LABEL_TAIL = (
    f"(parser_contract_sha256 = '{_CURRENT}' "
    "AND template_version = '3' AND npi_count > 0 "
    "AND attester_name IS NOT NULL)))) "
    "AND location_count > 0"
)
_LOCK_TIMEOUT_MS = "500ms"
_LOCK_RETRY_ATTEMPTS = 10
_LOCK_RETRY_DELAY_SECONDS = 0.2
_STAGED_CONSTRAINT = "hospital_price_version_shape_check_next"


def _upgrade_statements() -> tuple[str, str]:
    """Build the drop and check-constraint DDL from the prior hospital header shape."""

    path = Path(__file__).with_name("20260917100000_hospital_price_csv_v3_label.py")
    spec = importlib.util.spec_from_file_location("_hospital_v3_0_predecessor", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("hospital price shape predecessor unavailable")
    predecessor = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(predecessor)
    drop, shape = predecessor._upgrade_statements()
    if shape.count(_V3_LABEL_TAIL) != 1:
        raise RuntimeError("hospital price V3 producer profile changed")
    v3_0_tail = (
        f"(parser_contract_sha256 = '{_CURRENT}' "
        "AND template_version = '3' AND npi_count > 0 "
        "AND attester_name IS NOT NULL))) OR "
        f"(parser_contract_sha256 = '{_CURRENT}' "
        "AND template_version = '3.0' AND npi_count > 0 "
        "AND attester_name IS NOT NULL)) "
        "AND location_count > 0"
    )
    return drop, shape.replace(_V3_LABEL_TAIL, v3_0_tail, 1)


def _non_blocking_upgrade_statements() -> tuple[str, str, str, str, str]:
    """Split the constraint swap into NOT VALID, VALIDATE, DROP, and RENAME steps."""

    drop, add = _upgrade_statements()
    prefix = " ADD CONSTRAINT hospital_price_version_shape_check CHECK ("
    if prefix not in add or not add.endswith(");"):
        raise RuntimeError("hospital price constraint DDL shape changed")
    alter_prefix, check_body = add.split(prefix, 1)
    check_expr = check_body[:-2]
    drop_staged = f"{alter_prefix} DROP CONSTRAINT IF EXISTS {_STAGED_CONSTRAINT};"
    add_staged = f"{alter_prefix} ADD CONSTRAINT {_STAGED_CONSTRAINT} CHECK ({check_expr}) NOT VALID;"
    validate_staged = f"{alter_prefix} VALIDATE CONSTRAINT {_STAGED_CONSTRAINT};"
    rename_staged = f"{alter_prefix} RENAME CONSTRAINT {_STAGED_CONSTRAINT} TO hospital_price_version_shape_check;"
    return drop_staged, add_staged, validate_staged, drop, rename_staged


def _is_lock_timeout_error(exc: DBAPIError) -> bool:
    orig = getattr(exc, "orig", None)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    return sqlstate == "55P03" or "lock timeout" in str(exc).lower()


def _execute_autocommit_with_lock_timeout(statement: str) -> None:
    bind = op.get_bind()
    prior_timeout = bind.execute(text("SELECT current_setting('lock_timeout')")).scalar_one()
    for attempt in range(_LOCK_RETRY_ATTEMPTS):
        try:
            bind.execute(text("SELECT set_config('lock_timeout', :timeout, false)"), {"timeout": _LOCK_TIMEOUT_MS})
            bind.exec_driver_sql(statement)
            return
        except DBAPIError as exc:
            if not _is_lock_timeout_error(exc) or attempt + 1 >= _LOCK_RETRY_ATTEMPTS:
                raise
            time.sleep(_LOCK_RETRY_DELAY_SECONDS)
        finally:
            bind.execute(text("SELECT set_config('lock_timeout', :timeout, false)"), {"timeout": prior_timeout})


def _swap_constraint_with_lock_timeout(drop_statement: str, rename_statement: str) -> None:
    bind = op.get_bind()
    for attempt in range(_LOCK_RETRY_ATTEMPTS):
        try:
            with bind.begin_nested():
                bind.execute(text("SET LOCAL lock_timeout = '500ms'"))
                bind.exec_driver_sql(drop_statement)
                bind.exec_driver_sql(rename_statement)
            return
        except DBAPIError as exc:
            if not _is_lock_timeout_error(exc) or attempt + 1 >= _LOCK_RETRY_ATTEMPTS:
                raise
            time.sleep(_LOCK_RETRY_DELAY_SECONDS)


def upgrade() -> None:
    """Admit exact V3 label 3.0 without blocking API reads during validation."""

    drop_staged, add_staged, validate_staged, drop_old, rename_staged = _non_blocking_upgrade_statements()
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            for statement in (drop_staged, add_staged, validate_staged):
                op.execute(statement.rstrip(";"))
        op.execute(drop_old.rstrip(";"))
        op.execute(rename_staged.rstrip(";"))
        return
    with op.get_context().autocommit_block():
        _execute_autocommit_with_lock_timeout(drop_staged)
        _execute_autocommit_with_lock_timeout(add_staged)
        op.get_bind().exec_driver_sql(validate_staged)
    _swap_constraint_with_lock_timeout(drop_old, rename_staged)


def downgrade() -> None:
    """Preserve immutable accepted rows rather than make them invalid."""

    return None
