# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Replay V8 canonical address functions and display subpremise/ZIP+4 cleanup.

Revision ID: 20261216120000_replay_address_canon_v8_subpremise_cleanup
Revises: 20261215120000_replay_address_canon_v7_compound_units
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from alembic import op

revision = "20261216120000_replay_address_canon_v8_subpremise_cleanup"
down_revision = "20261215120000_replay_address_canon_v7_compound_units"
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


def _is_v8_display_current(bind, qschema: str, schema: str) -> bool:
    """Confirm each installed V2 display renderer reflects V8 subpremise and ZIP+4 cleanup."""
    humanizer = f"{qschema}.addr_humanize_component_v2"
    has_humanizer = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure('{schema}.addr_humanize_component_v2(text,text,boolean)') IS NOT NULL;"
        ).scalar()
    )
    if has_humanizer:
        humanizer_ok = bool(
            bind.exec_driver_sql(
                f"""
                SELECT
                    {humanizer}('100 MAIN ST BLDG A STE 2', 'line1', true)
                        = '100 Main Street, Suite 2'
                    AND {humanizer}('PMB # 84', 'line2_streetless', true)
                        = 'PMB 84';
                """
            ).scalar()
        )
        if not humanizer_ok:
            return False
    has_display = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure('{schema}.addr_formatted_address_v2(text,text,text,text,text,text)') IS NOT NULL;"
        ).scalar()
    )
    if not has_display:
        return True
    formatted = f"{qschema}.addr_formatted_address_v2"
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {formatted}('100 Main St', 'Floor 3', 'Austin', 'TX', '78701-1234', 'US')
                    = '100 Main Street, Austin, TX 78701'
                AND {formatted}('100 Main St, Building A', 'Suite 200', 'Austin', 'TX', '787011234', 'US')
                    = '100 Main Street, Suite 200, Austin, TX 78701'
                AND {formatted}('100 Main St, Building A', 'Floor 2', 'Austin', 'TX', '78701', 'US')
                    = '100 Main Street, Building A, Austin, TX 78701'
                AND {formatted}(NULL, 'PMB # 84', 'Austin', 'TX', '78701', 'US')
                    = 'PMB 84, Austin, TX 78701';
            """
        ).scalar()
    )


def _is_v8_subpremise_cleanup_current(bind, foundation, schema: str) -> bool:
    """Confirm V8 canonical unit stripping and V2 display cleanup are installed."""
    qschema = foundation._quote_ident(schema)
    identity = f"{qschema}.addr_identity_key_v1"
    place = "'Austin', 'TX', '78701', 'US'"
    canon_ok = bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {identity}('100 Main St', 'Floor 3', {place})
                    = {identity}('100 Main St', '', {place})
                AND {identity}('100 Main St', '9th & 12th Floor', {place})
                    = {identity}('100 Main St', '', {place})
                AND {identity}('100 Main St', '2nd Floor East Wing Suite 208', {place})
                    = {identity}('100 Main St', 'Suite 208', {place})
                AND {identity}('100 Main St', 'Office 200', {place})
                    = {identity}('100 Main St', 'Suite 200', {place})
                AND {identity}('100 Main St', 'Building B, Suite 200', {place})
                    = {identity}('100 Main St', 'Suite 200', {place})
                AND {identity}('100 Main St', 'Building B', {place})
                    <> {identity}('100 Main St', '', {place})
                AND {identity}('100 Main St', 'Mail Stop 196', {place})
                    = {identity}('100 Main St', '', {place})
                AND {identity}('100 Main St', 'PMB 84', {place})
                    = {identity}('100 Main St', '', {place})
                AND {identity}('334-A MS 15 S', '', {place})
                    <> {identity}('334-A', '', {place});
            """
        ).scalar()
    )
    if not canon_ok:
        return False
    return _is_v8_display_current(bind, qschema, schema)


def upgrade() -> None:
    """Replay V8 canonical functions and display renderers with subpremise/ZIP+4 cleanup."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v8_replay",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay_v8_replay",
    )
    display_v2 = _migration_module(
        "20260815010000_address_formatted_display_v2.py",
        "_address_formatted_display_v2_v8_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if _is_v8_subpremise_cleanup_current(bind, foundation, schema):
            return
        raise RuntimeError(
            "Canonical address SQL functions need the V8 subpremise cleanup replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema, ruleset_version=8))
    has_humanizer = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure('{schema}.addr_humanize_component_v2(text,text,boolean)') IS NOT NULL;"
        ).scalar()
    )
    if has_humanizer:
        bind.exec_driver_sql(
            display_v2._humanize_component_function_sql(
                schema,
                compound_units=True,
                subpremise_cleanup=True,
                ruleset_version=8,
            ).strip()
        )
    has_formatted = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure('{schema}.addr_formatted_address_v2(text,text,text,text,text,text)') IS NOT NULL;"
        ).scalar()
    )
    if has_formatted:
        bind.exec_driver_sql(
            display_v2._formatted_address_function_sql(
                schema,
                compound_units=True,
                subpremise_cleanup=True,
                ruleset_version=8,
            ).strip()
        )
    if not _is_v8_subpremise_cleanup_current(bind, foundation, schema):
        raise RuntimeError("Canonical V8 subpremise cleanup SQL function replay did not take effect")


def downgrade() -> None:
    """Restore pre-cleanup display renderers while leaving V8 canonical functions intact."""
    display_v2 = _migration_module(
        "20260815010000_address_formatted_display_v2.py",
        "_address_formatted_display_v2_v8_downgrade",
    )
    schema = display_v2._schema()
    bind = op.get_bind()
    has_humanizer = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure('{schema}.addr_humanize_component_v2(text,text,boolean)') IS NOT NULL;"
        ).scalar()
    )
    if has_humanizer:
        bind.exec_driver_sql(
            display_v2._humanize_component_function_sql(
                schema,
                compound_units=True,
                subpremise_cleanup=False,
                ruleset_version=8,
            ).strip()
        )
    has_formatted = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure('{schema}.addr_formatted_address_v2(text,text,text,text,text,text)') IS NOT NULL;"
        ).scalar()
    )
    if has_formatted:
        bind.exec_driver_sql(
            display_v2._formatted_address_function_sql(
                schema,
                compound_units=True,
                subpremise_cleanup=False,
                ruleset_version=8,
            ).strip()
        )
