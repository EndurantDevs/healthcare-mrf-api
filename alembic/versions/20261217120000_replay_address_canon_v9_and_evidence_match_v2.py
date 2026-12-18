# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Replay V9 canonical address, display, and evidence-match v2 SQL functions.

Revision ID: 20261217120000_replay_address_canon_v9_and_evidence_match_v2
Revises: 20261217130000_hospital_pricing_analytics_summary
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

from alembic import op

revision = "20261217120000_replay_address_canon_v9_and_evidence_match_v2"
down_revision = "20261217130000_hospital_pricing_analytics_summary"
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


def _reg_sql_literal(schema: str, object_name: str) -> str:
    """Return a single-quoted SQL regclass/regprocedure literal preserving quoted schema case."""
    qschema = f'"{schema.replace(chr(34), chr(34) * 2)}"'
    return "'" + f"{qschema}.{object_name}".replace("'", "''") + "'"


def _is_v9_display_current(bind, qschema: str, schema: str) -> bool:
    """Confirm V2 display renderers retain Room, paired Building/Tower, PMB, and RM routes."""
    humanizer = f"{qschema}.addr_humanize_component_v2"
    has_humanizer = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_humanize_component_v2(text,text,boolean)')}) IS NOT NULL;"
        ).scalar()
    )
    if has_humanizer:
        humanizer_ok = bool(
            bind.exec_driver_sql(
                f"""
                SELECT
                    {humanizer}('100 MAIN ST BLDG A STE 2', 'line1', true)
                        = '100 Main Street, Building A, Suite 2'
                    AND {humanizer}('100 RM 620', 'line1', true)
                        = '100 RM 620'
                    AND {humanizer}('PMB # 84', 'line2_streetless', true)
                        = 'PMB 84';
                """
            ).scalar()
        )
        if not humanizer_ok:
            return False
    has_display = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_formatted_address_v2(text,text,text,text,text,text)')}) IS NOT NULL;"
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
                    = '100 Main Street, Building A, Suite 200, Austin, TX 78701'
                AND {formatted}('100 Main St', 'Room 405', 'Austin', 'TX', '78701', 'US')
                    = '100 Main Street, Room 405, Austin, TX 78701'
                AND {formatted}('100 Main St', 'PMB # 84', 'Austin', 'TX', '78701', 'US')
                    = '100 Main Street, PMB 84, Austin, TX 78701';
            """
        ).scalar()
    )


def _is_v2_evidence_match_current(bind, qschema: str, schema: str) -> bool:
    """Confirm addr_evidence_alias_match_v1 rejects compound/highway/PMB/Room false matches."""
    sig = "addr_evidence_alias_match_v1(text,text,text,text,text,text,text,text,text,text,text,text,uuid)"
    has_fn = bool(
        bind.exec_driver_sql(f"SELECT to_regprocedure({_reg_sql_literal(schema, sig)}) IS NOT NULL;").scalar()
    )
    if not has_fn:
        return True
    place = "'Austin', 'TX', '78701', 'US'"
    matcher = f"{qschema}.addr_evidence_alias_match_v1"
    key_fn = f"{qschema}.addr_key_v1"
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                NOT EXISTS (
                    SELECT 1 FROM {matcher}(
                        '100 Main St 1 & 2', '', {place},
                        '100 Main St', 'Ste 12', {place},
                        {key_fn}('100 Main St', 'Ste 12', {place})
                    )
                )
                AND NOT EXISTS (
                    SELECT 1 FROM {matcher}(
                        '100 Main St', '10/12', {place},
                        '100 Main St', 'Ste 1012', {place},
                        {key_fn}('100 Main St', 'Ste 1012', {place})
                    )
                )
                AND NOT EXISTS (
                    SELECT 1 FROM {matcher}(
                        '1060 S US Hwy 27/441', '', {place},
                        '1060 S US Hwy 27', 'Ste 441', {place},
                        {key_fn}('1060 S US Hwy 27', 'Ste 441', {place})
                    )
                )
                AND NOT EXISTS (
                    SELECT 1 FROM {matcher}(
                        '100 Main St', 'Room 1', {place},
                        '100 Main St', 'Suite 1', {place},
                        {key_fn}('100 Main St', 'Suite 1', {place})
                    )
                )
                AND EXISTS (
                    SELECT 1 FROM {matcher}(
                        '7200 State Highway 161 230', '', {place},
                        '7200 State Highway 161', 'Ste 230', {place},
                        {key_fn}('7200 State Highway 161', 'Ste 230', {place})
                    )
                    WHERE match_rule = 'candidate_confirmed_bare_unit'
                );
            """
        ).scalar()
    )


def _is_v9_replay_current(bind, foundation, schema: str) -> bool:
    """Confirm V9 canonical, display, and V2 evidence-alias SQL functions are active."""
    qschema = foundation._quote_ident(schema)
    identity = f"{qschema}.addr_identity_key_v1"
    unit = f"{qschema}.addr_unit_norm_v1"
    place = "'Austin', 'TX', '78701', 'US'"
    canon_ok = bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {unit}('100 Main St', 'Building A, Suite 200') = 'bldga~ste200'
                AND {unit}('100 Main St', 'Suite 200, Building A') = 'bldga~ste200'
                AND {identity}('100 Main St', 'Building A, Suite 200', {place})
                    <> {identity}('100 Main St', 'Building B, Suite 200', {place})
                AND {identity}('100 Main St', 'Building A, Suite 200', {place})
                    <> {identity}('100 Main St', 'Building Aste200', {place})
                AND {unit}('100 Main St', 'Room 405') = 'rm405'
                AND {identity}('100 Main St', 'Room 405', {place})
                    <> {identity}('100 Main St', 'Room 406', {place})
                AND {unit}('100 Main St', 'Floor 3') = ''
                AND {unit}('100 Main St', 'PMB 84') = 'pmb84'
                AND {unit}('100 Main St', 'Suite 200, PMB 84') = 'ste200~pmb84'
                AND {identity}('100 RM 620', '', {place})
                    <> {identity}('100 RM 2222', '', {place})
                AND {unit}('100 RM 620 Ste 3', '') = 'ste3'
                AND {identity}('100 Main St 1 & 2', '', {place})
                    <> {identity}('100 Main St 12', '', {place})
                AND {identity}('2845 US 2 & 41', '', {place})
                    <> {identity}('2845 US 241', '', {place})
                AND {qschema}.addr_street_norm_v1('Post Office', 'Box #42') = 'pobox42'
                AND {qschema}.addr_street_norm_v1('P.O. B/', 'O/X 42') = 'pobox42'
                AND {qschema}.addr_street_norm_v1('PO Box #OX42', '') = 'poboxox42'
                AND {unit}('Post Office', 'Box #42') = '';
            """
        ).scalar()
    )
    if not canon_ok:
        return False
    return _is_v9_display_current(bind, qschema, schema) and _is_v2_evidence_match_current(bind, qschema, schema)


def _replay_display_and_matcher_functions(
    bind: Any,
    schema: str,
    display_v2: Any,
    evidence_alias: Any,
    *,
    ruleset_version: int,
    match_ruleset_version: int,
) -> None:
    """Replay installed Display V2 and evidence-alias matcher functions for the target rulesets."""
    has_humanizer = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_humanize_component_v2(text,text,boolean)')}) IS NOT NULL;"
        ).scalar()
    )
    if has_humanizer:
        bind.exec_driver_sql(
            display_v2._humanize_component_function_sql(
                schema,
                compound_units=True,
                subpremise_cleanup=True,
                ruleset_version=ruleset_version,
            ).strip()
        )
    has_formatted = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_formatted_address_v2(text,text,text,text,text,text)')}) IS NOT NULL;"
        ).scalar()
    )
    if has_formatted:
        bind.exec_driver_sql(
            display_v2._formatted_address_function_sql(
                schema,
                compound_units=True,
                subpremise_cleanup=True,
                ruleset_version=ruleset_version,
            ).strip()
        )
    ev_sig = "addr_evidence_alias_match_v1(text,text,text,text,text,text,text,text,text,text,text,text,uuid)"
    has_evidence_fn = bool(
        bind.exec_driver_sql(f"SELECT to_regprocedure({_reg_sql_literal(schema, ev_sig)}) IS NOT NULL;").scalar()
    )
    if has_evidence_fn:
        bind.exec_driver_sql(
            evidence_alias._evidence_match_function_sql(
                schema,
                match_ruleset_version=match_ruleset_version,
            ).strip()
        )


def _advance_alias_generation_if_present(bind, schema: str) -> None:
    """Bump alias generation across canonical ruleset transitions so stale unified rows fail freshness checks."""
    state_literal = _reg_sql_literal(schema, "address_alias_state_v1")
    has_state = bool(bind.exec_driver_sql(f"SELECT to_regclass({state_literal}) IS NOT NULL;").scalar())
    if not has_state:
        return
    can_update = bool(
        bind.exec_driver_sql(
            f"SELECT has_table_privilege(current_user, to_regclass({state_literal}), 'UPDATE');"
        ).scalar()
    )
    if can_update:
        qschema = f'"{schema.replace(chr(34), chr(34) * 2)}"'
        bind.exec_driver_sql(
            f"UPDATE {qschema}.address_alias_state_v1 "
            "SET generation = generation + 1, updated_at = NOW() "
            "WHERE singleton = true;"
        )


def upgrade() -> None:
    """Replay V9 canonical functions, V9 display renderers, and V2 evidence-alias matcher."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v9_replay",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay_v9_replay",
    )
    display_v2 = _migration_module(
        "20260815010000_address_formatted_display_v2.py",
        "_address_formatted_display_v2_v9_replay",
    )
    evidence_alias = _migration_module(
        "20260816020000_address_evidence_alias.py",
        "_address_evidence_alias_v9_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    is_current = _is_v9_replay_current(bind, foundation, schema)
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if is_current:
            return
        raise RuntimeError(
            "Canonical address SQL functions need the V9 + evidence-match V2 replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema, ruleset_version=9))
    _replay_display_and_matcher_functions(
        bind,
        schema,
        display_v2,
        evidence_alias,
        ruleset_version=9,
        match_ruleset_version=2,
    )
    if not is_current:
        _advance_alias_generation_if_present(bind, schema)
    if not _is_v9_replay_current(bind, foundation, schema):
        raise RuntimeError("Canonical V9 + evidence-match V2 SQL function replay did not take effect")


def downgrade() -> None:
    """Restore V8 canonical and display SQL functions."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v9_downgrade",
    )
    display_v2 = _migration_module(
        "20260815010000_address_formatted_display_v2.py",
        "_address_formatted_display_v2_v9_downgrade",
    )
    evidence_alias = _migration_module(
        "20260816020000_address_evidence_alias.py",
        "_address_evidence_alias_v9_downgrade",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema, ruleset_version=8))
    _replay_display_and_matcher_functions(
        bind,
        schema,
        display_v2,
        evidence_alias,
        ruleset_version=8,
        match_ruleset_version=1,
    )
    _advance_alias_generation_if_present(bind, schema)
