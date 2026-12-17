# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Replay V7 canonical address functions and expanded evidence-alias match rules.

Revision ID: 20261213020000_replay_address_canon_v7_and_evidence_alias_rules
Revises: 20261213010000_address_corroboration_v8_calibration
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from alembic import op

revision = "20261213020000_replay_address_canon_v7_and_evidence_alias_rules"
down_revision = "20261213010000_address_corroboration_v8_calibration"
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


def _reg_sql_literal(schema: str, signature: str) -> str:
    quoted_schema = '"' + schema.replace('"', '""') + '"'
    if "(" in signature:
        name, args = signature.split("(", 1)
        reg = f'{quoted_schema}."{name.replace(chr(34), chr(34) * 2)}"({args}'
    else:
        reg = f'{quoted_schema}."{signature.replace(chr(34), chr(34) * 2)}"'
    return "'" + reg.replace("'", "''") + "'"


def _is_v7_display_current(bind, foundation, schema: str) -> bool:
    """Confirm the replayed display humanizer and formatted renderer are current."""
    has_display_fn = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_humanize_component_v2(text,text,boolean)')}) IS NOT NULL;"
        ).scalar()
    )
    qschema = foundation._quote_ident(schema)
    if has_display_fn and not bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {qschema}.addr_humanize_component_v2('100 MAIN ST BLDG A STE 2', 'line1', true)
                    = '100 Main Street, Building A, Suite 2'
                AND {qschema}.addr_humanize_component_v2('FLOOR 3', 'line2', true)
                    = 'Floor 3'
                AND {qschema}.addr_humanize_component_v2('100 MAIN RT', 'line1', true)
                    = '100 Main Route';
            """
        ).scalar()
    ):
        return False
    has_formatted_fn = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_formatted_address_v2(text,text,text,text,text,text)')}) IS NOT NULL;"
        ).scalar()
    )
    if not has_formatted_fn:
        return True
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {qschema}.addr_formatted_address_v2('100 MAIN RT', 'STE 2', 'AUSTIN', 'TX', '78701', 'US')
                    = '100 Main Route, Suite 2, Austin, TX 78701'
                AND {qschema}.addr_formatted_address_v2('100 Main St', 'Floor 3', 'Austin', 'TX', '78701-1234', 'US')
                    = '100 Main Street, Floor 3, Austin, TX 78701-1234';
            """
        ).scalar()
    )


def _is_v7_replay_current(bind, foundation, schema: str) -> bool:
    """Confirm the V7 canonical, display, and evidence-alias SQL functions are active."""
    qschema = foundation._quote_ident(schema)
    identity = f"{qschema}.addr_identity_key_v1"
    place = "'Austin', 'TX', '78701', 'US'"
    has_v7_canon = bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {identity}('100 Oak Rd', 'PHARMACY', {place})
                    = {identity}('100 Oak Rd', '', {place})
                AND {identity}('PO Box #10200', '', {place})
                    = {identity}('PO Box 10200', '', {place})
                AND {identity}('200 NE Pine St Fl 4', 'Bldg 2', {place})
                    = {identity}('200 NE Pine St Bldg 2 Flr 4', '', {place})
                AND {identity}('500 N La Cañada Dr', '', {place})
                    = {identity}('500 N La Canada Dr', '', {place})
                AND {identity}('400 Rt 100', 'Ste 105', {place})
                    = {identity}('400 Route 100', 'Ste 105', {place})
                AND {identity}('123 Main St North Lobby', 'north lobby', {place})
                    = {identity}('123 Main St North', 'Lobby', {place});
            """
        ).scalar()
    )
    if not has_v7_canon or not _is_v7_display_current(bind, foundation, schema):
        return False
    has_evidence_fn = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_evidence_alias_match_v1(text,text,text,text,text,text,text,text,text,text,text,text,uuid)')}) IS NOT NULL;"
        ).scalar()
    )
    if not has_evidence_fn:
        return True
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT EXISTS (
                SELECT 1
                FROM {qschema}.addr_evidence_alias_match_v1(
                    '100 Main St', 'Unit 200', {place},
                    '100 Main St', 'Ste 200', {place},
                    {qschema}.addr_key_v1('100 Main St', 'Ste 200', {place})
                )
                WHERE match_rule = 'unit_designator_synonym'
            ) AND EXISTS (
                SELECT 1
                FROM {qschema}.addr_evidence_alias_match_v1(
                    '100 Main St', '', {place},
                    '100 N Main St', '', {place},
                    {qschema}.addr_key_v1('100 N Main St', '', {place})
                )
                WHERE match_rule = 'missing_directional'
            );
            """
        ).scalar()
    )


def _refresh_candidate_match_rule_constraint(bind, evidence_alias, schema: str) -> None:
    qschema = evidence_alias._q(schema)
    candidates = f"{qschema}.{evidence_alias._q('address_alias_candidate_v1')}"
    table_exists = bool(
        bind.exec_driver_sql(
            f"SELECT to_regclass({_reg_sql_literal(schema, 'address_alias_candidate_v1')}) IS NOT NULL;"
        ).scalar()
    )
    if not table_exists:
        return
    match_rules = ", ".join(evidence_alias._ql(rule) for rule in evidence_alias._MATCH_RULES)
    bind.exec_driver_sql("SET LOCAL lock_timeout = '500ms';")
    bind.exec_driver_sql(
        f"""
        ALTER TABLE {candidates}
            DROP CONSTRAINT IF EXISTS address_alias_candidate_v1_match_evidence_ck;
        """
    )
    bind.exec_driver_sql(
        f"""
        ALTER TABLE {candidates}
            ADD CONSTRAINT address_alias_candidate_v1_match_evidence_ck CHECK (
                num_nonnulls(
                    match_rule, match_classification,
                    evidence_npi, evidence_npi_count
                ) = 0
                OR (
                    num_nonnulls(
                        match_rule, match_classification,
                        evidence_npi, evidence_npi_count
                    ) = 4
                    AND match_rule IN ({match_rules})
                    AND match_classification = 'exact'
                    AND evidence_npi BETWEEN 1000000000 AND 2999999999
                    AND {qschema}.public_evidence_npi_valid(evidence_npi::text)
                    AND evidence_npi_count >= 1
                )
            ) NOT VALID;
        """
    )
    with op.get_context().autocommit_block():
        op.execute(
            f"""
            ALTER TABLE {candidates}
                VALIDATE CONSTRAINT address_alias_candidate_v1_match_evidence_ck;
            """
        )


def _refresh_v7_display_functions(bind, display_v2, schema: str) -> None:
    renderers = (
        ("addr_humanize_component_v2(text,text,boolean)", display_v2._humanize_component_function_sql),
        ("addr_formatted_address_v2(text,text,text,text,text,text)", display_v2._formatted_address_function_sql),
    )
    for signature, builder in renderers:
        if bind.exec_driver_sql(f"SELECT to_regprocedure({_reg_sql_literal(schema, signature)}) IS NOT NULL;").scalar():
            bind.exec_driver_sql(
                builder(schema, compound_units=False, subpremise_cleanup=False, ruleset_version=7).strip()
            )


def upgrade() -> None:
    """Replay V7 canonical address functions and expanded evidence-alias match rules."""
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_v7_replay",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay_v7_replay",
    )
    evidence_alias = _migration_module(
        "20260816020000_address_evidence_alias.py",
        "_address_evidence_alias_v7_replay",
    )
    display_v2 = _migration_module(
        "20260815010000_address_formatted_display_v2.py",
        "_address_formatted_display_v2_v7_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if _is_v7_replay_current(bind, foundation, schema):
            return
        raise RuntimeError(
            "Canonical address SQL functions need the V7 replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema, ruleset_version=7))
    _refresh_v7_display_functions(bind, display_v2, schema)
    has_evidence_fn = bool(
        bind.exec_driver_sql(
            f"SELECT to_regprocedure({_reg_sql_literal(schema, 'addr_evidence_alias_match_v1(text,text,text,text,text,text,text,text,text,text,text,text,uuid)')}) IS NOT NULL;"
        ).scalar()
    )
    if has_evidence_fn:
        bind.exec_driver_sql(evidence_alias._evidence_match_function_sql(schema, match_ruleset_version=1).strip())
    _refresh_candidate_match_rule_constraint(bind, evidence_alias, schema)
    if not _is_v7_replay_current(bind, foundation, schema):
        raise RuntimeError("Canonical V7 address and evidence-alias function replay did not take effect")


def downgrade() -> None:
    """Keep the replayed V7 functions; prior definitions contained unit and parity defects."""
    return None
