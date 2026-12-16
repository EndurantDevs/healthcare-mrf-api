"""Reapply canonical functions for repeated bare line-two units."""

from __future__ import annotations

import importlib.util
from pathlib import Path

from alembic import op

revision = "20260713150000_address_canonical_repeated_line2_unit"
down_revision = "20260713120000_provider_directory_fhir_completeness"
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


def _repeated_line2_unit_is_current(bind, foundation, schema: str) -> bool:
    qschema = foundation._quote_ident(schema)
    return bool(
        bind.exec_driver_sql(
            f"""
            SELECT
                {qschema}.addr_unit_norm_v1(
                    '2100 STANTONSBURG RD GME OFFICE',
                    'GME OFFICE'
                ) IN ('ofc', '')
                AND {qschema}.addr_street_norm_v1(
                    '2100 STANTONSBURG RD GME OFFICE',
                    'GME OFFICE'
                ) = '2100stantonsburgrdgme'
                AND {qschema}.addr_identity_key_v1(
                    '2100 STANTONSBURG RD GME OFFICE',
                    'GME OFFICE',
                    'GREENVILLE',
                    'NC',
                    '27834-2818',
                    'US'
                ) IN (
                    'v2|2100stantonsburgrdgme|ofc||NC|27834|US|street',
                    'v2|2100stantonsburgrdgme|||NC|27834|US|street'
                );
            """
        ).scalar()
    )


def upgrade():
    foundation = _migration_module(
        "20260611100000_address_canonical_foundation.py",
        "_address_canonical_foundation_repeated_line2",
    )
    prior_replay = _migration_module(
        "20260625123000_reapply_address_canonical_unit_parser.py",
        "_address_canonical_unit_replay",
    )
    schema = foundation._schema()
    bind = op.get_bind()
    if not prior_replay._functions_owned_by_current_user(bind, schema):
        if _repeated_line2_unit_is_current(bind, foundation, schema):
            return
        raise RuntimeError(
            "Canonical address SQL functions need the repeated line-two unit replay, "
            f"but the current database user does not own functions in schema {schema!r}."
        )
    foundation._exec_sql_batch(bind, foundation._create_functions_sql(schema))
    if not _repeated_line2_unit_is_current(bind, foundation, schema):
        raise RuntimeError("Canonical repeated line-two unit replay did not take effect")


def downgrade():
    return None
