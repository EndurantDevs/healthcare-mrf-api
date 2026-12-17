# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Refresh the existing display renderers without changing canonical keys or stored rows."""

from pathlib import Path
from runpy import run_path

from sqlalchemy import text

from alembic import op

revision = "20261213030000_preserve_compound_suite_display"
down_revision = "20261213020000_replay_address_canon_v7_and_evidence_alias_rules"
branch_labels = None
depends_on = None


def _refresh_display(*, compound_units: bool) -> None:
    display = run_path(str(Path(__file__).with_name("20260815010000_address_formatted_display_v2.py")))
    schema = display["_schema"]()
    renderers = (
        ("addr_humanize_component_v2(text,text,boolean)", "_humanize_component_function_sql"),
        ("addr_formatted_address_v2(text,text,text,text,text,text)", "_formatted_address_function_sql"),
    )
    for signature, builder in renderers:
        if not op.get_context().as_sql:
            qualified = display["_q"](schema) + "." + signature
            if not op.get_bind().scalar(
                text("SELECT to_regprocedure(:signature) IS NOT NULL"), {"signature": qualified}
            ):
                continue
        op.execute(
            display[builder](
                schema,
                compound_units=compound_units,
                subpremise_cleanup=compound_units,
                ruleset_version=8 if compound_units else 7,
            )
        )


def upgrade() -> None:
    """Preserve compound units in existing display routines without rewriting rows."""
    _refresh_display(compound_units=True)


def downgrade() -> None:
    """Restore the prior renderer behavior while leaving stored keys intact."""
    _refresh_display(compound_units=False)
