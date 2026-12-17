# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add additive v3.0 provider quality and claims-pricing columns."""

from __future__ import annotations

import os
import random
import re
import time

from sqlalchemy import text

from alembic import op

revision = "20261216230000_provider_quality_v3_inputs"
down_revision = "20261216220000_restore_ptg_code_uniqueness_and_graph_lookup"
branch_labels = None
depends_on = None

_SCHEMA_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOCK_RETRY_ATTEMPTS = 8
_LOCK_BASE_BACKOFF_SECONDS = 0.2

_TABLE_COLUMN_ADDITIONS: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (
        "pricing_provider",
        (
            ("med_tot_benes", "DOUBLE PRECISION"),
            ("med_tot_srvcs", "DOUBLE PRECISION"),
            ("med_tot_allowed_amount", "NUMERIC(16, 2)"),
            ("med_tot_standardized_amount", "NUMERIC(16, 2)"),
            ("drug_tot_allowed_amount", "NUMERIC(16, 2)"),
            ("bene_avg_risk_score", "DOUBLE PRECISION"),
            ("bene_avg_age", "DOUBLE PRECISION"),
            ("bene_dual_count", "DOUBLE PRECISION"),
            ("bene_age_lt65_count", "DOUBLE PRECISION"),
        ),
    ),
    (
        "pricing_provider_procedure_location",
        (
            ("reported_code", "VARCHAR"),
            ("drug_ind", "VARCHAR(1)"),
            ("total_beneficiaries", "DOUBLE PRECISION"),
            ("total_services", "DOUBLE PRECISION"),
            ("total_beneficiary_day_services", "DOUBLE PRECISION"),
            ("total_allowed_amount", "NUMERIC(16, 2)"),
            ("total_standardized_amount", "NUMERIC(16, 2)"),
            ("total_submitted_charges", "DOUBLE PRECISION"),
        ),
    ),
    (
        "pricing_qpp_provider",
        (
            ("attribution_type", "VARCHAR(32)"),
            ("reporting_row_count", "INTEGER"),
            ("reporting_org_count", "INTEGER"),
            ("quality_score_spread", "DOUBLE PRECISION"),
        ),
    ),
    (
        "pricing_svi_zcta",
        (("release_year", "INTEGER"),),
    ),
    (
        "pricing_provider_quality_feature",
        (
            ("cost_proc_oe", "DOUBLE PRECISION"),
            ("cost_med_per_bene", "DOUBLE PRECISION"),
            ("cost_matched_allowed_share", "DOUBLE PRECISION"),
            ("cost_matched_service_share", "DOUBLE PRECISION"),
            ("cost_summary_coverage", "DOUBLE PRECISION"),
            ("utilization_day_rate", "DOUBLE PRECISION"),
            ("utilization_raw_day_rate", "DOUBLE PRECISION"),
            ("effective_bene_n", "DOUBLE PRECISION"),
            ("bene_avg_risk_score", "DOUBLE PRECISION"),
            ("facility_service_share", "DOUBLE PRECISION"),
            ("dual_eligible_share", "DOUBLE PRECISION"),
        ),
    ),
    (
        "pricing_provider_quality_peer_target",
        (
            ("provider_class", "VARCHAR(32)"),
            ("selected_ring", "INTEGER"),
            ("peer_n_appropriateness", "INTEGER"),
            ("peer_n_cost", "INTEGER"),
            ("peer_n_effectiveness", "INTEGER"),
            ("target_log_appropriateness_sum", "DOUBLE PRECISION"),
            ("target_log_appropriateness_sq_sum", "DOUBLE PRECISION"),
            ("target_log_cost_sum", "DOUBLE PRECISION"),
            ("target_log_cost_sq_sum", "DOUBLE PRECISION"),
            ("target_effectiveness_iqr", "DOUBLE PRECISION"),
            ("cov_cost_approp", "DOUBLE PRECISION"),
            ("est_peer_n", "INTEGER"),
            ("est_rr_point", "DOUBLE PRECISION"),
            ("est_rr_p10", "DOUBLE PRECISION"),
            ("est_rr_p25", "DOUBLE PRECISION"),
            ("est_rr_p75", "DOUBLE PRECISION"),
            ("est_rr_p90", "DOUBLE PRECISION"),
            ("est_score_0_100", "DOUBLE PRECISION"),
            ("est_rr_cost", "DOUBLE PRECISION"),
            ("est_rr_approp", "DOUBLE PRECISION"),
            ("est_rr_effect", "DOUBLE PRECISION"),
            ("cost_p01", "DOUBLE PRECISION"),
            ("cost_p99", "DOUBLE PRECISION"),
            ("approp_p01", "DOUBLE PRECISION"),
            ("approp_p99", "DOUBLE PRECISION"),
            ("qpp_q25_0", "DOUBLE PRECISION"),
            ("qpp_q25_1", "DOUBLE PRECISION"),
            ("qpp_q25_2", "DOUBLE PRECISION"),
            ("qpp_q50_0", "DOUBLE PRECISION"),
            ("qpp_q50_1", "DOUBLE PRECISION"),
            ("qpp_q50_2", "DOUBLE PRECISION"),
            ("qpp_q75_0", "DOUBLE PRECISION"),
            ("qpp_q75_1", "DOUBLE PRECISION"),
            ("qpp_q75_2", "DOUBLE PRECISION"),
        ),
    ),
    (
        "pricing_provider_quality_measure",
        (
            ("log_risk_ratio", "DOUBLE PRECISION"),
            ("log_variance", "DOUBLE PRECISION"),
            ("shrinkage_reliability", "DOUBLE PRECISION"),
            ("measure_peer_n", "INTEGER"),
        ),
    ),
    (
        "pricing_provider_quality_domain",
        (
            ("log_risk_ratio", "DOUBLE PRECISION"),
            ("log_variance", "DOUBLE PRECISION"),
            ("shrinkage_reliability", "DOUBLE PRECISION"),
        ),
    ),
    (
        "pricing_provider_quality_score",
        (
            ("claims_only_score_0_100", "DOUBLE PRECISION"),
            ("claims_only_rr_point", "DOUBLE PRECISION"),
            ("active_domain_count", "INTEGER"),
            ("qpp_attribution_type", "VARCHAR(32)"),
            ("qpp_conflict_flag", "BOOLEAN"),
        ),
    ),
    (
        "pricing_quality_run",
        (
            ("model_version", "VARCHAR(32)"),
            ("published_years", "VARCHAR(64)"),
        ),
    ),
)


def _schema_name() -> str:
    schema = (os.getenv("HLTHPRT_DB_SCHEMA") or "mrf").strip() or "mrf"
    if not _SCHEMA_PATTERN.match(schema):
        raise ValueError(f"Invalid target schema name: {schema!r}")
    return schema


def _has_table(connection, schema: str, table_name: str) -> bool:
    regclass_name = connection.execute(
        text("SELECT to_regclass(:relation_name)"),
        {"relation_name": f'"{schema}"."{table_name}"'},
    ).scalar()
    return regclass_name is not None


def _is_lock_timeout_error(exc: BaseException) -> bool:
    visited_ids: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        pgcode = getattr(current, "pgcode", None) or getattr(current, "sqlstate", None)
        if pgcode in {"55P03", "40P01"}:
            return True
        message = str(current).lower()
        if any(marker in message for marker in ("55p03", "lock timeout", "could not obtain lock", "deadlock detected")):
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


_LOCK_TIMEOUT = "100ms"


def _execute_table_ddl_with_retry(
    connection,
    alter_sql: str,
) -> None:
    """Execute one idempotent autocommit table DDL under a 100ms lock_timeout with jittered retries."""
    for attempt in range(1, _LOCK_RETRY_ATTEMPTS + 1):
        try:
            connection.execute(text(alter_sql))
            return
        except Exception as exc:
            if not _is_lock_timeout_error(exc) or attempt >= _LOCK_RETRY_ATTEMPTS:
                raise
            jitter = random.uniform(0.0, 0.1)
            time.sleep(_LOCK_BASE_BACKOFF_SECONDS * attempt + jitter)


def upgrade() -> None:
    """Add nullable v3.0 columns non-blockingly using per-table autocommit DDL under 100ms lock_timeout."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        connection = op.get_bind()
        connection.execute(text(f"SET lock_timeout = '{_LOCK_TIMEOUT}'"))
        try:
            for table_name, column_specs in _TABLE_COLUMN_ADDITIONS:
                clauses = ", ".join(
                    f"ADD COLUMN IF NOT EXISTS {column_name} {column_type}" for column_name, column_type in column_specs
                )
                if op.get_context().as_sql:
                    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {clauses}')
                    continue
                if not _has_table(connection, schema, table_name):
                    continue
                _execute_table_ddl_with_retry(
                    connection,
                    f'ALTER TABLE "{schema}"."{table_name}" {clauses}',
                )
        finally:
            connection.execute(text("RESET lock_timeout"))


def downgrade() -> None:
    """Drop the additive v3.0 columns non-blockingly using per-table autocommit DDL under 100ms lock_timeout."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        connection = op.get_bind()
        connection.execute(text(f"SET lock_timeout = '{_LOCK_TIMEOUT}'"))
        try:
            for table_name, column_specs in reversed(_TABLE_COLUMN_ADDITIONS):
                clauses = ", ".join(
                    f"DROP COLUMN IF EXISTS {column_name}" for column_name, _column_type in column_specs
                )
                if op.get_context().as_sql:
                    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {clauses}')
                    continue
                if not _has_table(connection, schema, table_name):
                    continue
                _execute_table_ddl_with_retry(
                    connection,
                    f'ALTER TABLE "{schema}"."{table_name}" {clauses}',
                )
        finally:
            connection.execute(text("RESET lock_timeout"))
