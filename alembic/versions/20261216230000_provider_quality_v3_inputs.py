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
_CANONICAL_PG_TYPES: dict[str, str] = {
    "DOUBLE PRECISION": "double precision",
    "NUMERIC(16, 2)": "numeric(16,2)",
    "VARCHAR": "character varying",
    "VARCHAR(1)": "character varying(1)",
    "VARCHAR(32)": "character varying(32)",
    "VARCHAR(64)": "character varying(64)",
    "INTEGER": "integer",
    "BOOLEAN": "boolean",
}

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


def _validate_schema(schema: str) -> str:
    normalized_schema = (schema or "").strip()
    if not _SCHEMA_PATTERN.match(normalized_schema):
        raise ValueError(f"Invalid target schema name: {schema!r}")
    return normalized_schema


def _schema_name() -> str:
    return _validate_schema(os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")


def _selected_table_additions(
    table_names: tuple[str, ...] | list[str] | set[str] | None,
) -> tuple[tuple[str, tuple[tuple[str, str], ...]], ...]:
    if table_names is None:
        return _TABLE_COLUMN_ADDITIONS
    requested_tables = set(table_names)
    known_tables = {table_name for table_name, _column_specs in _TABLE_COLUMN_ADDITIONS}
    unknown_tables = sorted(requested_tables - known_tables)
    if unknown_tables:
        raise ValueError(f"Unsupported migration table subset: {', '.join(unknown_tables)}")
    return tuple(table_spec for table_spec in _TABLE_COLUMN_ADDITIONS if table_spec[0] in requested_tables)


def _existing_columns_by_name(
    connection,
    schema: str,
    table_name: str,
) -> dict[str, tuple[str, bool]] | None:
    """Return {column_name: (format_type, attnotnull)} for an existing table, or None if absent."""
    relation_oid = connection.execute(
        text(
            "SELECT pg_class.oid "
            "FROM pg_catalog.pg_class AS pg_class "
            "JOIN pg_catalog.pg_namespace AS pg_namespace ON pg_namespace.oid = pg_class.relnamespace "
            "WHERE pg_namespace.nspname = :schema_name "
            "AND pg_class.relname = :table_name "
            "AND pg_class.relkind IN ('r', 'p')"
        ),
        {"schema_name": schema, "table_name": table_name},
    ).scalar()
    if relation_oid is None:
        return None
    attribute_records = connection.execute(
        text(
            "SELECT pg_attribute.attname, "
            "pg_catalog.format_type(pg_attribute.atttypid, pg_attribute.atttypmod), "
            "pg_attribute.attnotnull "
            "FROM pg_catalog.pg_attribute AS pg_attribute "
            "WHERE pg_attribute.attrelid = :relation_oid "
            "AND pg_attribute.attnum > 0 "
            "AND NOT pg_attribute.attisdropped"
        ),
        {"relation_oid": relation_oid},
    ).all()
    return {
        str(column_name): (str(column_type), bool(is_not_null))
        for column_name, column_type, is_not_null in attribute_records
    }


def _missing_column_specs(
    table_name: str,
    column_specs: tuple[tuple[str, str], ...],
    existing_by_name: dict[str, tuple[str, bool]],
) -> list[tuple[str, str]]:
    """Return missing column specs and reject existing columns with incompatible type or nullability."""
    missing_specs: list[tuple[str, str]] = []
    for column_name, column_type in column_specs:
        existing_column = existing_by_name.get(column_name)
        if existing_column is None:
            missing_specs.append((column_name, column_type))
            continue
        actual_type, is_not_null = existing_column
        expected_type = _CANONICAL_PG_TYPES[column_type]
        if actual_type != expected_type or is_not_null:
            nullability_label = "NOT NULL " if is_not_null else ""
            raise RuntimeError(
                f"Incompatible existing column {table_name}.{column_name}: "
                f"expected nullable {expected_type}, found {nullability_label}{actual_type}"
            )
    return missing_specs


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


def _require_autocommit_connection(connection) -> None:
    """Reject non-autocommit connections so lock_timeout applies per statement without holding locks across retries."""
    if connection.get_execution_options().get("isolation_level") != "AUTOCOMMIT":
        raise RuntimeError("Per-table v3 column DDL requires an AUTOCOMMIT connection")


def apply_table_column_additions(
    connection,
    schema: str,
    *,
    table_names: tuple[str, ...] | list[str] | set[str] | None = None,
) -> list[str]:
    """Add missing nullable v3.0 columns for selected tables under 100ms lock_timeout and return altered tables."""
    target_schema = _validate_schema(schema)
    selected_tables = _selected_table_additions(table_names)
    _require_autocommit_connection(connection)
    altered_tables: list[str] = []
    connection.execute(text(f"SET lock_timeout = '{_LOCK_TIMEOUT}'"))
    try:
        for table_name, column_specs in selected_tables:
            existing_by_name = _existing_columns_by_name(connection, target_schema, table_name)
            if existing_by_name is None:
                continue
            missing_specs = _missing_column_specs(table_name, column_specs, existing_by_name)
            if not missing_specs:
                continue
            clauses = ", ".join(
                f"ADD COLUMN IF NOT EXISTS {column_name} {column_type}" for column_name, column_type in missing_specs
            )
            _execute_table_ddl_with_retry(
                connection,
                f'ALTER TABLE "{target_schema}"."{table_name}" {clauses}',
            )
            altered_tables.append(table_name)
    finally:
        connection.execute(text("RESET lock_timeout"))
    return altered_tables


def apply_table_column_removals(
    connection,
    schema: str,
    *,
    table_names: tuple[str, ...] | list[str] | set[str] | None = None,
) -> list[str]:
    """Drop present v3.0 columns for selected tables under 100ms lock_timeout and return altered tables."""
    target_schema = _validate_schema(schema)
    selected_tables = _selected_table_additions(table_names)
    _require_autocommit_connection(connection)
    altered_tables: list[str] = []
    connection.execute(text(f"SET lock_timeout = '{_LOCK_TIMEOUT}'"))
    try:
        for table_name, column_specs in reversed(selected_tables):
            existing_by_name = _existing_columns_by_name(connection, target_schema, table_name)
            if existing_by_name is None:
                continue
            present_columns = [
                column_name for column_name, _column_type in column_specs if column_name in existing_by_name
            ]
            if not present_columns:
                continue
            clauses = ", ".join(f"DROP COLUMN IF EXISTS {column_name}" for column_name in present_columns)
            _execute_table_ddl_with_retry(
                connection,
                f'ALTER TABLE "{target_schema}"."{table_name}" {clauses}',
            )
            altered_tables.append(table_name)
    finally:
        connection.execute(text("RESET lock_timeout"))
    return altered_tables


def upgrade() -> None:
    """Add nullable v3.0 columns non-blockingly using per-table autocommit DDL under 100ms lock_timeout."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            try:
                for table_name, column_specs in _TABLE_COLUMN_ADDITIONS:
                    clauses = ", ".join(
                        f"ADD COLUMN IF NOT EXISTS {column_name} {column_type}"
                        for column_name, column_type in column_specs
                    )
                    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {clauses}')
            finally:
                op.execute("RESET lock_timeout")
            return
        apply_table_column_additions(op.get_bind(), schema)


def downgrade() -> None:
    """Drop the additive v3.0 columns non-blockingly using per-table autocommit DDL under 100ms lock_timeout."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            try:
                for table_name, column_specs in reversed(_TABLE_COLUMN_ADDITIONS):
                    clauses = ", ".join(
                        f"DROP COLUMN IF EXISTS {column_name}" for column_name, _column_type in column_specs
                    )
                    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {clauses}')
            finally:
                op.execute("RESET lock_timeout")
            return
        apply_table_column_removals(op.get_bind(), schema)
