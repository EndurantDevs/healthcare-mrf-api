# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Typed column expressions for Provider Directory artifact scope projections."""

from __future__ import annotations

from typing import Any

from sqlalchemy.dialects import postgresql
from sqlalchemy.sql.sqltypes import JSON as SQLAlchemyJSON

PARSED_PAYLOAD_SQL = "parsed.payload_jsonb"
# Parse each payload once: OFFSET 0 stops the planner inlining the jsonb cast into every column.
PARSED_PAYLOAD_JOIN = "JOIN LATERAL (SELECT resource.payload_json::jsonb AS payload_jsonb OFFSET 0) AS parsed ON TRUE"
_DATASET_TIMESTAMP_SQL = "COALESCE(dataset.published_at, dataset.validated_at, dataset.created_at)"
_FHIR_INSTANT_RE = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$"
)


def _resource_updated_at_sql(payload_sql: str) -> str:
    """Return naive UTC fhir_meta.lastUpdated when valid, falling back to dataset timestamps."""
    raw_last_updated = f"TRIM({payload_sql} #>> '{{fhir_meta,lastUpdated}}')"
    return (
        "COALESCE("
        f"CASE WHEN {raw_last_updated} ~ '{_FHIR_INSTANT_RE}' "
        f"AND pg_catalog.pg_input_is_valid({raw_last_updated}, 'timestamp with time zone') "
        f"THEN (CAST({raw_last_updated} AS timestamptz) AT TIME ZONE 'UTC') END, "
        "dataset.published_at, dataset.validated_at, dataset.created_at)"
    )


def payload_column_sql(column: Any, payload_sql: str = "resource.payload_json::jsonb") -> str:
    """Return one typed scope column read from the selected dataset resource."""
    column_name = column.name
    if column_name == "source_id":
        return "selected.source_id"
    if column_name == "resource_id":
        return "resource.resource_id"
    if column_name == "last_seen_run_id":
        return "selected.evidence_run_id"
    if column_name == "observed_at":
        return _DATASET_TIMESTAMP_SQL
    if column_name == "updated_at":
        return _resource_updated_at_sql(payload_sql)
    json_key = "'" + str(column_name).replace("'", "''") + "'"
    if isinstance(column.type, SQLAlchemyJSON):
        return f"CAST({payload_sql} -> {json_key} AS json)"
    column_type = column.type.compile(dialect=postgresql.dialect())
    return f"CAST({payload_sql} ->> {json_key} AS {column_type})"
