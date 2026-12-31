# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for artifact source and resource scope projection batches."""

from __future__ import annotations

from typing import Any

from process import provider_directory_named_edition as named_source_editions
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.provider_directory_artifact_scope_projection import PARSED_PAYLOAD_JOIN, PARSED_PAYLOAD_SQL
from process.provider_directory_artifact_scope_projection import (
    payload_column_sql as _provider_directory_artifact_payload_column_sql,
)

__all__ = (
    "_artifact_resource_batch_insert_sql",
    "_artifact_resource_batch_projection_sql",
    "_artifact_resource_batch_select_sql",
    "_artifact_resource_header_relation",
    "_artifact_resource_input_relation",
    "_provider_directory_artifact_payload_column_sql",
    "_provider_directory_artifact_projection_count_sql",
    "_provider_directory_artifact_projection_values",
    "_provider_directory_artifact_resource_insert_sql",
    "_provider_directory_artifact_resource_select_sql",
    "_provider_directory_artifact_source_insert_sql",
    "_provider_directory_artifact_source_projection_sql",
    "_provider_directory_artifact_source_select_sql",
)


def _provider_directory_artifact_source_select_sql(
    model: Any,
    schema: str,
) -> str:
    """Select the exact typed source rows used by count and insert."""

    columns = ", ".join(f"source.{monolith_attr('_q')(column.name)}" for column in model.__table__.columns)
    return f"""
        SELECT {columns}
          FROM {monolith_attr("_qt")(schema, model.__tablename__)} AS source
         WHERE source.source_id = ANY(CAST(:source_ids AS varchar[]))
         ORDER BY source.source_id
    """.strip()


def _provider_directory_artifact_source_insert_sql(
    model: Any,
    schema: str,
    table_name: str,
) -> str:
    """Insert the exact typed source-row SELECT used by projection."""

    columns = ", ".join(monolith_attr("_q")(column.name) for column in model.__table__.columns)
    select_sql = monolith_override(
        "_provider_directory_artifact_source_select_sql", _provider_directory_artifact_source_select_sql
    )(
        model,
        schema,
    )
    return f"""
        INSERT INTO {monolith_attr("_qt")(schema, table_name)} ({columns})
        {select_sql};
    """


def _provider_directory_artifact_projection_count_sql(
    select_sql: str,
    *,
    cursor_column: str | None = None,
) -> str:
    """Measure one exact projected SELECT without materializing its payload."""

    cursor_projection = (
        f",\n               MAX({monolith_attr('_q')(cursor_column)})::varchar AS last_cursor"
        if cursor_column is not None
        else ""
    )
    return f"""
        WITH projected_rows AS MATERIALIZED (
            {select_sql}
        )
        SELECT COUNT(*)::bigint AS projected_rows,
               COALESCE(
                   SUM(pg_column_size(projected_rows)),
                   0
               )::bigint AS projected_logical_bytes{cursor_projection}
          FROM projected_rows;
    """


def _provider_directory_artifact_source_projection_sql(
    model: Any,
    schema: str,
) -> str:
    """Measure the same typed source-row SELECT used by materialization."""

    return monolith_override(
        "_provider_directory_artifact_projection_count_sql", _provider_directory_artifact_projection_count_sql
    )(
        monolith_override(
            "_provider_directory_artifact_source_select_sql", _provider_directory_artifact_source_select_sql
        )(model, schema)
    )


def _provider_directory_artifact_resource_select_sql(
    model: Any,
    schema: str,
    dataset: Any = None,
) -> str:
    """Select the exact typed resource rows used by the unbounded insert."""

    columns = list(model.__table__.columns)
    selected_columns = ",\n            ".join(
        monolith_override(
            "_provider_directory_artifact_payload_column_sql", _provider_directory_artifact_payload_column_sql
        )(column, monolith_override("PARSED_PAYLOAD_SQL", PARSED_PAYLOAD_SQL))
        + " AS "
        + monolith_attr("_q")(str(column.name))
        for column in columns
    )
    return f"""
        WITH selected(source_id, dataset_id, evidence_run_id) AS (
            SELECT *
              FROM unnest(
                    CAST(:source_ids AS varchar[]),
                    CAST(:dataset_ids AS varchar[]),
                    CAST(:evidence_run_ids AS varchar[])
              )
        )
        SELECT {selected_columns}
          FROM selected
          JOIN {monolith_override("_artifact_resource_header_relation", _artifact_resource_header_relation)(schema, dataset)} AS dataset
            ON dataset.dataset_id = selected.dataset_id
          JOIN {monolith_override("_artifact_resource_input_relation", _artifact_resource_input_relation)(schema, dataset)} AS resource
            ON resource.dataset_id = selected.dataset_id
           AND resource.resource_type = :resource_type
          {monolith_override("PARSED_PAYLOAD_JOIN", PARSED_PAYLOAD_JOIN)}
    """.strip()


def _provider_directory_artifact_resource_insert_sql(
    model: Any,
    schema: str,
    table_name: str,
) -> str:
    columns = list(model.__table__.columns)
    column_names = ", ".join(monolith_attr("_q")(column.name) for column in columns)
    select_sql = monolith_override(
        "_provider_directory_artifact_resource_select_sql", _provider_directory_artifact_resource_select_sql
    )(
        model,
        schema,
    )
    return f"""
        INSERT INTO {monolith_attr("_qt")(schema, table_name)} ({column_names})
        {select_sql};
    """


def _artifact_resource_input_relation(schema: str, dataset: Any) -> str:
    """Use the explicit immutable edition or the existing retained SOURCE input."""
    return monolith_override("named_source_editions", named_source_editions).artifact_resource_input_relation(
        monolith_module(), schema, dataset
    )


def _artifact_resource_header_relation(schema: str, dataset: Any) -> str:
    """Read the same explicit edition as the selected immutable resource rows."""
    return monolith_override("named_source_editions", named_source_editions).artifact_resource_header_relation(
        monolith_module(), schema, dataset
    )


def _artifact_resource_batch_select_sql(
    model: Any,
    schema: str,
    dataset: Any = None,
) -> str:
    """Select the exact typed keyset batch used by count and insert."""

    columns = list(model.__table__.columns)
    selected_columns = ",\n            ".join(
        monolith_override(
            "_provider_directory_artifact_payload_column_sql", _provider_directory_artifact_payload_column_sql
        )(column, monolith_override("PARSED_PAYLOAD_SQL", PARSED_PAYLOAD_SQL))
        for column in columns
    )
    return f"""
        WITH selected(source_id, dataset_id, evidence_run_id) AS (
            VALUES (
                CAST(:source_id AS varchar),
                CAST(:dataset_id AS varchar),
                CAST(:evidence_run_id AS varchar)
            )
        ), resource_batch AS MATERIALIZED (
            SELECT resource.*
              FROM {monolith_override("_artifact_resource_input_relation", _artifact_resource_input_relation)(schema, dataset)}
                   AS resource
             WHERE resource.dataset_id = CAST(:dataset_id AS varchar)
               AND resource.resource_type = CAST(:resource_type AS varchar)
               AND (
                    CAST(:after_resource_id AS varchar) IS NULL
                    OR resource.resource_id
                       > CAST(:after_resource_id AS varchar)
               )
             ORDER BY resource.resource_id
             LIMIT CAST(:scope_batch_size AS integer)
        )
        SELECT {selected_columns}
          FROM selected
          JOIN {monolith_override("_artifact_resource_header_relation", _artifact_resource_header_relation)(schema, dataset)}
               AS dataset
            ON dataset.dataset_id = selected.dataset_id
          JOIN resource_batch AS resource
            ON resource.dataset_id = selected.dataset_id
          {monolith_override("PARSED_PAYLOAD_JOIN", PARSED_PAYLOAD_JOIN)}
         ORDER BY resource.resource_id
    """.strip()


def _artifact_resource_batch_insert_sql(
    model: Any,
    schema: str,
    table_name: str,
    dataset: Any = None,
) -> str:
    """Build one keyset-bounded immutable dataset projection insert."""

    columns = list(model.__table__.columns)
    column_names = ", ".join(monolith_attr("_q")(column.name) for column in columns)
    select_sql = monolith_override("_artifact_resource_batch_select_sql", _artifact_resource_batch_select_sql)(
        model,
        schema,
        dataset,
    )
    return f"""
        INSERT INTO {monolith_attr("_qt")(schema, table_name)} ({column_names})
        {select_sql};
    """


def _artifact_resource_batch_projection_sql(
    model: Any,
    schema: str,
    dataset: Any = None,
) -> str:
    """Measure the same typed resource batch used by materialization."""

    return monolith_override(
        "_provider_directory_artifact_projection_count_sql", _provider_directory_artifact_projection_count_sql
    )(
        monolith_override("_artifact_resource_batch_select_sql", _artifact_resource_batch_select_sql)(
            model,
            schema,
            dataset,
        ),
        cursor_column="resource_id",
    )


def _provider_directory_artifact_projection_values(
    row: Any,
) -> tuple[int, int, str | None]:
    """Normalize one exact projection result and reject invalid counters."""

    row_map = monolith_attr("_pagination_checkpoint_row_mapping")(row)
    projected_rows = int(row_map.get("projected_rows") or 0)
    projected_logical_bytes = int(row_map.get("projected_logical_bytes") or 0)
    if projected_rows < 0 or projected_logical_bytes < 0:
        raise RuntimeError("provider_directory_artifact_scope_projection_invalid")
    return (
        projected_rows,
        projected_logical_bytes,
        monolith_attr("_clean_text")(row_map.get("last_cursor")),
    )
