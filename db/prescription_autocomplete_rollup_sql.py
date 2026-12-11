# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL for prepared prescription tables and their autocomplete rollups."""

from __future__ import annotations

_ROLLUP_INSERT_SQL = """
    WITH variants AS (
        SELECT
            year,
            rx_code_system,
            rx_code,
            rx_name,
            generic_name,
            brand_name,
            SUM(total_claims) AS total_claims,
            SUM(total_drug_cost) AS total_drug_cost,
            SUM(total_benes) AS total_benes
        FROM {source_relation}
        GROUP BY
            year,
            rx_code_system,
            rx_code,
            rx_name,
            generic_name,
            brand_name
    ),
    ranked AS (
        SELECT
            variants.*,
            ROW_NUMBER() OVER (
                PARTITION BY year, rx_code_system, rx_code
                ORDER BY
                    rx_name ASC NULLS FIRST,
                    generic_name ASC NULLS FIRST,
                    brand_name ASC NULLS FIRST
            )::bigint AS variant_id
        FROM variants
    )
    {insert_clause}
    SELECT
        year,
        rx_code_system,
        rx_code,
        variant_id,
        rx_name,
        generic_name,
        brand_name,
        total_claims,
        total_drug_cost,
        total_benes,
        {fingerprint}
    FROM ranked
"""


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _table(schema: str, name: str) -> str:
    return f"{_quote(schema)}.{_quote(name)}"


def prescription_autocomplete_source_fingerprint_sql(
    *,
    schema: str,
    provider_table: str,
) -> str:
    """Identify the provider relation summarized by one rollup generation."""

    relation = f"{schema}.{provider_table}".replace("'", "''")
    return f"'{relation}'"


def prescription_autocomplete_rollup_insert_sql(
    *,
    schema: str,
    rollup_table: str,
    provider_table: str,
    select_only: bool = False,
) -> str:
    """Aggregate exact provider name variants into the autocomplete rollup."""

    source_relation = _table(schema, provider_table)
    target_relation = _table(schema, rollup_table)
    fingerprint = prescription_autocomplete_source_fingerprint_sql(
        schema=schema,
        provider_table=provider_table,
    )
    return _ROLLUP_INSERT_SQL.format(
        source_relation=source_relation,
        insert_clause=""
        if select_only
        else (
            f"INSERT INTO {target_relation} (year,rx_code_system,rx_code,variant_id,"
            "rx_name,generic_name,brand_name,total_claims,total_drug_cost,total_benes,source_relation_fingerprint)"
        ),
        fingerprint=fingerprint,
    )


async def order_staged_provider_prescriptions(database, schema, stage) -> None:
    """Order a completed input without changing the indexes an earlier writer prepared."""
    table = stage.__tablename__
    prefix = "pricing_provider_prescription_"
    if stage.__main_table__ != "pricing_provider_prescription" or not table.startswith(prefix) or table == prefix:
        raise ValueError("provider prescription ordering requires a private stage")
    index = "rx_order_" + table.removeprefix(prefix)
    async with database.transaction():
        indexscan = await database.scalar("SHOW enable_indexscan")
        for statement in provider_prescription_order_sql(schema, table, index, indexscan):
            await database.status(statement)
        await database.status(f"ANALYZE {_table(schema, table)}")


def provider_prescription_order_sql(schema: str, table: str, index: str, indexscan: str) -> tuple[str, ...]:
    """Order a private heap in one transaction, leaving its declared indexes intact."""
    if indexscan not in ("on", "off"):
        raise ValueError("unexpected PostgreSQL enable_indexscan setting")
    return (
        f"CREATE INDEX {_quote(index)} ON {_table(schema, table)} (year, rx_code_system, rx_code)",
        # A cold index walk can reread the entire heap many times. Sort it sequentially.
        "SET LOCAL enable_indexscan = off",
        f"CLUSTER {_table(schema, table)} USING {_quote(index)}",
        f"SET LOCAL enable_indexscan = {indexscan}",
        f"DROP INDEX {_table(schema, index)}",
    )
