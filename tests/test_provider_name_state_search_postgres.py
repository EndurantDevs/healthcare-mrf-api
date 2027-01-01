# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and Index-Only Scan verification for name+state provider search."""

from __future__ import annotations

import importlib
import json
import os
from uuid import uuid4

import asyncpg
import pytest

from api.provider_search_sql import name_driven_npi_page_sql

pytestmark = pytest.mark.asyncio

_SCORE_CLAUSE = "(c.confidence_score IS NULL OR c.confidence_score >= 45)"
_TYPE_CLAUSE = "c.type IN ('primary', 'secondary', 'practice', 'site')"


async def _create_search_tables(connection: asyncpg.Connection, schema_name: str) -> None:
    """Create isolated synthetic npi and entity_address_unified tables with the model index."""
    address_module = importlib.import_module("process.entity_address_unified")
    quoted_schema = f'"{schema_name}"'
    await connection.execute(f"CREATE SCHEMA {quoted_schema}")
    await connection.execute(
        f"""
        CREATE TABLE {quoted_schema}.npi (
            npi BIGINT PRIMARY KEY,
            provider_first_name VARCHAR,
            provider_last_name VARCHAR,
            provider_organization_name VARCHAR,
            provider_other_organization_name VARCHAR,
            do_business_as_text VARCHAR
        )
        """
    )
    await connection.execute(
        f"""
        CREATE TABLE {quoted_schema}.entity_address_unified (
            location_key VARCHAR(64) PRIMARY KEY,
            entity_type VARCHAR(64) NOT NULL,
            npi BIGINT,
            inferred_npi BIGINT,
            type VARCHAR(32) NOT NULL,
            confidence_score SMALLINT,
            state_name VARCHAR,
            city_name VARCHAR,
            first_line VARCHAR,
            address_key UUID
        )
        """
    )
    indexes = address_module.EntityAddressUnified.__my_additional_indexes__
    staged_by_name = dict(
        address_module._stage_index_statements(
            address_module.EntityAddressUnified,
            schema_name,
            indexes,
            {"complete_stage_indexes": True},
        )
    )
    scored_ddl = staged_by_name["service_scored_npi"].replace(
        f"ON {schema_name}.entity_address_unified",
        f"ON {quoted_schema}.entity_address_unified",
    )
    await connection.execute(scored_ddl)


def _make_location_record(
    location_index: int,
    npi_value: int | None,
    inferred_npi_value: int | None,
    location_type: str,
    confidence_score: int | None,
    state_code: str,
    city_label: str,
) -> tuple:
    """Build one synthetic entity_address_unified tuple for fixture seeding."""
    return (
        f"loc-{location_index:06d}",
        "npi",
        npi_value,
        inferred_npi_value,
        location_type,
        confidence_score,
        state_code,
        city_label,
        f"{location_index} Main St",
        uuid4(),
    )


def _build_synthetic_rows() -> tuple[list[tuple], list[tuple], list[int]]:
    """Build synthetic NPI and address rows covering multi-state, inferred_npi, and excluded offices."""
    npi_records: list[tuple] = []
    address_records: list[tuple] = []
    expected_ny_npis: list[int] = []

    def _add_office(*fields) -> None:
        address_records.append(_make_location_record(len(address_records) + 1, *fields))

    for offset in range(1, 201):
        provider_npi = 1_000_000_000 + offset
        is_smith = offset % 3 == 0
        npi_records.append((provider_npi, f"Alex{offset}", "Smith" if is_smith else "Jones", "", "", ""))
        if offset % 12 == 0:
            _add_office(provider_npi, None, "primary", 80, "NY", "NEW YORK")
            _add_office(provider_npi, None, "practice", 75, "NY", "BUFFALO")
            _add_office(provider_npi, None, "practice", 90, "OK", "TULSA")
            if is_smith:
                expected_ny_npis.append(provider_npi)
        elif offset % 15 == 0:
            _add_office(None, provider_npi, "site", None, "NY", "ALBANY")
            if is_smith:
                expected_ny_npis.append(provider_npi)
        elif offset % 9 == 0:
            _add_office(provider_npi, None, "primary", 30, "NY", "NEW YORK")
            _add_office(provider_npi, None, "mailing", 95, "NY", "NEW YORK")
            _add_office(provider_npi, None, "primary", 85, "CA", "LOS ANGELES")
        else:
            _add_office(provider_npi, None, "primary", 85, "OK", "OKLAHOMA CITY")
    return npi_records, address_records, sorted(expected_ny_npis)


async def _seed_synthetic_providers(connection: asyncpg.Connection, schema_name: str) -> list[int]:
    """Insert synthetic provider and address fixtures and refresh visibility maps."""
    quoted_schema = f'"{schema_name}"'
    npi_records, address_records, expected_ny_npis = _build_synthetic_rows()
    await connection.executemany(
        f"""
        INSERT INTO {quoted_schema}.npi
            (npi, provider_first_name, provider_last_name,
             provider_organization_name, provider_other_organization_name, do_business_as_text)
        VALUES ($1, $2, $3, $4, $5, $6)
        """,
        npi_records,
    )
    await connection.executemany(
        f"""
        INSERT INTO {quoted_schema}.entity_address_unified
            (location_key, entity_type, npi, inferred_npi, type,
             confidence_score, state_name, city_name, first_line, address_key)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        address_records,
    )
    await connection.execute(f"VACUUM ANALYZE {quoted_schema}.npi")
    await connection.execute(f"VACUUM ANALYZE {quoted_schema}.entity_address_unified")
    return expected_ny_npis


def _build_full_page_sql(schema_name: str) -> str:
    """Build the end-to-end CTE, sorted EXISTS page, and direct lateral hydration SQL."""
    quoted_schema = f'"{schema_name}"'
    address_table = f"{quoted_schema}.entity_address_unified"
    address_clauses = (_TYPE_CLAUSE, _SCORE_CLAUSE, "c.state_name = $2")
    eligible_sql = name_driven_npi_page_sql(
        "filtered_npi",
        address_table,
        "COALESCE(c.npi, c.inferred_npi)",
        address_clauses,
    )
    return f"""
    WITH filtered_npi AS MATERIALIZED (
        SELECT b.npi
          FROM {quoted_schema}.npi AS b
         WHERE LOWER(COALESCE(b.provider_last_name, '')) LIKE $1
    ),
    page_npis AS (
        {eligible_sql}
        ORDER BY fn.npi ASC
        LIMIT $3 OFFSET $4
    ),
    sub_s AS (
        SELECT pn.npi AS npi_code,
               g.location_key,
               g.state_name,
               g.provider_address_total
          FROM page_npis AS pn
          JOIN LATERAL (
              SELECT c.location_key,
                     c.state_name,
                     COUNT(*) OVER () AS provider_address_total
                FROM {address_table} AS c
               WHERE {" AND ".join(address_clauses)}
                 AND COALESCE(c.npi, c.inferred_npi) = pn.npi
               ORDER BY c.location_key ASC
          ) AS g ON TRUE
    )
    SELECT sub_s.* FROM sub_s ORDER BY sub_s.npi_code ASC, sub_s.location_key ASC
    """


def _collect_plan_nodes(plan_node: dict) -> list[dict]:
    """Flatten a PostgreSQL JSON EXPLAIN plan tree into a list of plan nodes."""
    plan_nodes = [plan_node]
    for child in plan_node.get("Plans", ()):
        plan_nodes.extend(_collect_plan_nodes(child))
    return plan_nodes


@pytest.fixture
async def provider_name_state_db():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    schema_name = f"name_state_perf_{uuid4().hex}"
    try:
        await _create_search_tables(connection, schema_name)
        expected_ny_npis = await _seed_synthetic_providers(connection, schema_name)
        yield connection, schema_name, expected_ny_npis
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


async def test_name_driven_state_page_parity_and_covering_index_only_scan(provider_name_state_db):
    """Verify exact pagination parity, direct lateral hydration, and zero-heap Index-Only Scan."""
    connection, schema_name, expected_ny_npis = provider_name_state_db
    full_page_sql = _build_full_page_sql(schema_name)

    assert len(expected_ny_npis) >= 12
    page_one = await connection.fetch(full_page_sql, "%smith%", "NY", 5, 0)
    page_two = await connection.fetch(full_page_sql, "%smith%", "NY", 5, 5)

    page_one_npis = list(dict.fromkeys(record["npi_code"] for record in page_one))
    page_two_npis = list(dict.fromkeys(record["npi_code"] for record in page_two))
    assert page_one_npis == expected_ny_npis[:5]
    assert page_two_npis == expected_ny_npis[5:10]
    assert all(record["state_name"] == "NY" for record in (*page_one, *page_two))
    for record in page_one:
        expected_locations = 2 if (record["npi_code"] - 1_000_000_000) % 12 == 0 else 1
        assert record["provider_address_total"] == expected_locations

    async with connection.transaction():
        await connection.execute("SET LOCAL enable_seqscan = off")
        explain_raw = await connection.fetchval(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {full_page_sql}",
            "%smith%",
            "NY",
            5,
            0,
        )
    plan_nodes = _collect_plan_nodes(json.loads(explain_raw)[0]["Plan"])
    exists_index_nodes = [
        node
        for node in plan_nodes
        if node.get("Node Type") == "Index Only Scan" and "service_scored_npi" in (node.get("Index Name") or "")
    ]
    assert exists_index_nodes, f"Expected Index Only Scan on service_scored_npi, got: {plan_nodes}"
    assert any(node.get("Heap Fetches", -1) == 0 for node in exists_index_nodes)
    assert len([node for node in plan_nodes if node.get("CTE Name") == "filtered_npi"]) == 1
