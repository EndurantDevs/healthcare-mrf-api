# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native dictionary, packet and authorization checks for dense pricing reads."""

from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import numpy as np
import pytest

from api import plan_pricing_projection_factor_storage as storage
from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable
from api.plan_pricing_projection_dense import dense_packets

_CODE = ("HCPCS", "A0428")
_ROWS = [(7, 2, 11, 0, 2), (11, 2, 11, 0, 1), (7, 2, 11, 1, 1)]


@pytest.fixture
async def dense_connection(migrated_v3_database):
    projection = uuid4().hex + uuid4().hex
    schema = storage.factor_schema(projection)
    async with migrated_v3_database.engine.connect() as conn:
        await conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
        for table_name, columns in (
            (
                "plan_pricing_factor_code_pack",
                "code_system text,code text,binding_ordinal int,kind text,pack_ordinal int,"
                "record_count int,raw_byte_count int,payload_digest bytea,payload bytea",
            ),
            (
                "plan_pricing_factor_set",
                "binding_ordinal int,provider_set_key int,provider_set_ref text,membership_count int",
            ),
            (
                "plan_pricing_factor_price",
                "binding_ordinal int,price_key int,price_set_ref text,negotiated_rates numeric[] STORAGE EXTERNAL,"
                "rate_multiplicities bigint[] STORAGE EXTERNAL",
            ),
        ):
            await conn.exec_driver_sql(f'CREATE TABLE "{schema}".{table_name} ({columns})')
        await conn.exec_driver_sql(
            f'INSERT INTO "{schema}".plan_pricing_factor_set '
            "SELECT b,k,md5(k::text),20 FROM generate_series(0,1) b CROSS JOIN (VALUES(7),(11)) s(k)"
        )
        await conn.exec_driver_sql(
            f'INSERT INTO "{schema}".plan_pricing_factor_price '
            "SELECT b,2,md5('price'),ARRAY[1.25,2.50],ARRAY[3,1] FROM generate_series(0,1) b"
        )
        yield conn, schema, projection


async def _store(conn, schema, binding, *, rows=_ROWS, keys=(7, 11), variants=None, count=4):
    code = SimpleNamespace(
        source_count=count, variants=[(5, '{"name":"z"}'), (5, '{"name":"a"}')] if variants is None else variants
    )
    array = np.asarray(rows, dtype="<u4").reshape(-1, 5)
    for record in dense_packets(binding, _CODE, code, array, np.asarray(keys, dtype="<u4")):
        await conn.exec_driver_sql(
            f'INSERT INTO "{schema}".plan_pricing_factor_code_pack VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)', record
        )


@pytest.mark.asyncio
async def test_selected_dense_rates_and_source_occurrences(dense_connection):
    conn, schema, projection = dense_connection
    await _store(conn, schema, 0)
    await _store(conn, schema, 1, rows=((7, 2, 11, 0, 0),))
    selected = (await storage.read_code_facts(conn, projection, _CODE, [0]))[0]
    assert selected.source_occurrences == 4
    assert selected.rates_by_set == {
        7: ((Decimal("1.25"), 9), (Decimal("2.50"), 3)),
        11: ((Decimal("1.25"), 3), (Decimal("2.50"), 1)),
    }
    assert [
        (
            occurrence["occurrence_ordinal"],
            occurrence["provider_set_key"],
            occurrence["group_fragment"]["name"],
            occurrence["occurrence_multiplicity"],
        )
        for occurrence in selected.occurrences
    ] == [(0, 7, "a", 1), (1, 7, "z", 2), (2, 11, "z", 1)]
    with pytest.raises(PlanPricingProjectionUnavailable):
        await storage.read_code_facts(conn, projection, _CODE, [0, 1])
    # Lineage requires price identity only. Native PostgreSQL refuses the array read.
    await conn.exec_driver_sql(f'ALTER TABLE "{schema}".plan_pricing_factor_price DROP COLUMN negotiated_rates')
    lineage = await storage.read_code_facts(conn, projection, _CODE, [0], include_profiles=False)
    assert lineage[0].rates_by_set == {} and lineage[0].occurrences == selected.occurrences


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        {"keys": (7, 7)},
        {"rows": [_ROWS[0], _ROWS[0]], "keys": (7,)},
        {"rows": [(7, 2, 0, 0, 0)], "keys": (7,)},
        {"rows": [(7, 2, 0, 8, 1)], "keys": (7,)},
        {"variants": [(5, "null")]},
        {"variants": [(5, "{")]},
        {"count": 1},
    ],
)
async def test_invalid_dense_packets_fail_closed(dense_connection, damage):
    conn, schema, projection = dense_connection
    await _store(conn, schema, 0, **damage)
    with pytest.raises(PlanPricingProjectionUnavailable):
        await storage.read_code_facts(conn, projection, _CODE, [0])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "SET negotiated_rates=ARRAY[2,1]",
        "SET negotiated_rates=ARRAY['NaN', '1']::numeric[]",
        "SET rate_multiplicities=ARRAY[1,0]",
        "SET rate_multiplicities=ARRAY[9223372036854775806,1]::bigint[]",
        "SET price_set_ref=repeat('x',32)",
        "SET price_key=8",
    ],
)
async def test_invalid_dense_price_dictionaries_fail_closed(dense_connection, change):
    conn, schema, projection = dense_connection
    await _store(conn, schema, 0)
    await conn.exec_driver_sql(f'UPDATE "{schema}".plan_pricing_factor_price {change} WHERE binding_ordinal=0')
    with pytest.raises(PlanPricingProjectionUnavailable):
        await storage.read_code_rates(conn, projection, _CODE, [0])


@pytest.mark.asyncio
async def test_dense_request_shares_expansion_budget_across_bindings(dense_connection, monkeypatch):
    conn, schema, projection = dense_connection
    await _store(conn, schema, 0)
    await _store(conn, schema, 1)
    original_consume = storage.FactorReadBudget.consume
    charges = []

    def record(budget, size, atoms=0):
        charges.append(size)
        original_consume(budget, size, atoms)

    monkeypatch.setattr(storage.FactorReadBudget, "consume", record)
    await storage.read_code_facts(conn, projection, _CODE, [0])
    monkeypatch.setattr(storage, "MAX_READ_BYTES", sum(charges))
    await storage.read_code_facts(conn, projection, _CODE, [1])
    with pytest.raises(PlanPricingProjectionUnavailable, match="bound"):
        await storage.read_code_facts(conn, projection, _CODE, [0, 1])


@pytest.mark.asyncio
async def test_unpriced_source_code_preserves_source_count(dense_connection):
    conn, schema, projection = dense_connection
    await _store(conn, schema, 0, rows=(), keys=(), count=8)
    facts = await storage.read_code_facts(conn, projection, _CODE, [0])
    assert facts[0].source_occurrences == 8 and facts[0].rates_by_set == {} and facts[0].occurrences == ()
