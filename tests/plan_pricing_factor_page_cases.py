# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise sparse profile, provider allocation and dense page boundaries."""

from decimal import Decimal
from uuid import uuid4

import numpy as np
import pytest

from api import plan_pricing_projection_factor_storage as storage
from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable
from api.plan_pricing_projection_factor_build import BindingFactors
from api.plan_pricing_projection_factor_prices import FactorCodePrices
from api.plan_pricing_projection_legacy_factors import _singleton_vectors
from api.plan_pricing_state_scan_factors import StateScanFactorReader
from tests.plan_pricing_dense_reader_postgres_cases import _CODE, _store
from tests.plan_pricing_legacy_factors_postgres_cases import _create_target


def test_legacy_arrays_charge_all_retained_bytes():
    members = np.arange(49_152, dtype="<i8")
    offsets = np.array([0, members.size], dtype="<u8")
    with pytest.raises(ValueError, match="calibrated bound"):
        _singleton_vectors([8], offsets, members, 800_000)
    npis, provider, sets = _singleton_vectors([8], offsets, members, 2_000_000)
    graph = BindingFactors(0, provider, sets, npis, np.ones(npis.size, dtype=np.bool_))
    expected = sum(
        a.nbytes
        for a in (npis, graph.admitted, provider.offsets, provider.factors, sets.owner_keys, sets.offsets, sets.factors)
    )
    assert graph.byte_count == expected
    with pytest.raises(ValueError, match="calibrated bound"):
        _singleton_vectors([8], offsets, members, expected - 1)
    _singleton_vectors([8], offsets, members, expected)


@pytest.mark.asyncio
async def test_large_sparse_profile_round_trips(migrated_v3_database, monkeypatch):
    projection = uuid4().hex * 2
    rates = tuple((Decimal(f"1000.{index:08d}"), 1) for index in range(65_536))
    facts = FactorCodePrices(2, {7: rates, 11: ((Decimal("1.25"), 2),)}, ())
    async with migrated_v3_database.engine.connect() as conn:
        schema = await _create_target(conn, projection, monkeypatch)
        for record in storage.code_packets(0, _CODE, facts):
            assert record[6] <= storage.MAX_PACKET_BYTES
            await conn.exec_driver_sql(
                f'INSERT INTO "{schema}".plan_pricing_factor_code_pack VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)', record
            )
        actual = await storage.read_code_rates(conn, projection, _CODE, [0])
        assert actual == {0: facts.rates_by_set}
        counts = await conn.exec_driver_sql(f'''SELECT sum(record_count) FILTER (WHERE kind='profile'),
            count(*) FILTER (WHERE kind='profile_tail') FROM "{schema}".plan_pricing_factor_code_pack''')
        profiles, tails = counts.one()
        assert profiles == 2 and tails >= 1
        await conn.exec_driver_sql(
            f"""DELETE FROM "{schema}".plan_pricing_factor_code_pack WHERE kind='profile_tail'"""
        )
        with pytest.raises(PlanPricingProjectionUnavailable, match="coverage"):
            await storage.read_code_rates(conn, projection, _CODE, [0])


@pytest.mark.asyncio
async def test_dense_state_page_keeps_global_ordinals(dense_connection):
    conn, schema, projection = dense_connection
    count = 40_000
    rows = np.zeros((count, 5), dtype="<u4")
    rows[:, 0] = np.arange(count)
    rows[:, 1] = 2
    rows[:, 4] = 1
    fragment = '{"shared":"' + "x" * 8192 + '"}'
    await _store(conn, schema, 0, rows=rows, keys=range(count), variants=[(5, fragment)], count=count)
    await conn.exec_driver_sql(f'ALTER TABLE "{schema}".plan_pricing_factor_set ADD COLUMN factors integer[]')
    await conn.exec_driver_sql(
        f'CREATE TABLE "{schema}".plan_pricing_factor_provider(npi bigint,binding_ordinal int,factors integer[])'
    )
    await conn.exec_driver_sql(f'INSERT INTO "{schema}".plan_pricing_factor_provider VALUES (1000000001,0,ARRAY[8])')
    await conn.exec_driver_sql(f'''INSERT INTO "{schema}".plan_pricing_factor_set
        SELECT 0,key,md5(key::text),1,ARRAY[CASE WHEN key=39999 THEN 8 ELSE 9 END]
        FROM generate_series(0,39999) AS keys(key) WHERE key NOT IN (7,11)''')
    await conn.exec_driver_sql(f'UPDATE "{schema}".plan_pricing_factor_set SET factors=ARRAY[9] WHERE factors IS NULL')
    with pytest.raises(PlanPricingProjectionUnavailable, match="byte or rate atom bound"):
        await storage.read_code_facts(conn, projection, _CODE, [0], include_profiles=False)
    reader = StateScanFactorReader(conn, projection, [0], _CODE)
    page = await reader.read_occurrences([1000000001])
    assert [(row["occurrence_ordinal"], row["provider_set_key"], row["group_fragment"]) for row in page] == [
        (count - 1, count - 1, {"shared": "x" * 8192})
    ]
