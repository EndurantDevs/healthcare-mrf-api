# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare compact membership reads to native pricing queries on the same release."""

from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api import ptg2_serving as serving
from api.plan_pricing_geographic_cards import geographic_cards
from api.plan_pricing_geographic_factors import geographic_prices
from api.plan_pricing_prewarm_selection import PrewarmShape, select_shapes
from api.plan_pricing_projection_aggregate_read import _partial_aggregate_records
from api.plan_pricing_projection_factor_prices import FactorCodePrices
from api.plan_pricing_projection_factor_storage import code_packets, factor_schema
from api.plan_pricing_provider_factor_pack import pack_provider_factors
from tests.ptg2_factorized_card_support import card_pagination, factorized_selection


async def _install_factors(connection, original, projection_id):
    schema = factor_schema(projection_id)
    await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    await connection.execute(
        text(f'CREATE TABLE "{schema}".plan_pricing_provider_cell AS TABLE "{original}".plan_pricing_provider_cell')
    )
    await connection.execute(
        text(f'CREATE TABLE "{schema}".plan_pricing_factor_provider(binding_ordinal int, npi bigint, factors bigint[])')
    )
    await connection.execute(
        text(
            f'CREATE TABLE "{schema}".plan_pricing_factor_set(binding_ordinal int, provider_set_key bigint, factors bigint[])'
        )
    )
    await connection.execute(
        text(f"""INSERT INTO "{schema}".plan_pricing_factor_provider VALUES
        (0,101,'{{1,2}}'),(0,102,'{{1}}'),(1,101,'{{1}}'),(2,103,'{{1}}')""")
    )
    await connection.execute(
        text(f"""INSERT INTO "{schema}".plan_pricing_factor_set VALUES
        (0,10,'{{1,2}}'),(1,20,'{{1}}'),(2,30,'{{1}}')""")
    )
    await connection.execute(
        text(f"""CREATE TABLE "{schema}".plan_pricing_factor_code_pack
        (code_system text, code text, binding_ordinal int, kind text, pack_ordinal int, record_count int,
         raw_byte_count int, payload_digest bytea, payload bytea)""")
    )
    for ordinal, rates in enumerate(
        ({10: ((Decimal(10), 2), (Decimal(20), 1))}, {20: ((Decimal(100), 3),)}, {30: ((Decimal(5), 1),)})
    ):
        for packet in code_packets(ordinal, ("CPT", "27447"), FactorCodePrices(3, rates, ())):
            await connection.exec_driver_sql(
                f'INSERT INTO "{schema}".plan_pricing_factor_code_pack VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)', packet
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("packed", [False, True])
async def test_factor_geography_matches_cards_and_attributed_aggregates(monkeypatch, migrated_v3_database, packed):
    from tests.test_ptg2_factorized_card_postgres import _insert_factorized_card_fixture

    projection_id = uuid4().hex + uuid4().hex
    schema = migrated_v3_database.schema
    monkeypatch.setattr(contract, "SCHEMA", schema)
    identity = ("CPT", "27447")
    cells = ["10002", "10001"]
    request_by_field = {"code_system": "CPT", "code": "27447"}
    selection = SimpleNamespace(pricing_projection_id=projection_id)
    request = SimpleNamespace(projection_id=projection_id, code_system=identity[0], code=identity[1])
    async with migrated_v3_database.engine.connect() as conn:
        # Everything, including the named snapshot, rolls back with this connection.
        await _insert_factorized_card_fixture(conn, schema, projection_id)
        await _install_factors(conn, schema, projection_id)
        if packed:
            provider = f'"{factor_schema(projection_id)}".plan_pricing_factor_provider'
            await conn.exec_driver_sql(f"ALTER TABLE {provider} ADD COLUMN packed_factors bytea")
            provider_vectors = await conn.exec_driver_sql(f"SELECT binding_ordinal,npi,factors FROM {provider}")
            for ordinal, npi, factors in provider_vectors:
                await conn.exec_driver_sql(
                    f"UPDATE {provider} SET packed_factors=$1 WHERE binding_ordinal=$2 AND npi=$3",
                    (pack_provider_factors(factors), ordinal, npi),
                )
        for ordinals in ((0, 1, 2), (0,), (1,), (2,), ()):
            expected = await serving._factorized_card_candidates(
                conn, projection_id, identity, cells, request_by_field, 4, binding_ordinals=ordinals
            )
            expected_cards = await serving._factorized_card_complete_selected_npis(
                conn,
                projection_id,
                identity,
                cells,
                request_by_field,
                tuple(sorted(expected.minimum_rate_by_npi)),
                expected.minimum_rate_by_npi,
                binding_ordinals=ordinals,
            )
            candidates, cards = await geographic_cards(conn, selection, identity, cells, ordinals, request_by_field, 4)
            assert candidates == expected
            assert cards == expected_cards
            expected_records = await _partial_aggregate_records(conn, request, cells, ordinals)
            factors = await geographic_prices(conn, projection_id, identity, cells, ordinals, {})
            assert sorted(factors.aggregates(), key=lambda aggregate_record: aggregate_record.zip5) == expected_records
        factors = await geographic_prices(conn, projection_id, identity, cells, (0, 1, 2), request_by_field)
        aggregates_by_zip = {aggregate_record.zip5: aggregate_record for aggregate_record in factors.aggregates()}
        assert (
            aggregates_by_zip["10001"].provider_count,
            aggregates_by_zip["10001"].rate_count,
            aggregates_by_zip["10001"].median_negotiated_rate,
        ) == (
            2,
            6,
            Decimal(60),
        )
        assert aggregates_by_zip["10002"].provider_count == 1

        await _check_card_responses(conn, projection_id, request_by_field)


async def _check_card_responses(conn, projection_id, request_by_field):
    original = replace(factorized_selection(binding_count=3), pricing_projection_id=projection_id)
    current = replace(original, pricing_projection_contract=contract.FACTOR_CONTRACT)
    for zip5 in ("10001", "10002", "00000"):
        card_query_by_field = {**request_by_field, "zip5": zip5, "view": "card", "include_providers": True}
        for offset in (0, 1, 3):
            page = card_pagination(limit=1, offset=offset)
            expected_response = await serving._search_plan_release_index(conn, card_query_by_field, page, original)
            actual_response = await serving._search_plan_release_index(conn, card_query_by_field, page, current)
            assert actual_response == expected_response
            assert actual_response["query"]["projection_contract"] == contract.PROJECTION_CONTRACT


@pytest.mark.asyncio
async def test_named_prewarm_shapes_keep_rank(migrated_v3_database):
    projection_id = uuid4().hex + uuid4().hex
    schema = factor_schema(projection_id)
    async with migrated_v3_database.engine.connect() as conn:
        await conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
        await conn.exec_driver_sql(
            f'CREATE TABLE "{schema}".plan_pricing_prewarm_shape '
            f'(LIKE "{migrated_v3_database.schema}".plan_pricing_prewarm_shape INCLUDING CONSTRAINTS)'
        )
        await conn.exec_driver_sql(
            f'INSERT INTO "{schema}".plan_pricing_prewarm_shape '
            "(projection_id, shape_rank, code_system, code, geo_cell, provider_count) "
            "VALUES ($1,2,'CPT','27447','10002',2),($1,1,'CPT','27447','10001',10),($1,3,'HCPCS','A0428','10001',1)",
            (projection_id,),
        )
        assert await select_shapes(conn, projection_id, contract.FACTOR_CONTRACT) == (
            PrewarmShape("CPT", "27447", "10001", 10),
            PrewarmShape("CPT", "27447", "10002", 2),
            PrewarmShape("HCPCS", "A0428", "10001", 1),
        )
