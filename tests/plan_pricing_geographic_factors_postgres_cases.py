# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare compact membership reads to native pricing queries on the same release."""

from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api import plan_pricing_shared_providers as shared
from api import ptg2_serving as serving
from api.plan_pricing_geographic_cards import geographic_cards
from api.plan_pricing_geographic_factors import geographic_prices
from api.plan_pricing_prewarm_selection import PrewarmShape, select_shapes
from api.plan_pricing_projection_aggregate_read import _partial_aggregate_records
from api.plan_pricing_projection_factor_prices import FactorCodePrices
from api.plan_pricing_projection_factor_storage import code_packets, factor_schema
from api.plan_pricing_provider_factor_pack import pack_provider_factors
from api.provider_geo_search import ProviderGeoSearch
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


async def _install_shared_providers(connection, schema):
    """Seed live provider tables and an all-address geo search that agree with the frozen fixture cells."""
    for statement in (
        f'''CREATE TABLE "{schema}".npi (npi bigint, entity_type_code int, provider_organization_name text,
            provider_first_name text, provider_middle_name text, provider_last_name text, provider_credential_text text)''',
        f'''CREATE TABLE "{schema}".npi_taxonomy (npi bigint, healthcare_provider_taxonomy_code text,
            healthcare_provider_primary_taxonomy_switch text, checksum bigint)''',
        f'''CREATE TABLE "{schema}".nucc_taxonomy (code text, int_code int, display_name text, classification text,
            specialization text)''',
        f'''CREATE TABLE "{schema}".entity_address_unified (npi bigint, address_key uuid, location_key text, zip5 text,
            postal_code text, type text, city_name text, state_name text, state_code text, confidence_score int2, first_line text, second_line text, checksum int, assured bool DEFAULT TRUE)''',
        f'''CREATE TABLE "{schema}".provider_geo_test (npi bigint, address_key uuid, zip5 text, type text,
            address_score int2, entity_type_code int, taxonomy_array int[], location_key text,
            pricing_zip5 text GENERATED ALWAYS AS (zip5) STORED)''',
        f"""INSERT INTO "{schema}".npi VALUES (101,1,NULL,'Frozen',NULL,'provider 101','MD'),
            (102,1,NULL,'Frozen',NULL,'provider 102','MD'),(103,1,NULL,'Frozen',NULL,'provider 103','MD')""",
        f"""INSERT INTO "{schema}".npi_taxonomy VALUES (101,'207X00000X','Y',1),(102,'207X00000X','Y',1),
            (103,'208D00000X','Y',1)""",
        f"""INSERT INTO "{schema}".nucc_taxonomy VALUES ('207X00000X',1,'Orthopaedic Surgery','Orthopaedic Surgery',NULL),
            ('208D00000X',2,'General Practice','General Practice',NULL)""",
        f"""INSERT INTO "{schema}".entity_address_unified VALUES
            (101,'00000000-0000-0000-0000-000000000001','a','10001','10001','practice','Chicago','IL','IL',90),
            (101,'00000000-0000-0000-0000-000000000002','b','10002','10002','practice','Chicago','IL','IL',90),
            (102,'00000000-0000-0000-0000-000000000003','c','10001','10001','practice','Chicago','IL','IL',90),
            (103,'00000000-0000-0000-0000-000000000004','d','10001','10001','practice','Chicago','IL','IL',90)""",
        # 102's second office scores below the default floor, so it must not widen 102's cells.
        f"""INSERT INTO "{schema}".provider_geo_test VALUES
            (101,'00000000-0000-0000-0000-000000000001','10001','practice',90,1,'{{1}}'),
            (101,'00000000-0000-0000-0000-000000000002','10002','practice',90,1,'{{1}}'),
            (102,'00000000-0000-0000-0000-000000000003','10001','practice',90,1,'{{1}}'),
            (102,'00000000-0000-0000-0000-000000000005','10002','practice',20,1,'{{1}}'),
            (103,'00000000-0000-0000-0000-000000000004','10001','practice',90,1,'{{2}}')""",
    ):
        await connection.execute(text(statement))
    return ProviderGeoSearch(
        f'"{schema}".provider_geo_test', has_entity_type_code=True, has_address_score=True, has_zip_index=True
    )


@pytest.mark.asyncio
async def test_shared_provider_reads_match_the_frozen_copy(monkeypatch, migrated_v3_database):
    from tests.test_ptg2_factorized_card_postgres import _insert_factorized_card_fixture

    projection_id = uuid4().hex + uuid4().hex
    schema = migrated_v3_database.schema
    monkeypatch.setattr(contract, "SCHEMA", schema)
    identity = ("CPT", "27447")
    cells = ["10002", "10001"]
    selection = SimpleNamespace(pricing_projection_id=projection_id)
    async with migrated_v3_database.engine.connect() as conn:
        await _insert_factorized_card_fixture(conn, schema, projection_id)
        await _install_factors(conn, schema, projection_id)
        search = await _install_shared_providers(conn, schema)
        monkeypatch.setattr(
            serving, "_ptg2_geo_evidence_level_sql", lambda alias: f"CASE WHEN {alias}.assured THEN 1 END"
        )
        # A ZIP-only office with a postal fallback and a state code. No coordinates are needed for cost cards.
        await conn.exec_driver_sql(f"""UPDATE "{schema}".entity_address_unified
            SET zip5 = NULL, postal_code = '10001-1234', state_name = NULL WHERE location_key = 'c'""")
        await conn.exec_driver_sql(f"""INSERT INTO "{schema}".entity_address_unified
            (npi, address_key, location_key, zip5, type, city_name, state_code, confidence_score, assured) VALUES
            (102, '00000000-0000-0000-0000-000000000005','e','10002','practice','Chicago','IL',20,true),
            (102, '00000000-0000-0000-0000-000000000006','0','10001','practice','Wrong city','IL',95,false)""")
        # Provider taxonomy remains authoritative when an office has unknown or stale taxonomy.
        await conn.exec_driver_sql(f"""UPDATE {search.table_sql}
            SET taxonomy_array = CASE WHEN npi = 103 THEN ARRAY[1] ELSE ARRAY[0] END""")
        for args in ({"code_system": "CPT", "code": "27447"}, {}):
            for ordinals in ((0, 1, 2), (0,), (2,), ()):
                monkeypatch.setattr(shared, "shared_geo_search", _answer(None))
                copy_prices = await geographic_prices(conn, projection_id, identity, cells, ordinals, args)
                # The frozen fixture stores 103 under a foreign taxonomy, so only code requests complete its cards.
                copy_cards = (
                    await geographic_cards(conn, selection, identity, cells, ordinals, args, 4) if args else None
                )
                monkeypatch.setattr(shared, "shared_geo_search", _answer(search))
                shared_prices = await geographic_prices(conn, projection_id, identity, cells, ordinals, args)
                assert shared_prices.shared is bool(ordinals)
                assert shared_prices.minimum_by_npi == copy_prices.minimum_by_npi
                assert sorted(shared_prices.aggregates(), key=_zip5) == sorted(copy_prices.aggregates(), key=_zip5)
                if args:
                    assert await geographic_cards(conn, selection, identity, cells, ordinals, args, 4) == copy_cards
        # A client floor of 0 brings back 102's low-score office in 10002 (bit 0); the default floor keeps it out.
        for floor, cell_mask in (("0", 0b11), ("", 0b10)):
            prices = await geographic_prices(
                conn, projection_id, identity, cells, (0,), {"code_system": "CPT", "min_address_score": floor}
            )
            assert prices.cells_by_npi[102] == cell_mask
        await conn.exec_driver_sql(f"""UPDATE "{schema}".entity_address_unified SET assured = false WHERE npi = 102""")
        prices = await geographic_prices(conn, projection_id, identity, cells, (0,), {})
        assert set(prices.minimum_by_npi) == {101}


@pytest.mark.asyncio
async def test_frozen_fallback_requires_the_same_office_to_pass_both_floors(monkeypatch, migrated_v3_database):
    from api import pricing_address_source_filter as office_filters
    from tests.test_ptg2_factorized_card_postgres import _insert_factorized_card_fixture

    projection_id = uuid4().hex + uuid4().hex
    schema = migrated_v3_database.schema
    monkeypatch.setattr(contract, "SCHEMA", schema)
    monkeypatch.setattr(office_filters, "SCHEMA", schema)
    monkeypatch.setattr(serving, "_ptg2_geo_evidence_level_sql", lambda alias: f"CASE WHEN {alias}.assured THEN 1 END")
    monkeypatch.setattr(shared, "shared_geo_search", _answer(None))
    filters_by_name = {"min_address_score": "85", "min_address_sources": "3"}
    async with migrated_v3_database.engine.connect() as conn:
        await _insert_factorized_card_fixture(conn, schema, projection_id)
        await _install_factors(conn, schema, projection_id)
        await _install_shared_providers(conn, schema)
        await conn.exec_driver_sql(
            f'ALTER TABLE "{schema}".entity_address_unified ADD COLUMN source_count int DEFAULT 1'
        )
        await conn.exec_driver_sql(f"""UPDATE "{schema}".entity_address_unified SET source_count=3 WHERE npi = 101""")
        await conn.exec_driver_sql(f"""INSERT INTO "{schema}".entity_address_unified
            (npi, location_key, zip5, type, city_name, state_code, confidence_score, source_count)
            VALUES (102, 'distant', '10001','practice','Wrong city','IL',40,3)""")
        selection = SimpleNamespace(pricing_projection_id=projection_id)
        candidates, cards = await geographic_cards(
            conn, selection, ("CPT", "27447"), ["10001"], (0,), filters_by_name, 4
        )
        assert [card["npi"] for card in cards] == [101]
        assert candidates.total_lower_bound == 1
        filters_by_name.pop("min_address_sources")
        prices = await geographic_prices(conn, projection_id, ("CPT", "27447"), ["10001"], (0,), filters_by_name)
        assert set(prices.minimum_by_npi) == {101, 102}


def _zip5(aggregate_record):
    return aggregate_record.zip5


def _answer(value):
    async def answer(_session):
        return value

    return answer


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
