# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Distance-ordered price pages must use office coordinates across scan boundaries."""

from dataclasses import replace
from uuid import uuid4

import pytest

from api import plan_pricing_projection_contract as contract
from api import plan_pricing_shared_providers as shared
from api import ptg2_serving as serving
from api.plan_pricing_projection_factor_storage import factor_schema
from tests.plan_pricing_geographic_factors_postgres_cases import (
    _answer,
    _install_factors,
    _install_shared_providers,
)
from tests.ptg2_factorized_card_support import card_pagination, factorized_selection


async def _place_offices(connection, schema, projection_id, search, unpriced_latitude):
    providers = f'"{factor_schema(projection_id)}".plan_pricing_factor_provider'
    geo = search.table_sql
    # Only the centroid of 10001 is in range. The nearest eligible office belongs to 10002.
    await connection.exec_driver_sql("CREATE EXTENSION IF NOT EXISTS postgis")
    await connection.exec_driver_sql(
        f'CREATE TABLE "{schema}".geo_zip_lookup (zip_code text, latitude float8, longitude float8)'
    )
    await connection.exec_driver_sql(
        f"""INSERT INTO "{schema}".geo_zip_lookup VALUES ('10001', 40, -74), ('10002', 40.05, -74)"""
    )
    await connection.exec_driver_sql(f"ALTER TABLE {geo} ADD COLUMN geo geography(Point,4326)")
    await connection.exec_driver_sql(
        f"""UPDATE "{schema}".entity_address_unified SET confidence_score = 44 WHERE npi = 101 AND zip5 = '10001'"""
    )
    await connection.exec_driver_sql(f"""
        UPDATE {geo} AS office
           SET geo = geography(ST_MakePoint(-74, CASE
                   WHEN npi = 101 AND zip5 = '10002' THEN 40.001
                   WHEN npi = 102 AND zip5 = '10001' THEN 40.004
                   ELSE 40.0001 END))
    """)
    await _add_unassured_office(connection, schema, geo)
    await _add_distant_members(connection, schema, providers, geo, unpriced_latitude)


async def _add_unassured_office(connection, schema, geo):
    # A closer row for 101 lacks evidence. It must not hide that provider's farther eligible office.
    await connection.exec_driver_sql(f"""
        INSERT INTO "{schema}".entity_address_unified
            (npi, address_key, location_key, zip5, type, confidence_score, assured)
        VALUES (101, md5('near')::uuid, 'near', '10001', 'practice', 99, false)
    """)
    await connection.exec_driver_sql(f"""
        INSERT INTO {geo}
            (npi, address_key, zip5, type, address_score, entity_type_code, taxonomy_array, location_key, geo)
        VALUES (101, md5('near')::uuid, '10001', 'practice', 99, 1, ARRAY[1], 'near',
                geography(ST_MakePoint(-74, 40.00001)))
    """)
    await connection.exec_driver_sql(f"""
        UPDATE {geo} AS office SET address_score = addr.confidence_score, location_key = addr.location_key
          FROM "{schema}".entity_address_unified AS addr
         WHERE office.npi = addr.npi AND office.address_key = addr.address_key
    """)


async def _add_distant_members(connection, schema, providers, geo, unpriced_latitude):
    await connection.exec_driver_sql(f"""
        INSERT INTO "{schema}".entity_address_unified (npi, address_key, location_key, zip5, type, confidence_score)
        SELECT i, md5(i::text)::uuid, i::text, '10001', 'practice', 45 FROM generate_series(104, 360) AS i
    """)
    await connection.exec_driver_sql(f"""
        INSERT INTO "{schema}".npi_taxonomy
        SELECT i, '207X00000X', 'Y', 1 FROM generate_series(104, 360) AS i
    """)
    # An out-of-radius priced member and a full batch of unpriced members with tied distances.
    await connection.exec_driver_sql(f"""
        INSERT INTO {providers} SELECT 0, i, ARRAY[CASE WHEN i = 104 THEN 1 ELSE 9 END]
          FROM generate_series(104, 360) AS i
    """)
    await connection.exec_driver_sql(
        f"""
        INSERT INTO {geo}
            (npi, address_key, zip5, type, address_score, entity_type_code, taxonomy_array, location_key, geo)
        SELECT npi, md5(npi::text)::uuid, '10001', 'practice', 45, 1, ARRAY[1], npi::text,
               geography(ST_MakePoint(-74, CASE WHEN npi = 104 THEN 40.08 ELSE $1::float8 END))
          FROM {providers} WHERE npi >= 104
        """,
        (unpriced_latitude,),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("unpriced_latitude", [40.007, 40.002], ids=["both-before-limit", "second-after-limit"])
async def test_nearest_pages_preserve_radius_across_scan_limit(monkeypatch, migrated_v3_database, unpriced_latitude):
    """The lookahead and the returned prefix must agree even when they require different scan lengths."""
    schema = migrated_v3_database.schema
    projection_id = uuid4().hex + uuid4().hex
    selection = replace(factorized_selection(contract=contract.FACTOR_CONTRACT), pricing_projection_id=projection_id)
    monkeypatch.setattr(contract, "SCHEMA", schema)
    monkeypatch.setattr(shared, "MAX_SCANNED_OFFICES", 256)
    monkeypatch.setattr(serving, "_ptg2_geo_evidence_level_sql", lambda alias: f"CASE WHEN {alias}.assured THEN 1 END")
    request_by_field = {
        "code_system": "CPT",
        "code": "27447",
        "view": "card",
        "order_by": "distance",
        "lat": 40.0,
        "long": -74.0,
        "radius_miles": 1.0,
        "min_address_score": "45",
    }
    async with migrated_v3_database.engine.connect() as connection:
        await _install_factors(connection, schema, projection_id)
        search = await _install_shared_providers(connection, schema)
        await _place_offices(connection, schema, projection_id, search, unpriced_latitude)
        monkeypatch.setattr(shared, "shared_geo_search", _answer(search))

        async def page(limit, offset):
            pagination = card_pagination(limit=limit, offset=offset)
            return await serving._search_plan_release_index(connection, request_by_field, pagination, selection)

        first, second = await page(1, 0), await page(1, 1)
        both, past_end = await page(2, 0), await page(2, 2)
        assert [card["npi"] for card in first["items"]] == [101]
        assert [card["npi"] for card in second["items"]] == [102]
        assert first["items"] + second["items"] == both["items"]
        assert [(card["zip5"], card["distance_miles"]) for card in both["items"]] == [("10002", 0.07), ("10001", 0.28)]
        assert past_end["items"] == []
        assert first["pagination"]["has_more"] is True
        assert first["pagination"]["total_lower_bound"] == 2
        for response in (second, both, past_end):
            assert response["pagination"]["total"] == 2
            assert response["pagination"]["total_is_exact"] is True
            assert response["pagination"]["has_more"] is False
