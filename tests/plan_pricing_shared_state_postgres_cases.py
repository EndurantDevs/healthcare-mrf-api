# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Statewide reads on a shared geo search table: one NPI per office set, state, score floor and member probes."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import numpy as np
import pytest
from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api import plan_pricing_projection_source as projection_source
from api import ptg2_serving as serving
from api.plan_pricing_shared_state import _StateWalk


def _key(number):
    return f"00000000-0000-0000-0000-{number:012d}"


@pytest.mark.asyncio
async def test_shared_state_walk_reads_eligible_offices(monkeypatch, migrated_v3_database):
    schema = migrated_v3_database.schema
    monkeypatch.setattr(contract, "SCHEMA", schema)
    async with migrated_v3_database.engine.connect() as conn:
        for statement in (
            f'''CREATE TABLE "{schema}".geo_state_test (npi bigint, address_key uuid, pricing_state text,
                address_score int2, entity_type_code int, taxonomy_array int[])''',
            f'CREATE INDEX ON "{schema}".geo_state_test (pricing_state, npi)',
            # 101 has two offices, 102 only a low-score one, 104 is out of state.
            f"""INSERT INTO "{schema}".geo_state_test VALUES
                (101,'{_key(1)}','MI',90,1,'{{1}}'),(101,'{_key(2)}','MI',60,1,'{{1}}'),
                (102,'{_key(3)}','MI',20,1,'{{1}}'),(103,'{_key(4)}','MI',90,2,'{{2}}'),
                (104,'{_key(5)}','OH',90,1,'{{1}}'),(105,'{_key(6)}','MI',90,1,'{{1}}')""",
        ):
            await conn.execute(text(statement))
        search = SimpleNamespace(table_sql=f'"{schema}".geo_state_test')
        walk = _StateWalk(conn, search, "MI", {})
        assert (await walk.npis(after=0, limit=2)).tolist() == [101, 103]
        assert (await walk.npis(after=101, limit=9)).tolist() == [103, 105]
        assert (await walk.npis(among=np.asarray([102, 104, 105], dtype=np.int64))).tolist() == [105]
        everything = _StateWalk(conn, search, "MI", {"min_address_score": "0"})
        assert (await everything.npis(after=0, limit=9)).tolist() == [101, 102, 103, 105]


async def _install_offices(conn, schema):
    """One provider whose MI 48104 office loses its ZIP to an OH office, and whose best MI office scores low."""
    address_columns = """npi bigint, address_key uuid, location_key text, type text, first_line text, second_line text,
        city_name text, state_name text, state_code text, zip5 text, postal_code text, country_code text,
        county_fips text, address_precision text, address_sources text[], address_source_mask int, source_mask int,
        source_count int, source_record_ids text[], multi_source_confirmed bool, location_confidence_id int,
        lat float8, long float8, confidence_score int2, checksum bigint, premise_key text, telephone_number text, phone_number text,
        phone_extension text, fax_number text, fax_number_digits text, fax_extension text"""
    for statement in (
        f'CREATE TABLE "{schema}".entity_address_unified ({address_columns})',
        f'''CREATE TABLE "{schema}".npi (npi bigint, entity_type_code int, provider_organization_name text,
            provider_first_name text, provider_middle_name text, provider_last_name text,
            provider_credential_text text, provider_sex_code text)''',
        f'''CREATE TABLE "{schema}".npi_taxonomy (npi bigint, healthcare_provider_taxonomy_code text,
            healthcare_provider_primary_taxonomy_switch text, checksum bigint)''',
        f'CREATE TABLE "{schema}".nucc_taxonomy (code text, display_name text, classification text, specialization text)',
        f'''CREATE TABLE "{schema}".geo_state_test (npi bigint, address_key uuid, pricing_state text,
            address_score int2, entity_type_code int, taxonomy_array int[])''',
        f"INSERT INTO \"{schema}\".npi VALUES (201,1,NULL,'Synthetic',NULL,'Provider','MD','U')",
    ):
        await conn.execute(text(statement))
    # No coordinates or state name. Locations 3 and 4 share an address key but have different scores.
    offices = (
        (1, "MI", "48104", 2, 90),
        (2, "OH", "48104", 1, 90),
        (3, "MI", "48105", 3, 90),
        (4, "MI", "48106", 0, 20),
    )
    for number, state, zip5, checksum, score in offices:
        await conn.execute(
            text(f"""INSERT INTO "{schema}".entity_address_unified (npi, address_key, location_key, type, first_line,
                     city_name, state_code, postal_code, checksum, confidence_score)
                     VALUES (201, :key, :location, 'practice', '1 Example Street', 'City', :state, :zip5, :checksum, :score)"""),
            {
                "key": _key(min(number, 3)),
                "location": f"office-{number}",
                "state": state,
                "zip5": zip5 + "-1234",
                "checksum": checksum,
                "score": score,
            },
        )
        await conn.execute(
            text(f"INSERT INTO \"{schema}\".geo_state_test VALUES (201, :key, :state, :score, 1, '{{1}}')"),
            {"key": _key(min(number, 3)), "state": state, "score": score},
        )


@pytest.mark.asyncio
async def test_state_witness_matches_the_build_at_a_zero_floor(monkeypatch, migrated_v3_database):
    schema = migrated_v3_database.schema
    monkeypatch.setattr(contract, "SCHEMA", schema)
    monkeypatch.setattr(serving, "_ptg2_geo_evidence_level_sql", lambda _alias: "'nppes_registry_address'::text")
    monkeypatch.setattr(
        serving,
        "_provider_taxonomy_summary_lateral_sql",
        lambda npi_sql, alias="tax", **_: projection_source.provider_taxonomy_summary_lateral_sql(
            npi_sql, alias, schema=f'"{schema}"'
        ),
    )
    monkeypatch.setattr(serving, "_hydrate_address_provenance", AsyncMock(return_value="available"))
    monkeypatch.setattr(serving, "_is_relation_available", AsyncMock(return_value=True))
    search = SimpleNamespace(table_sql=f'"{schema}".geo_state_test')

    async def mi_witness(args=None):
        if args is None:
            rows = await projection_source.projection_provider_rows_for_npis(conn, [201])
        else:
            walk = _StateWalk(conn, search, "MI", args)
            npis = await walk.npis(after=0, limit=2)
            assert npis.tolist() == [201]
            rows = await projection_source.projection_provider_rows_for_npis(
                conn, npis, min_address_score=walk.floor, address_state="MI"
            )
        (witness,) = [row for row in rows[201] if row["state"] == "MI" and row["state_address_rank"] == 1]
        return witness["location_hash"]

    async with migrated_v3_database.engine.connect() as conn:
        await _install_offices(conn, schema)
        assert await mi_witness() == "entity_address_unified:office-4"
        assert await mi_witness({"min_address_score": "0"}) == "entity_address_unified:office-4"
        # The low-score office drops out; office 1 still loses its ZIP to the OH office, as in the build.
        assert await mi_witness({}) == "entity_address_unified:office-3"
