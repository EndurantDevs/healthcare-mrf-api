# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build, serve, replace and roll back the all-address geo search projection on PostgreSQL."""

import asyncio
import contextlib
import os
import time
from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from api.provider_geo_search import ProviderGeoSearch, current_provider_geo_search
from api.provider_geo_sql import NearbySqlQuery, build_native_nearby_count_sql, build_native_nearby_sql, page_total
from api.provider_list_sql import _address_zip5_filter
from process import provider_geo_search as builder

pytestmark = pytest.mark.provider_geo_search

_CHICAGO = {"in_long": -87.6298, "in_lat": 41.8781}
_TYPE_CLAUSE = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
_PRECISION_CLAUSE = "AND COALESCE(a.address_precision, '') <> 'city_zip'"
_SCHEMA_SQL = """
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS intarray;
CREATE SCHEMA mrf;
CREATE ROLE {reader} NOLOGIN;
CREATE TABLE mrf.entity_address_unified (
    location_key varchar(64) PRIMARY KEY, npi bigint, address_key uuid, lat numeric(11,8), long numeric(11,8),
    state_name varchar, state_code varchar, type varchar(32), address_precision varchar(32),
    taxonomy_array integer[], zip5 varchar(5),
    postal_code varchar(20), confidence_score smallint DEFAULT 60, source_count integer NOT NULL DEFAULT 1);
CREATE TABLE mrf.npi (npi bigint PRIMARY KEY, entity_type_code integer, provider_last_name varchar,
    provider_first_name varchar, provider_organization_name varchar, provider_other_organization_name varchar,
    do_business_as_text varchar);
CREATE TABLE mrf.npi_taxonomy (npi bigint, healthcare_provider_taxonomy_code varchar,
    healthcare_provider_primary_taxonomy_switch varchar);
CREATE TABLE mrf.nucc_taxonomy (code varchar PRIMARY KEY, int_code integer, classification varchar, display_name varchar);
CREATE TABLE mrf.entity_address_result_generation (local_lineage_id uuid, local_generation bigint,
    origin_lineage_id uuid, origin_generation bigint);
CREATE TABLE mrf.npi_result_generation (local_lineage_id uuid, local_generation bigint,
    origin_lineage_id uuid, origin_generation bigint);
GRANT USAGE ON SCHEMA mrf TO {reader};
GRANT SELECT ON mrf.entity_address_unified TO {reader};
INSERT INTO mrf.nucc_taxonomy VALUES ('207Q00000X', 1, 'Family Medicine', 'Family'),
    ('208D00000X', 2, 'General Practice', 'General'), ('363L00000X', 3, 'Nurse Practitioner', 'NP');
INSERT INTO mrf.npi (npi, entity_type_code, provider_last_name)
    SELECT n, 1, 'Provider ' || n FROM generate_series(1, 40) AS n;
INSERT INTO mrf.npi_taxonomy SELECT n, CASE WHEN n % 2 = 0 THEN '207Q00000X' ELSE '363L00000X' END, 'Y'
    FROM generate_series(1, 40) AS n;
INSERT INTO mrf.npi_taxonomy SELECT n, '208D00000X', 'N' FROM generate_series(1, 40) AS n;
INSERT INTO mrf.entity_address_result_generation VALUES ('{lineage}', 1, '{lineage}', 1);
INSERT INTO mrf.npi_result_generation VALUES ('{lineage}', 1, '{lineage}', 1);
"""


def _address_rows():
    """Providers on a grid around Chicago, with duplicate-type rows, excluded rows and differing taxonomy."""
    rows = []
    for npi_value in range(1, 46):
        address_key = UUID(int=npi_value)
        lat = 41.8781 + (npi_value % 9) * 0.03
        long = -87.6298 + (npi_value // 9) * 0.04
        taxonomy = [1] if npi_value % 2 == 0 else [3]
        rows.append((f"loc-{npi_value}-a", npi_value, address_key, lat, long, "IL", "practice", None, taxonomy))
        if npi_value % 3 == 0:
            # Same identity and point: the projection keeps one row with the union of both taxonomy arrays.
            rows.append((f"loc-{npi_value}-b", npi_value, address_key, lat, long, "IL", "primary", None, [2]))
        if npi_value % 5 == 0:
            rows.append(
                (f"loc-{npi_value}-c", npi_value, UUID(int=1000 + npi_value), lat, long, "IL", "site", "city_zip", [1])
            )
    # One provider address recorded at two points in two states: counted once, found from either point.
    rows.append(("loc-8-other-state", 8, UUID(int=8), 41.70, -87.52, "IN", "practice", None, [1]))
    rows.append(("loc-null-npi", None, UUID(int=999), 41.88, -87.63, "IL", "primary", None, [1]))
    rows.append(("loc-mailing", 7, UUID(int=777), 41.88, -87.63, "IL", "mailing", None, [1]))
    return rows


@pytest.fixture
async def geo_db():
    admin_dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not admin_dsn:
        pytest.skip("provider geo search proof requires NETWORK_REGISTRY_TEST_DSN")
    admin_url = make_url(admin_dsn)
    assert admin_url.host in {"127.0.0.1", "localhost", "postgres"}
    database = "provider_geo_search_" + uuid4().hex
    reader = "provider_geo_reader_" + uuid4().hex[:12]
    native_admin_dsn = admin_url.set(drivername="postgresql").render_as_string(hide_password=False)
    admin = await asyncpg.connect(native_admin_dsn)
    await admin.execute(f'CREATE DATABASE "{database}"')
    database_url = admin_url.set(database=database)
    native_dsn = database_url.set(drivername="postgresql").render_as_string(hide_password=False)
    connection = await asyncpg.connect(native_dsn)
    engine = create_async_engine(database_url.set(drivername="postgresql+asyncpg"))
    try:
        await connection.execute(_SCHEMA_SQL.format(reader=reader, lineage=uuid4()))
        await connection.executemany(
            "INSERT INTO mrf.entity_address_unified (location_key, npi, address_key, lat, long, state_name, type, "
            "address_precision, taxonomy_array) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            _address_rows(),
        )
        # Ineligible rows (no NPI) spread the address table over many blocks, so block ranges split.
        await connection.execute(
            "INSERT INTO mrf.entity_address_unified (location_key, type, zip5) "
            "SELECT 'padding-' || n || repeat('x', 40), 'mailing', '00000' FROM generate_series(1, 3000) AS n"
        )
        yield SimpleNamespace(connection=connection, engine=engine, dsn=native_dsn, reader=reader)
    finally:
        await engine.dispose()
        await connection.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
        await admin.execute(f'DROP ROLE IF EXISTS "{reader}"')
        await admin.close()


class _ReadConnection:
    """The API's `connection.all(statement, **parameters)` shape over one SQLAlchemy connection."""

    def __init__(self, connection):
        self.connection = connection

    async def all(self, statement, **parameters):
        return (await self.connection.execute(statement, parameters)).all()


def _query(search: ProviderGeoSearch | None, **options) -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions=options.get("taxonomy_conditions", "1=1"),
        extra_clause=options.get("extra_clause", ""),
        ilike_clause=options.get("ilike_clause", ""),
        use_taxonomy_filter="taxonomy_conditions" in options,
        primary_only=options.get("primary_only", False),
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql=search.table_sql if search else None,
        search_provider_facts=search is not None,
        search_has_entity_type_code=bool(search and search.has_entity_type_code),
        search_has_address_score=bool(search and search.has_address_score),
        search_has_npi_index=bool(search and search.has_npi_index),
    )


async def _lookup(read):
    return await current_provider_geo_search(read, "mrf", include_service_locations=True)


async def _answers(read, search, parameters, **options):
    nearby = _query(search, **options)
    count = (await read.all(text(build_native_nearby_count_sql(nearby)), **parameters))[0][0]
    page = await read.all(text(build_native_nearby_sql(nearby, use_search_page=True)), limit=200, **parameters)
    shown_by_identity = {}
    for page_row in page:
        mapping = page_row._mapping
        shown_by_identity.setdefault(
            (mapping["npi_code"], mapping["address_key"]), (mapping["location_key"], mapping["type"])
        )
    return count, list(shown_by_identity.items())


@pytest.mark.asyncio
async def test_projection_answers_exactly_like_the_address_table(geo_db):
    """Compare exact totals and ordered office identities across both storage paths."""
    first_build = await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    assert first_build["status"] == "published" and first_build["generation"] == 1
    assert await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True) == {
        "status": "current",
        "include_service_locations": True,
    }
    has_reader_grant = await geo_db.connection.fetchval(
        "SELECT has_table_privilege($1, 'mrf.provider_geo_search_g1', 'SELECT')", geo_db.reader
    )
    assert has_reader_grant is True
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search == ProviderGeoSearch(
            '"mrf".provider_geo_search_g1',
            has_entity_type_code=True,
            has_address_score=True,
            has_npi_index=True,
            has_zip5_valid=True,
            has_source_count=True,
            has_zip_index=True,
            has_state_index=True,
            has_office_key=True,
        )
        shared_rows = await geo_db.connection.fetch(
            "SELECT npi, state_name FROM mrf.provider_geo_search_g1 WHERE shares_identity ORDER BY state_name"
        )
        shared_points = [(shared_row["npi"], shared_row["state_name"]) for shared_row in shared_rows]
        # Provider 8 has a point in two states; provider 3 has two taxonomy sets at one point.
        assert {(8, "IL"), (8, "IN")} <= set(shared_points) and shared_points.count((3, "IL")) == 2
        cases = (
            ({"radius": 10.0}, {}),
            ({"radius": 3.0}, {}),
            (
                {"radius": 10.0, "classification": "Family Medicine"},
                {"taxonomy_conditions": "classification = :classification"},
            ),
            (
                {"radius": 10.0, "classification": "General Practice"},
                {"taxonomy_conditions": "classification = :classification"},
            ),
            (
                {"radius": 10.0, "classification": "Family Medicine"},
                {"taxonomy_conditions": "classification = :classification", "primary_only": True},
            ),
            (
                {"radius": 10.0, "classification": "General Practice"},
                {"taxonomy_conditions": "classification = :classification", "primary_only": True},
            ),
            ({"radius": 10.0, "state": "IL"}, {"extra_clause": "\n AND a.state_name = :state"}),
        )
        for case_parameters, options in cases:
            parameters_by_name = {**_CHICAGO, **case_parameters}
            live_answers = await _answers(read, None, parameters_by_name, **options)
            projected_answers = await _answers(read, search, parameters_by_name, **options)
            assert projected_answers == live_answers, (parameters_by_name, options)
            assert live_answers[0] > 0 or "General Practice" in str(parameters_by_name)


@pytest.mark.asyncio
async def test_network_projection_groups_offices_and_requires_current_providers(geo_db):
    """Preserve distinct offices, missing NPIs, empty results and live provider filters."""
    await geo_db.connection.execute("""
        INSERT INTO mrf.entity_address_unified (location_key, npi, address_key, lat, long, state_name, type)
        VALUES ('second-office', 8, '00000000-0000-0000-0000-000000000101', 41.88, -87.63, 'IL', 'primary')
    """)
    live = _query(None)
    projection = """(SELECT *,Geography(ST_MakePoint(long::double precision,lat::double precision)) AS geo
      FROM mrf.entity_address_unified)"""
    async with geo_db.engine.connect() as connection:
        for extra_clause, expected in (("", 41), ("AND d.npi = 8", 2), ("AND a.state_name = 'CA'", 0)):
            address_query = replace(live, extra_clause=extra_clause)
            search_query = replace(address_query, search_table_sql=projection)
            direct = text(build_native_nearby_count_sql(address_query))
            search = build_native_nearby_count_sql(search_query)
            assert ("GROUP BY a.npi" in search) == ("d.npi" not in extra_clause)
            parameters_by_name = {**_CHICAGO, "radius": 25.0}
            assert await connection.scalar(direct, parameters_by_name) == expected
            assert await connection.scalar(text(search), parameters_by_name) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("lookups_per_mile", [0, 1_000.0])
async def test_named_projection_count_preserves_distinct_offices_and_empty_results(
    geo_db, monkeypatch, lookups_per_mile
):
    """Match the address table by name, radius and identity, both by scanning the radius and by NPI lookup."""
    from api import provider_geo_scope_sql
    from api.endpoint.npi import _name_like_clause

    monkeypatch.setattr(provider_geo_scope_sql, "_NPI_LOOKUPS_PER_MILE", lookups_per_mile)

    await geo_db.connection.execute("""
        INSERT INTO mrf.entity_address_unified (location_key, npi, address_key, lat, long, state_name, type)
        VALUES ('named-second-office', 8, '00000000-0000-0000-0000-000000000101', 41.88, -87.63, 'IL', 'primary'),
               ('named-outside-radius', 8, '00000000-0000-0000-0000-000000000102', 42.88, -87.63, 'IL', 'primary'),
               ('named-low-score', 8, '00000000-0000-0000-0000-000000000103', 41.88, -87.63, 'IL', 'primary')
    """)
    await geo_db.connection.execute(
        "UPDATE mrf.entity_address_unified SET confidence_score = 44 WHERE location_key = 'named-low-score'"
    )
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    options_by_name = {
        "ilike_clause": "\n AND " + _name_like_clause("d", "q"),
        "extra_clause": "\n AND a.confidence_score >= 45",
    }
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_npi_index
        for term, total in (("%provider 8%", 2), ("%no such name%", 0)):
            parameters_by_name = {**_CHICAGO, "radius": 25.0, "q": term}
            expected = await _answers(read, None, parameters_by_name, **options_by_name)
            assert expected[0] == total and len(expected[1]) == total
            assert await _answers(read, search, parameters_by_name, **options_by_name) == expected


@pytest.mark.asyncio
async def test_prior_layout_four_remains_readable_until_same_input_rebuild(geo_db):
    """Preserve entity-filtered results while refreshing an earlier layout from the same inputs."""
    await geo_db.connection.execute(
        "UPDATE mrf.npi SET entity_type_code = CASE WHEN npi IN (2, 3, 8, 9, 12) THEN 2 "
        "WHEN npi = 4 THEN NULL ELSE 1 END"
    )
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute("ALTER TABLE mrf.provider_geo_search_g1 DROP COLUMN entity_type_code")
    parameters_by_name = {
        **_CHICAGO,
        "radius": 10.0,
        "entity_type_code": 2,
        "codes": ["207Q00000X", "208D00000X", "363L00000X"],
    }
    options_by_name = {
        "taxonomy_conditions": "code = ANY(:codes)",
        "primary_only": True,
        "extra_clause": "\n AND d.entity_type_code = :entity_type_code",
    }
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        prior = await _lookup(read)
        assert prior == ProviderGeoSearch(
            '"mrf".provider_geo_search_g1',
            has_address_score=True,
            has_zip5_valid=True,
            has_source_count=True,
            has_office_key=True,
        )
        expected = await _answers(read, None, parameters_by_name, **options_by_name)
        assert 0 < expected[0] == len(expected[1])
        assert await _answers(read, prior, parameters_by_name, **options_by_name) == expected

    build = await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    assert build["status"] == "published" and build["generation"] == 2
    assert await geo_db.connection.fetchval("SELECT to_regclass('mrf.provider_geo_search_g1') IS NOT NULL")
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        successor = await _lookup(read)
        assert successor == ProviderGeoSearch(
            '"mrf".provider_geo_search_g2',
            has_entity_type_code=True,
            has_address_score=True,
            has_npi_index=True,
            has_zip5_valid=True,
            has_source_count=True,
            has_zip_index=True,
            has_state_index=True,
            has_office_key=True,
        )
        assert await _answers(read, successor, parameters_by_name, **options_by_name) == expected


@pytest.mark.asyncio
async def test_unplaced_pricing_offices_preserve_nearby(geo_db):
    """Cover missing coordinates, centroid points, missing provider metadata and normalized pricing keys."""
    await geo_db.connection.execute("""
        UPDATE mrf.entity_address_unified SET lat = NULL, postal_code = '60601-1234',
               state_name = 'Illinois', state_code = ' il ' WHERE location_key = 'loc-1-a';
        UPDATE mrf.entity_address_unified SET zip5 = '60602', postal_code = '60699',
               state_name = ' in ', state_code = 'IL' WHERE location_key = 'loc-5-c';
        UPDATE mrf.entity_address_unified SET zip5 = '60603' WHERE location_key = 'loc-41-a';
        UPDATE mrf.entity_address_unified SET zip5 = 'bad', postal_code = '60604' WHERE location_key = 'loc-2-a';
        UPDATE mrf.entity_address_unified SET long = NULL, zip5 = 'bad' WHERE location_key = 'loc-7-a';
        UPDATE mrf.entity_address_unified SET zip5 = '60605', state_name = 'IL', state_code = 'IN'
            WHERE location_key = 'loc-mailing';
    """)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    offices = await geo_db.connection.fetch("""
        SELECT location_key, zip5, state_name, pricing_zip5, pricing_state, geo IS NULL AS unplaced
          FROM mrf.provider_geo_search_g1
         WHERE pricing_zip5 IS NOT NULL OR location_key IN ('loc-2-a', 'loc-7-a')
         ORDER BY location_key
    """)
    assert [tuple(office) for office in offices] == [
        ("loc-1-a", None, "Illinois", "60601", "IL", True),
        ("loc-2-a", "bad", "IL", None, None, False),
        ("loc-41-a", "60603", "IL", "60603", "IL", True),
        ("loc-5-c", "60602", " in ", "60602", "IN", True),
    ]
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await current_provider_geo_search(
            read, "mrf", include_service_locations=True, require_current_inputs=True
        )
        assert search is not None and search.has_zip_index and search.has_state_index
        parameters_by_name = {**_CHICAGO, "radius": 25.0}
        assert await _answers(read, search, parameters_by_name) == await _answers(read, None, parameters_by_name)


@pytest.mark.asyncio
async def test_pricing_states_preserve_point_preference(geo_db):
    await geo_db.connection.execute("""
        UPDATE mrf.entity_address_unified SET zip5 = '60603', state_name = NULL, state_code = 'IL'
         WHERE location_key = 'loc-4-a';
        INSERT INTO mrf.entity_address_unified
            (location_key, npi, address_key, lat, long, state_code, type, address_precision, taxonomy_array, zip5)
        SELECT 'loc-4-' || role_name, npi, address_key, lat, long, code, role_name, precision_name, taxonomy_array, zip5
          FROM mrf.entity_address_unified
         CROSS JOIN (VALUES ('primary', 'IN', 'city_zip'), ('site', 'WI', NULL), ('secondary', 'IL', NULL))
             roles(role_name, code, precision_name)
         WHERE location_key = 'loc-4-a';
    """)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    offices = await geo_db.connection.fetch("""
        SELECT location_key, pricing_state, geo IS NOT NULL AS has_point FROM mrf.provider_geo_search_g1
         WHERE npi = 4 ORDER BY location_key
    """)
    assert [tuple(office) for office in offices] == [
        ("loc-4-a", "IL", True),
        ("loc-4-primary", "IN", False),
        ("loc-4-site", "WI", False),
    ]
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        parameters_by_name = {**_CHICAGO, "radius": 25.0}
        search = await _lookup(read)
        assert search is not None
        assert await _answers(read, search, parameters_by_name) == await _answers(read, None, parameters_by_name)


@pytest.mark.asyncio
async def test_pricing_indexes_require_matching_layout_and_keys(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute("UPDATE mrf.provider_geo_search_state SET layout = 7")
    async with geo_db.engine.connect() as connection:
        prior = await _lookup(_ReadConnection(connection))
        assert prior is not None and prior.has_source_count and prior.has_zip5_valid
        assert not prior.has_zip_index and not prior.has_state_index
    await geo_db.connection.execute("""
        UPDATE mrf.provider_geo_search_state SET layout = 8;
        DROP INDEX mrf.provider_geo_search_g1_zip_npi;
        CREATE INDEX provider_geo_search_g1_zip_npi ON mrf.provider_geo_search_g1 (zip5, npi);
    """)
    async with geo_db.engine.connect() as connection:
        search = await _lookup(_ReadConnection(connection))
        assert search is not None and not search.has_zip_index and search.has_state_index
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "generation"
    ] == 2


@pytest.mark.asyncio
async def test_score_filter_selects_the_first_eligible_location_per_office(geo_db):
    await geo_db.connection.execute("""
        UPDATE mrf.entity_address_unified SET confidence_score = 65 WHERE location_key = 'loc-4-a';
        INSERT INTO mrf.entity_address_unified
            (location_key, npi, address_key, lat, long, state_name, type, taxonomy_array, confidence_score)
        SELECT 'loc-4-' || role_name, npi, address_key, lat, long, state_name, role_name, taxonomy_array, score
          FROM mrf.entity_address_unified
         CROSS JOIN (VALUES ('primary', 31), ('site', 91), ('secondary', 65)) roles(role_name, score)
         WHERE location_key = 'loc-4-a';
    """)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None
        parameters_by_name = {**_CHICAGO, "radius": 10.0}
        for minimum, expected in (
            (0, "loc-4-site"),
            (31, "loc-4-site"),
            (45, "loc-4-site"),
            (65, "loc-4-site"),
            (66, "loc-4-site"),
            (91, "loc-4-site"),
            (92, None),
        ):
            clause = "\n AND a.npi = 4"
            if minimum:
                clause += f" AND a.confidence_score >= {minimum}"
            live = await _answers(read, None, parameters_by_name, extra_clause=clause)
            projected = await _answers(read, search, parameters_by_name, extra_clause=clause)
            assert projected == live
            assert live[0] == len(live[1]) == int(expected is not None)
            if expected is not None:
                assert live[1][0][1][0] == expected

        # The two locations scoring 65 share one projection row. A cursor must see
        # only the first eligible location for the whole office, including at ties.
        assert await geo_db.connection.fetchval("SELECT count(*) FROM mrf.provider_geo_search_g1 WHERE npi = 4") == 3
        query = _query(search, extra_clause=" AND a.npi = 4 AND a.confidence_score >= 45")
        sql = build_native_nearby_sql(query, use_search_page=True, cursor_clause=" AND a.npi_code > :last_npi")
        page = await read.all(text(sql), limit=5, last_npi=3, **parameters_by_name)
        assert {page_row._mapping["location_key"] for page_row in page} == {"loc-4-site"}
        assert not await read.all(text(sql), limit=5, last_npi=4, **parameters_by_name)
        # When scores tie at 65, role priority still prefers practice (loc-4-a) over secondary.
        tied_clause = " AND a.npi = 4 AND a.type IN ('practice', 'secondary')"
        tied_live = await _answers(read, None, parameters_by_name, extra_clause=tied_clause)
        tied_proj = await _answers(read, search, parameters_by_name, extra_clause=tied_clause)
        assert tied_proj == tied_live
        assert tied_live[1][0][1][0] == "loc-4-a"


@pytest.mark.asyncio
async def test_zip_projection_keeps_aliases_with_distinct_effective_zips(geo_db):
    await geo_db.connection.execute("""
        UPDATE mrf.entity_address_unified
           SET zip5 = '60603', postal_code = '60604-0000'
         WHERE location_key = 'loc-4-a';
        INSERT INTO mrf.entity_address_unified
            (location_key, npi, address_key, lat, long, state_name, type, taxonomy_array, postal_code)
        SELECT 'loc-4-primary', npi, address_key, lat, long, state_name, 'primary', taxonomy_array, '60601-1234'
          FROM mrf.entity_address_unified WHERE location_key = 'loc-4-a';
    """)
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "status"
    ] == "published"
    zip_filter = _address_zip5_filter("a", "mrf.entity_address_unified", any_array=True)
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None
        for zip_codes, expected_location in (
            (["60603"], "loc-4-a"),
            (["60601"], "loc-4-primary"),
            (["60601", "60603"], "loc-4-primary"),
            (["60604"], None),
        ):
            parameters_by_name = {**_CHICAGO, "radius": 10.0, "zip_codes": zip_codes}
            live = await _answers(read, None, parameters_by_name, extra_clause=f"\n AND {zip_filter}")
            projected = await _answers(read, search, parameters_by_name, extra_clause=f"\n AND {zip_filter}")
            assert projected == live
            if expected_location is None:
                assert projected == (0, [])
            else:
                assert projected[0] == 1
                assert projected[1][0][1][0] == expected_location


@pytest.mark.asyncio
async def test_new_inputs_need_a_new_generation_and_two_are_kept(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        await geo_db.connection.execute("UPDATE mrf.npi_result_generation SET local_generation = local_generation + 1")
        await connection.commit()
        assert await _lookup(read) is None
        assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
            "generation"
        ] == 2
        await connection.commit()
        assert (await _lookup(read)).table_sql.endswith("provider_geo_search_g2")
        assert await current_provider_geo_search(read, "mrf", include_service_locations=False) is None

        await geo_db.connection.execute("UPDATE mrf.entity_address_result_generation SET origin_generation = 2")
        assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
            "generation"
        ] == 3
    # The generation that stopped serving one publish ago stays until the next call retires it.
    assert await geo_db.connection.fetchval("SELECT to_regclass('mrf.provider_geo_search_g1')") is not None
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "status"
    ] == "current"
    tables = await geo_db.connection.fetch(
        "SELECT table_name, is_current FROM mrf.provider_geo_search_state ORDER BY generation"
    )
    assert [(state_row["table_name"], state_row["is_current"]) for state_row in tables] == [
        ("provider_geo_search_g2", False),
        ("provider_geo_search_g3", True),
    ]
    assert await geo_db.connection.fetchval("SELECT to_regclass('mrf.provider_geo_search_g1')") is None


@pytest.mark.asyncio
async def test_previous_generation_serves_during_rebuild(geo_db):
    """After an input is published, reads keep the previous generation only while its replacement is built."""
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute("UPDATE mrf.npi_result_generation SET local_generation = local_generation + 1")
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        assert await _lookup(read) is None
        await connection.commit()
        await geo_db.connection.execute("SELECT pg_advisory_lock($1)", builder.BUILD_LOCK_ID)
        try:
            assert (await _lookup(read)).table_sql.endswith("provider_geo_search_g1")
            assert (
                await current_provider_geo_search(
                    read, "mrf", include_service_locations=True, require_current_inputs=True
                )
                is None
            )
            await connection.commit()
            # An input restored without a published identity is not served, rebuild or not.
            await geo_db.connection.execute("UPDATE mrf.npi_result_generation SET origin_generation = NULL")
            assert await _lookup(read) is None
            await connection.commit()
        finally:
            await geo_db.connection.execute("SELECT pg_advisory_unlock($1)", builder.BUILD_LOCK_ID)


@pytest.mark.asyncio
async def test_rollback_serves_the_previous_generation_when_its_inputs_return(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute("UPDATE mrf.entity_address_result_generation SET local_generation = 2")
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute("UPDATE mrf.entity_address_result_generation SET local_generation = 1")
    assert await builder.rollback_provider_geo_search(geo_db.connection) == {
        "status": "rolled_back",
        "from": 2,
        "to": 1,
    }
    async with geo_db.engine.connect() as connection:
        assert (await _lookup(_ReadConnection(connection))).table_sql.endswith("provider_geo_search_g1")


@pytest.mark.asyncio
async def test_failed_build_leaves_the_current_generation_serving(geo_db, monkeypatch):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute("UPDATE mrf.npi_result_generation SET local_generation = 5")
    original = builder._projection_sql
    monkeypatch.setattr(builder, "_projection_sql", lambda *_args, **_kwargs: "SELECT 1 / 0")
    with pytest.raises(asyncpg.DivisionByZeroError):
        await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    state = await geo_db.connection.fetch("SELECT generation, is_current FROM mrf.provider_geo_search_state")
    assert [(row["generation"], row["is_current"]) for row in state] == [(1, True)]
    leftovers = await geo_db.connection.fetchval(
        "SELECT count(*) FROM pg_class WHERE relname LIKE 'provider\\_geo\\_search\\_g2%'"
    )
    assert leftovers == 0
    assert await geo_db.connection.fetchval("SELECT pg_try_advisory_lock($1)", builder.BUILD_LOCK_ID) is True
    monkeypatch.setattr(builder, "_projection_sql", original)
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "generation"
    ] == 2


async def _assert_matching_projection_indexes(writer):
    indexes = await writer.fetch("""
        SELECT t.relname, replace(pg_get_indexdef(i.indexrelid), t.relname, 'projection') AS definition,
               i.indisvalid AND i.indisready AND i.indislive AS usable
          FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid
         WHERE t.oid IN ('mrf.provider_geo_search_g1'::regclass, 'mrf.provider_geo_search_g2'::regclass)
    """)
    assert len(indexes) == 14 and all(row["usable"] for row in indexes)
    serial_definitions = {row["definition"] for row in indexes if row["relname"].endswith("g1")}
    parallel_definitions = {row["definition"] for row in indexes if row["relname"].endswith("g2")}
    assert len(serial_definitions) == 7 and parallel_definitions == serial_definitions


@pytest.mark.asyncio
async def test_auxiliary_index_failure_preserves_readers_and_allows_a_complete_retry(geo_db):
    """Fail after creating an auxiliary index, then retry with the previous generation still readable."""
    writer = geo_db.connection
    await builder.rebuild_provider_geo_search(writer, uses_service_locations=True)
    await writer.execute("UPDATE mrf.npi_result_generation SET local_generation = 2")
    auxiliary_statements = []

    class _IndexConnection(asyncpg.Connection):
        async def execute(self, query, *args, **kwargs):
            result = await super().execute(query, *args, **kwargs)
            if result == "CREATE INDEX":
                auxiliary_statements.append(query)
                if len(auxiliary_statements) == 1:
                    # Fail after a real auxiliary index exists, while the old projection still serves.
                    async with geo_db.engine.connect() as connection:
                        read = _ReadConnection(connection)
                        search = await _lookup(read)
                        assert search.table_sql.endswith("provider_geo_search_g1")
                        assert (await _answers(read, search, {**_CHICAGO, "radius": 10.0}))[0] > 0
                    await self.fetchval("SELECT 1 / 0")
            return result

    @contextlib.asynccontextmanager
    async def borrow():
        driver = await asyncpg.connect(geo_db.dsn, connection_class=_IndexConnection)
        try:
            yield driver
        finally:
            await driver.close(timeout=5)

    async def rebuild():
        async with asyncio.timeout(30):
            return await builder.rebuild_provider_geo_search(writer, uses_service_locations=True, index_driver=borrow)

    async def assert_unlocked():
        # A session can take its own advisory lock twice, so probe from an independent backend.
        async with geo_db.engine.connect() as connection:
            query = text("SELECT pg_try_advisory_xact_lock(:key)")
            assert await connection.scalar(query, {"key": builder.BUILD_LOCK_ID})

    with pytest.raises(ExceptionGroup) as failure:
        await rebuild()
    assert len(failure.value.exceptions) == 1
    assert isinstance(failure.value.exceptions[0], asyncpg.DivisionByZeroError)
    await assert_unlocked()
    state = await writer.fetch("SELECT generation, is_current FROM mrf.provider_geo_search_state")
    assert [tuple(generation) for generation in state] == [(1, True)]
    leftovers = "SELECT count(*) FROM pg_class WHERE starts_with(relname, 'provider_geo_search_g2')"
    assert await writer.fetchval(leftovers) == 0

    assert (await rebuild())["generation"] == 2
    assert len(auxiliary_statements) == 2 and auxiliary_statements[0] == auxiliary_statements[1]
    await assert_unlocked()
    await _assert_matching_projection_indexes(writer)


@pytest.mark.asyncio
async def test_low_disk_during_indexing_stops_the_build_and_frees_its_tables(geo_db, monkeypatch, caplog):
    """A disk that fills while indexes are built ends both statements and drops the unpublished generation."""
    from process import import_free_space

    writer = geo_db.connection
    await builder.rebuild_provider_geo_search(writer, uses_service_locations=True)
    await writer.execute("UPDATE mrf.npi_result_generation SET local_generation = 2")
    free_bytes, started_pids = [500], []

    class _SlowIndexConnection(asyncpg.Connection):
        async def execute(self, query, *args, **kwargs):
            if query.startswith("CREATE INDEX"):
                started_pids.append(self.get_server_pid())
                free_bytes[0] = 99
                return await super().execute("SELECT pg_sleep(60)", timeout=60)
            return await super().execute(query, *args, **kwargs)

    @contextlib.asynccontextmanager
    async def borrow():
        driver = await asyncpg.connect(geo_db.dsn, connection_class=_SlowIndexConnection)
        try:
            yield driver
        finally:
            await driver.close(timeout=5)

    monkeypatch.setenv(import_free_space.FREE_SPACE_PATH_SETTING, "/synthetic/import-disk")
    monkeypatch.setenv(import_free_space.MIN_FREE_BYTES_SETTING, "100")
    monkeypatch.setattr(import_free_space.shutil, "disk_usage", lambda _path: SimpleNamespace(free=free_bytes[0]))
    monkeypatch.setattr(import_free_space, "POLL_SECONDS", 0.05)
    monkeypatch.setattr(builder, "_build_driver", borrow)
    async with asyncio.timeout(20):
        await builder.refresh_after_publication("address")
    assert "below the 100-byte floor" in caplog.text
    assert started_pids and not await writer.fetchval(
        "SELECT count(*) FROM pg_stat_activity WHERE pid=ANY($1::integer[]) AND state='active'", started_pids
    )
    state = await writer.fetch("SELECT generation, is_current FROM mrf.provider_geo_search_state")
    assert [tuple(generation) for generation in state] == [(1, True)]
    leftovers = "SELECT count(*) FROM pg_class WHERE starts_with(relname, 'provider_geo_search_g2')"
    assert await writer.fetchval(leftovers) == 0
    assert await writer.fetchval("SELECT pg_try_advisory_lock($1)", builder.BUILD_LOCK_ID) is True


@pytest.mark.asyncio
async def test_restored_input_without_published_origin_is_never_served(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    await geo_db.connection.execute(
        "UPDATE mrf.entity_address_result_generation SET origin_lineage_id = NULL, origin_generation = NULL"
    )
    async with geo_db.engine.connect() as connection:
        assert await _lookup(_ReadConnection(connection)) is None
    with pytest.raises(builder.ProviderGeoSearchError, match="must be published"):
        await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)


@pytest.mark.asyncio
async def test_input_published_during_the_load_is_loaded_again(geo_db, monkeypatch):
    original = builder._load_rows
    loads = []

    async def load_then_publish(connection, *args, **kwargs):
        await original(connection, *args, **kwargs)
        loads.append(True)
        if len(loads) == 1:
            await connection.execute("UPDATE mrf.entity_address_result_generation SET local_generation = 7")

    monkeypatch.setattr(builder, "_BATCH_START_BLOCKS", 1)
    monkeypatch.setattr(builder, "_load_rows", load_then_publish)
    published = await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    assert published["generation"] == 1 and len(loads) == 2
    current_input = await geo_db.connection.fetchval(
        "SELECT address_input->>1 FROM mrf.provider_geo_search_state WHERE is_current"
    )
    assert current_input == "7"
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        parameters_by_name = {**_CHICAGO, "radius": 10.0}
        assert await _answers(read, search, parameters_by_name) == await _answers(read, None, parameters_by_name)


@pytest.mark.asyncio
async def test_indexing_holds_no_lock_on_the_live_inputs(geo_db, monkeypatch):
    original = builder._finish_generation
    held_locks = []

    async def finish_after_checking_locks(connection, *args, **kwargs):
        builder_pid = await connection.fetchval("SELECT pg_backend_pid()")
        observer = await asyncpg.connect(geo_db.dsn)
        try:
            held_locks.append(
                await observer.fetchval(
                    "SELECT count(*) FROM pg_locks AS l JOIN pg_class AS c ON c.oid = l.relation "
                    "WHERE l.pid = $1 AND c.relname IN ('entity_address_unified', 'npi', 'npi_taxonomy')",
                    builder_pid,
                )
            )
        finally:
            await observer.close()
        return await original(connection, *args, **kwargs)

    monkeypatch.setattr(builder, "_finish_generation", finish_after_checking_locks)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    assert held_locks == [0]


@pytest.mark.asyncio
async def test_publication_does_not_wait_for_or_break_an_open_read(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    parameters_by_name = {**_CHICAGO, "radius": 10.0}
    async with geo_db.engine.connect() as connection:
        await connection.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        read = _ReadConnection(connection)
        search = await _lookup(read)
        answers_before = await _answers(read, search, parameters_by_name)

        writer = await asyncpg.connect(geo_db.dsn)
        try:
            await writer.execute("UPDATE mrf.entity_address_result_generation SET local_generation = 9")
            published = await asyncio.wait_for(
                builder.rebuild_provider_geo_search(writer, uses_service_locations=True), timeout=60
            )
        finally:
            await writer.close()
        assert published["generation"] == 2
        assert await _lookup(read) == search
        assert await _answers(read, search, parameters_by_name) == answers_before
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        assert (await _lookup(read)).table_sql.endswith("provider_geo_search_g2")
        assert await _answers(read, await _lookup(read), parameters_by_name) == answers_before


@pytest.mark.asyncio
async def test_a_read_keeps_its_generation_through_two_later_publications(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    parameters_by_name = {**_CHICAGO, "radius": 10.0}
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search.table_sql.endswith("provider_geo_search_g1")
        for generation in (2, 3):
            await geo_db.connection.execute(
                "UPDATE mrf.entity_address_result_generation SET local_generation = $1", generation
            )
            published = await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
            assert published["generation"] == generation
        # A third call would retire g1, but this open read holds the shared pin, so retirement waits and skips it.
        assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
            "status"
        ] == "current"
        # The first projection read comes only now; its table is still there.
        assert (await _answers(read, search, parameters_by_name))[0] > 0
    assert await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    assert await geo_db.connection.fetchval("SELECT to_regclass('mrf.provider_geo_search_g1')") is None


@pytest.mark.asyncio
async def test_a_cutover_is_never_starved_by_a_slow_batch(geo_db, monkeypatch):
    original = builder._block_range
    widths = []

    def slow_when_wide(alias, lower, upper):
        widths.append(upper - lower)
        delay = 1.0 if upper - lower > 1 else 0
        return f"{original(alias, lower, upper)} AND (SELECT 1 FROM pg_sleep({delay})) = 1"

    class _CutoverRefused(Exception):
        pass

    async def is_cutover_admitted(connection):
        # The address publisher's production pattern: its cutover key, then NOWAIT locks; on failure it retries
        # after 25 ms, doubling to 100 ms, four attempts in all.
        for attempt in range(1, 5):
            try:
                async with connection.transaction():
                    if not await connection.fetchval(
                        "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", "entity-address-unified:mrf"
                    ):
                        raise _CutoverRefused
                    await connection.execute("LOCK TABLE mrf.entity_address_unified IN ACCESS EXCLUSIVE MODE NOWAIT")
                return True
            except asyncpg.LockNotAvailableError, _CutoverRefused:
                await asyncio.sleep(min(25 * 2 ** (attempt - 1), 100) / 1000)
        return False

    cutover = await asyncpg.connect(geo_db.dsn)
    started = time.monotonic()
    with contextlib.suppress(asyncpg.QueryCanceledError):
        async with cutover.transaction():
            await cutover.execute("SET LOCAL statement_timeout = '15ms'")
            await cutover.execute("SELECT pg_sleep(1)")
    cancel_ms = (time.monotonic() - started) * 1000
    if cancel_ms > 25:
        await cutover.close()
        pytest.skip(f"this server cancels a 15 ms statement after {cancel_ms:.0f} ms, past the publisher's 25 ms retry")
    monkeypatch.setattr(builder, "_block_range", slow_when_wide)
    failed_cutovers = []
    build = asyncio.create_task(builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))
    try:
        while not build.done():
            if not await is_cutover_admitted(cutover):
                failed_cutovers.append(True)
            await asyncio.sleep(0.02)
        assert (await build)["status"] == "published"
    finally:
        await cutover.close()
    assert failed_cutovers == []
    assert max(widths) > 1 and min(widths) == 1


@pytest.mark.asyncio
async def test_a_lookup_falls_back_while_a_retirement_holds_the_pin(geo_db):
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    retirer = await asyncpg.connect(geo_db.dsn)
    try:
        async with retirer.transaction():
            await retirer.execute("SELECT pg_advisory_xact_lock($1)", builder.RETIRE_LOCK_ID)
            async with geo_db.engine.connect() as connection:
                # The pin is taken before the selected table is checked, so a retirement in progress means fallback.
                assert await _lookup(_ReadConnection(connection)) is None
    finally:
        await retirer.close()
    async with geo_db.engine.connect() as connection:
        assert (await _lookup(_ReadConnection(connection))).table_sql.endswith("provider_geo_search_g1")


async def _seed_plan_and_procedure_fixtures(connection):
    """Create synthetic plan-scope and procedure fixtures for projection parity checks."""
    await connection.execute("""
        CREATE TABLE mrf.fixture_plan_members (snapshot_key bigint, npi bigint);
        INSERT INTO mrf.fixture_plan_members VALUES
            (1, 2), (1, 4), (1, 6), (1, 8), (1, 10), (1, 12),
            (2, 8), (2, 14), (2, 16), (2, NULL),
            (3, 18);
        CREATE TABLE mrf.pricing_provider_procedure (npi bigint, year integer, procedure_code bigint);
        INSERT INTO mrf.pricing_provider_procedure VALUES
            (2, 2024, 99213), (8, 2023, 99213), (12, 2024, 99213), (14, 2024, 99213), (18, 2024, 99213);
    """)


async def _assert_projected_plan_case(read, search, member_sql, filters, ilike, extra_parameters):
    """Verify exact count and ordered identity parity for one plan-scoped query case."""
    from api.provider_geo_sql import nearby_extra_clauses

    extra_clause, _ = nearby_extra_clauses(filters, member_sql, len(filters))
    parameters_by_name = {**_CHICAGO, "radius": 25.0, **extra_parameters}
    live_nearby = _query(None, extra_clause=extra_clause, ilike_clause=ilike)
    proj_nearby = replace(_query(search, extra_clause=extra_clause, ilike_clause=ilike), plan_member_sql=member_sql)
    live_count = (await read.all(text(build_native_nearby_count_sql(live_nearby)), **parameters_by_name))[0][0]
    proj_count = (await read.all(text(build_native_nearby_count_sql(proj_nearby)), **parameters_by_name))[0][0]
    assert proj_count == live_count, (filters, ilike, extra_parameters)
    live_rows = await read.all(
        text(build_native_nearby_sql(live_nearby, use_search_page=True)), limit=200, **parameters_by_name
    )
    proj_rows = await read.all(
        text(build_native_nearby_sql(proj_nearby, use_search_page=True)), limit=200, **parameters_by_name
    )
    live_ids = list(dict.fromkeys((row._mapping["npi_code"], row._mapping["address_key"]) for row in live_rows))
    proj_ids = list(dict.fromkeys((row._mapping["npi_code"], row._mapping["address_key"]) for row in proj_rows))
    assert proj_ids == live_ids, (filters, ilike, extra_parameters)
    assert page_total(proj_rows) == (live_count if ilike and proj_rows else None), (filters, ilike, extra_parameters)


@pytest.mark.asyncio
async def test_projected_plan_scope_name_and_procedure_match_live_addresses(geo_db):
    """Verify exact parity for plan scopes, name filters, procedure EXISTS, and cursor continuation."""
    from api.endpoint.npi import _name_like_clause, _nearby_cursor_filter
    from api.provider_geo_sql import fetch_nearby_batch, nearby_extra_clauses

    await _seed_plan_and_procedure_fixtures(geo_db.connection)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    member_sql = "SELECT npi FROM mrf.fixture_plan_members WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    proc_filter = (
        "EXISTS (SELECT 1 FROM mrf.pricing_provider_procedure AS pp "
        "WHERE pp.npi = a.npi AND pp.procedure_code = :procedure_code_0)"
    )
    name_clause = "\n AND " + _name_like_clause("d", "q")
    parity_cases = (
        ([], "", {"plan_scope_snapshot_keys_0": [1, 2]}),
        ([], "", {"plan_scope_snapshot_keys_0": [999]}),
        ([proc_filter], "", {"plan_scope_snapshot_keys_0": [1, 2], "procedure_code_0": 99213}),
        ([], name_clause, {"plan_scope_snapshot_keys_0": [1, 2], "q": "%provider 8%"}),
        ([], name_clause, {"plan_scope_snapshot_keys_0": [1, 2], "q": "%missing%"}),
        (
            [proc_filter],
            name_clause,
            {"plan_scope_snapshot_keys_0": [1, 2], "procedure_code_0": 99213, "q": "%provider 1%"},
        ),
    )
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None
        for filters, ilike, extra_parameters in parity_cases:
            await _assert_projected_plan_case(read, search, member_sql, filters, ilike, extra_parameters)
        extra_clause, _ = nearby_extra_clauses([], member_sql, 0)
        parameters_by_name = {**_CHICAGO, "radius": 25.0, "plan_scope_snapshot_keys_0": [1, 2]}
        proj_nearby = replace(_query(search, extra_clause=extra_clause), plan_member_sql=member_sql)
        first_rows = await read.all(
            text(build_native_nearby_sql(proj_nearby, use_search_page=True)), limit=200, **parameters_by_name
        )
        all_ids = list(
            dict.fromkeys((entry._mapping["npi_code"], entry._mapping["address_key"]) for entry in first_rows)
        )
        second_row = next(
            entry._mapping
            for entry in first_rows
            if (entry._mapping["npi_code"], entry._mapping["address_key"]) == all_ids[1]
        )
        cursor_clause, cursor_params = _nearby_cursor_filter(
            (float(second_row["cursor_distance_meters"]), int(second_row["npi_code"]), str(second_row["address_key"]))
        )
        continued = await fetch_nearby_batch(
            read,
            proj_nearby,
            cursor_clause,
            {**parameters_by_name, **cursor_params, "limit": 20},
            {"use_search_page": True, "legacy_page_clauses": None},
            is_requested_continuation=True,
        )
        continued_ids = list(
            dict.fromkeys((entry._mapping["npi_code"], entry._mapping["address_key"]) for entry in continued)
        )
        assert len(all_ids) >= 4 and continued_ids == all_ids[2:]


async def _seed_stale_claims_fixtures(connection):
    await connection.execute("""
        ALTER TABLE mrf.entity_address_unified
            ADD COLUMN procedures_array integer[] DEFAULT '{}',
            ADD COLUMN medications_array integer[] DEFAULT '{}';
        UPDATE mrf.entity_address_unified SET procedures_array = ARRAY[99213] WHERE npi = 4;
        UPDATE mrf.entity_address_unified SET medications_array = ARRAY[5001] WHERE npi = 6;
        CREATE TABLE mrf.pricing_provider_procedure (npi bigint, year integer, procedure_code bigint);
        INSERT INTO mrf.pricing_provider_procedure VALUES (2, 2024, 99213), (8, 2023, 99213);
        CREATE TABLE mrf.pricing_provider_prescription (
            npi bigint, year integer, rx_code_system varchar, rx_code varchar
        );
        INSERT INTO mrf.pricing_provider_prescription VALUES
            (2, 2024, 'HP_RX_CODE', '05001'), (10, 2023, 'HP_RX_CODE', '5001');
    """)


@pytest.mark.asyncio
async def test_claims_code_filters_preserve_stale_array_and_year_parity(geo_db):
    """Preserve exact array-or-year parity when claims tables diverge from stored arrays."""
    from api.provider_geo_search import nearby_search_fields
    from api.provider_geo_sql import nearby_claims_code_filters, nearby_extra_clauses

    await _seed_stale_claims_fixtures(geo_db.connection)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    capabilities_by_name = {
        "npi_procedures_array_available": True,
        "npi_medications_array_available": True,
        "pricing_provider_procedure_available": True,
        "pricing_provider_prescription_available": True,
    }
    proc_clauses, proc_params = nearby_claims_code_filters(
        procedure_codes=[99213],
        medication_codes=[],
        filter_year=2024,
        capabilities_by_name=capabilities_by_name,
        is_verified_reader=False,
    )
    med_clauses, med_params = nearby_claims_code_filters(
        procedure_codes=[],
        medication_codes=[5001],
        filter_year=2024,
        capabilities_by_name=capabilities_by_name,
        is_verified_reader=False,
    )
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None
        for clauses, extra_params, expected_npis in (
            (proc_clauses, proc_params, {2, 4}),
            (med_clauses, med_params, {2, 6}),
        ):
            extra_clause, _ = nearby_extra_clauses(clauses, None, len(clauses))
            assert nearby_search_fields(None, search, extra_clause) == {"search_table_sql": None}
            live_nearby = _query(None, extra_clause=extra_clause)
            parameters_by_name = {**_CHICAGO, "radius": 25.0, **extra_params}
            matched = await read.all(text(build_native_nearby_sql(live_nearby)), limit=200, **parameters_by_name)
            assert {int(entry._mapping["npi_code"]) for entry in matched} == expected_npis
            assert (await read.all(text(build_native_nearby_count_sql(live_nearby)), **parameters_by_name))[0][
                0
            ] == len(expected_npis)


@pytest.mark.asyncio
async def test_zip5_valid_and_taxonomy_preserve_zcta5_parity(geo_db):
    """Precomputed zip5_valid and resolved taxonomy arrays match live ZCTA5 and InitPlan semantics."""
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE

    await geo_db.connection.execute("""
        CREATE SCHEMA tiger;
        CREATE TABLE tiger.zcta5 (zcta5ce varchar(5) NOT NULL);
        CREATE TABLE tiger.zcta5_child () INHERITS (tiger.zcta5);
        INSERT INTO tiger.zcta5_child VALUES ('60601'), ('60602');
        UPDATE mrf.entity_address_unified
           SET zip5 = CASE WHEN npi % 4 = 0 THEN '60601' WHEN npi % 4 = 1 THEN '99999' ELSE NULL END
         WHERE npi IS NOT NULL;
    """)
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "status"
    ] == "published"

    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_zip5_valid is True
        query_opt_by_name = {
            "taxonomy_conditions": "classification = :classification",
            "extra_clause": "\n AND d.entity_type_code = :entity_type_code",
            "primary_only": True,
        }
        live_nearby = replace(_query(None, **query_opt_by_name), geo_precision_clause=EXACT_GEO_PRECISION_CLAUSE)
        proj_nearby = replace(
            _query(search, **query_opt_by_name),
            geo_precision_clause=EXACT_GEO_PRECISION_CLAUSE,
            search_has_zip5_valid=True,
            use_resolved_taxonomy_arrays=True,
        )
        param_by_name = {
            **_CHICAGO,
            "radius": 25.0,
            "classification": "Family Medicine",
            "entity_type_code": 1,
            "_resolved_taxonomy_int_codes": [1],
            "_resolved_taxonomy_codes": ["207Q00000X"],
        }
        proj_count_sql = build_native_nearby_count_sql(proj_nearby)
        proj_page_sql = build_native_nearby_sql(proj_nearby, use_search_page=True)
        assert "a.zip5_valid" in proj_count_sql and "tiger.zcta5" not in proj_count_sql
        assert "a.zip5_valid" in proj_page_sql and "tiger.zcta5" not in proj_page_sql
        assert "FROM mrf.nucc_taxonomy" not in proj_count_sql

        live_count = (await read.all(text(build_native_nearby_count_sql(live_nearby)), **param_by_name))[0][0]
        proj_count = (await read.all(text(proj_count_sql), **param_by_name))[0][0]
        assert proj_count == live_count and proj_count > 0

        live_records = await read.all(text(build_native_nearby_sql(live_nearby)), limit=200, **param_by_name)
        proj_records = await read.all(text(proj_page_sql), limit=200, **param_by_name)
        live_ids = list(dict.fromkeys((rec._mapping["npi_code"], rec._mapping["address_key"]) for rec in live_records))
        proj_ids = list(dict.fromkeys((rec._mapping["npi_code"], rec._mapping["address_key"]) for rec in proj_records))
        assert proj_ids == live_ids
        assert all(npi_val % 4 != 1 for npi_val, _ in proj_ids)


@pytest.mark.asyncio
async def test_inline_source_count_matches_live_addresses_and_preserves_higher_count_office(geo_db):
    """Inline source_count matches entity_address_unified and keeps multi-source offices when primary has 1."""
    await geo_db.connection.execute("""
        UPDATE mrf.entity_address_unified
           SET source_count = CASE WHEN npi % 2 = 0 THEN 3 ELSE 1 END
         WHERE npi IS NOT NULL;
        INSERT INTO mrf.entity_address_unified
            (location_key, npi, address_key, lat, long, state_name, type, taxonomy_array, confidence_score, source_count)
        SELECT 'loc-4-low-count-primary', npi, address_key, lat, long, state_name, 'primary', taxonomy_array,
               confidence_score, 1
          FROM mrf.entity_address_unified
         WHERE location_key = 'loc-4-a';
    """)
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "status"
    ] == "published"
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_source_count is True
        parameters_by_name = {**_CHICAGO, "radius": 25.0}
        live_answers = await _answers(read, None, parameters_by_name, extra_clause="\n AND a.source_count >= 2")
        proj_answers = await _answers(read, search, parameters_by_name, extra_clause="\n AND a.source_count >= 2")
        assert proj_answers == live_answers
        assert live_answers[0] > 0
        assert any(identity[0][0] == 4 and identity[1][0] == "loc-4-a" for identity in proj_answers[1])


@pytest.mark.asyncio
async def test_shared_price_card_from_published_unplaced_office(geo_db, monkeypatch):
    """Read an unplaced service office through the real builder, factor membership and address evidence."""
    from api import plan_pricing_projection_contract as contract
    from api import ptg2_serving as serving
    from api.plan_pricing_geographic_cards import geographic_cards
    from api.plan_pricing_shared_providers import shared_geo_search
    from api.plan_pricing_shared_state import _StateWalk
    from tests.plan_pricing_geographic_factors_postgres_cases import _install_factors

    monkeypatch.setattr(contract, "SCHEMA", "mrf")
    monkeypatch.setattr(serving, "PTG2_SCHEMA", "mrf")
    await geo_db.connection.execute("""
        ALTER TABLE mrf.npi ADD COLUMN provider_middle_name text, ADD COLUMN provider_credential_text text;
        ALTER TABLE mrf.npi_taxonomy ADD COLUMN checksum bigint;
        ALTER TABLE mrf.nucc_taxonomy ADD COLUMN specialization text;
        ALTER TABLE mrf.entity_address_unified ADD COLUMN first_line text, ADD COLUMN second_line text,
            ADD COLUMN checksum bigint, ADD COLUMN city_name text, ADD COLUMN address_source_mask int,
            ADD COLUMN premise_key uuid;
        CREATE TABLE mrf.npi_address(npi bigint, address_key uuid, date_added date);
        CREATE TABLE mrf.mrf_address(npi bigint, address_key uuid, date_added date,
            source_issuer_names varchar[], source_import_ids varchar[], source_import_dates date[]);
        CREATE TABLE mrf.doctor_clinician_address(npi bigint, address_key uuid, updated_at timestamp);
        CREATE TABLE mrf.plan_pricing_provider_cell(npi bigint);
        INSERT INTO mrf.npi (npi,entity_type_code,provider_last_name) VALUES (101,1,'Example'),(102,1,'Other');
        INSERT INTO mrf.npi_taxonomy SELECT npi,'207X00000X','Y',npi FROM mrf.npi WHERE npi >= 101;
        INSERT INTO mrf.entity_address_unified
            (location_key, npi, address_key, state_code, postal_code, type, city_name, taxonomy_array, address_source_mask)
            SELECT npi::text, npi, md5(npi::text)::uuid, 'il', '60601-1234', 'site', 'Chicago', ARRAY[0], 1
              FROM mrf.npi WHERE npi >= 101;
        INSERT INTO mrf.npi_address SELECT npi, address_key, current_date
          FROM mrf.entity_address_unified WHERE npi = 101;
    """)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    projection_id = uuid4().hex + uuid4().hex
    selection = SimpleNamespace(pricing_projection_id=projection_id)
    request_by_field = {"code_system": "CPT", "code": "27447"}
    async with geo_db.engine.connect() as connection:
        await _install_factors(connection, "mrf", projection_id)
        search = await shared_geo_search(connection)
        assert search is not None and search.has_state_index and search.has_zip_index
        walk = _StateWalk(connection, search, "IL", request_by_field)
        assert (await walk.npis(after=100, limit=3)).tolist() == [101, 102]
        candidates, cards = await geographic_cards(
            connection, selection, ("CPT", "27447"), ["60601"], (0,), request_by_field, 3
        )
        assert candidates.total_lower_bound == 1
        assert [(card["npi"], card["city"], card["state"], card["zip5"]) for card in cards] == [
            (101, "Chicago", "IL", "60601")
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lookups_per_mile", "local_pk_max_rows"),
    [(0.0, 20_000), (0.0, 0), (1_000.0, 20_000)],
)
async def test_unscoped_name_search_postgres_parity(geo_db, monkeypatch, lookups_per_mile, local_pk_max_rows):
    """Tokenized, short, dense-metro trigram, and uncounted unscoped name searches match live addresses."""
    from api import provider_geo_scope_sql
    from api.endpoint.npi import _nearby_name_filter_clause
    from api.provider_geo_sql import fetch_nearby_batch

    monkeypatch.setattr(provider_geo_scope_sql, "_NPI_LOOKUPS_PER_MILE", lookups_per_mile)
    monkeypatch.setattr(provider_geo_scope_sql, "_LOCAL_PK_PROBE_MAX_ROWS", local_pk_max_rows)
    await geo_db.connection.execute("""
        UPDATE mrf.npi SET provider_first_name = 'David', provider_last_name = 'Adams' WHERE npi = 2;
        UPDATE mrf.npi SET provider_first_name = 'Adam', provider_last_name = 'David' WHERE npi = 4;
        UPDATE mrf.npi SET provider_first_name = 'David', provider_last_name = 'Smith' WHERE npi = 6;
        UPDATE mrf.npi SET provider_last_name = NULL, provider_organization_name = 'ST. LUKE''S CLINIC' WHERE npi = 8;
        UPDATE mrf.npi SET provider_last_name = NULL, provider_organization_name = 'Urgent Care Center' WHERE npi = 10;
        UPDATE mrf.npi SET provider_last_name = NULL, provider_organization_name = 'St Joseph Clinic' WHERE npi = 12;
    """)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    cases = (("St ", {8, 12}), ("St luke", {8}), ("David a", {2, 4}), ("Urgent Care", {10}), ("NoSuchClinic", set()))
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_npi_index
        for raw_query, expected_npis in cases:
            ilike_clause, name_params, has_trigram = _nearby_name_filter_clause("d", raw_query)
            extra = "\n AND a.confidence_score >= 45"
            params_by_name = {**_CHICAGO, "radius": 25.0, **name_params}
            live_q = _query(None, extra_clause=extra, ilike_clause=ilike_clause)
            proj_q = replace(
                _query(search, extra_clause=extra, ilike_clause=ilike_clause), name_has_trigram=has_trigram
            )
            live_total = (await read.all(text(build_native_nearby_count_sql(live_q)), **params_by_name))[0][0]
            proj_total = (await read.all(text(build_native_nearby_count_sql(proj_q)), **params_by_name))[0][0]
            assert proj_total == live_total == len(expected_npis), raw_query
            counted_rows = await read.all(
                text(build_native_nearby_sql(proj_q, use_search_page=True)), limit=50, **params_by_name
            )
            assert {int(entry._mapping["npi_code"]) for entry in counted_rows} == expected_npis
            assert page_total(counted_rows) == (len(expected_npis) if expected_npis else None)
            uncounted_q = replace(proj_q, include_total=False)
            uncounted_rows = await fetch_nearby_batch(
                read,
                uncounted_q,
                "",
                {**params_by_name, "limit": 50},
                {"use_search_page": True, "legacy_page_clauses": None},
                is_requested_continuation=False,
            )
            assert {int(entry._mapping["npi_code"]) for entry in uncounted_rows} == expected_npis
            assert page_total(uncounted_rows) is None


@pytest.mark.asyncio
async def test_null_confidence_score_ranks_below_zero_on_live_and_projected_reads(geo_db):
    """Preserve NULL confidence_score in provider_geo_search so live and projected tie-breaks agree."""
    await geo_db.connection.execute("""
        UPDATE mrf.entity_address_unified SET type = 'primary', confidence_score = NULL WHERE location_key = 'loc-4-a';
        INSERT INTO mrf.entity_address_unified
            (location_key, npi, address_key, lat, long, state_name, type, taxonomy_array, confidence_score, source_count)
        SELECT 'loc-4-zero', npi, address_key, lat, long, state_name, 'secondary', taxonomy_array, 0, source_count
          FROM mrf.entity_address_unified
         WHERE location_key = 'loc-4-a';
    """)
    await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True)
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_address_score
        params_by_name = {**_CHICAGO, "radius": 25.0}
        live = await _answers(read, None, params_by_name, extra_clause="\n AND a.npi = 4")
        projected = await _answers(read, search, params_by_name, extra_clause="\n AND a.npi = 4")
        assert projected == live
        assert live[1][0][1][0] == "loc-4-zero"


@pytest.mark.asyncio
async def test_validate_projection_counts_rejects_corrupt_identities_and_locations(geo_db):
    """Parallel GROUP BY validation catches duplicate/null location_key and mismatched shares_identity."""
    conn = geo_db.connection
    probe = "mrf.validation_probe"
    await conn.execute(
        f"CREATE TABLE {probe} (npi bigint, address_key uuid, location_key text, shares_identity boolean)"
    )
    addr_a, addr_b = UUID(int=1), UUID(int=2)
    await conn.execute(
        f"INSERT INTO {probe} VALUES ($1, $2, 'k1', false), ($3, $4, 'k2', true), ($3, $4, 'k3', true)",
        10,
        addr_a,
        20,
        addr_b,
    )
    valid = await builder._validate_projection_counts(conn, probe)
    assert valid == {"row_count": 3, "identity_count": 2, "location_count": 3, "split_identity_count": 2}

    # Corrupt shares_identity on single-row identity -> rejected.
    await conn.execute(f"UPDATE {probe} SET shares_identity = true WHERE location_key = 'k1'")
    with pytest.raises(builder.ProviderGeoSearchError, match="shared-identity flags"):
        await builder._validate_projection_counts(conn, probe)
    await conn.execute(f"UPDATE {probe} SET shares_identity = false WHERE location_key = 'k1'")

    # Corrupt shares_identity on multi-row identity (NULL or false) -> rejected.
    await conn.execute(f"UPDATE {probe} SET shares_identity = NULL WHERE location_key = 'k2'")
    with pytest.raises(builder.ProviderGeoSearchError, match="shared-identity flags"):
        await builder._validate_projection_counts(conn, probe)
    await conn.execute(f"UPDATE {probe} SET shares_identity = true WHERE location_key = 'k2'")

    # NULL location_key -> rejected (tested before duplicate case so both branches are independent).
    await conn.execute(f"UPDATE {probe} SET location_key = NULL WHERE location_key = 'k1'")
    with pytest.raises(builder.ProviderGeoSearchError, match="one row per location"):
        await builder._validate_projection_counts(conn, probe)
    await conn.execute(f"UPDATE {probe} SET location_key = 'k1' WHERE location_key IS NULL")

    # Duplicate location_key -> rejected.
    await conn.execute(f"UPDATE {probe} SET location_key = 'k2' WHERE location_key = 'k3'")
    with pytest.raises(builder.ProviderGeoSearchError, match="one row per location"):
        await builder._validate_projection_counts(conn, probe)


@pytest.mark.asyncio
async def test_duplicate_zcta_stage_rows_never_multiply_projected_rows(geo_db):
    """Deduplicated LEFT JOIN zcta_codes preserves exact row count even if stage contains duplicates."""
    conn = geo_db.connection
    await conn.execute("UPDATE mrf.entity_address_unified SET zip5 = '60601' WHERE location_key = 'loc-1-a'")
    await builder._load_rows(conn, "mrf", "dup_zcta_load", uses_service_locations=True)
    await conn.execute("INSERT INTO mrf.dup_zcta_load_zcta VALUES ('60601'), ('60601')")
    await conn.execute(builder._projection_sql("mrf", "dup_zcta_load", "dup_zcta_out", uses_service_locations=True))
    count = await conn.fetchval("SELECT count(*) FROM mrf.dup_zcta_out WHERE location_key = 'loc-1-a'")
    is_valid = await conn.fetchval("SELECT zip5_valid FROM mrf.dup_zcta_out WHERE location_key = 'loc-1-a'")
    assert count == 1 and is_valid is True


_CLAIMS_FIXTURE_SQL = """
ALTER TABLE mrf.entity_address_unified
    ADD COLUMN procedures_array integer[] DEFAULT ARRAY[0]::integer[],
    ADD COLUMN medications_array integer[] DEFAULT ARRAY[0]::integer[],
    ADD COLUMN entity_type varchar(32) DEFAULT 'npi';
CREATE TABLE mrf.pricing_provider_procedure (
    npi bigint NOT NULL,
    year integer NOT NULL,
    procedure_code integer NOT NULL,
    PRIMARY KEY (npi, year, procedure_code)
);
CREATE INDEX pricing_provider_proc_year_npi_idx
    ON mrf.pricing_provider_procedure USING btree (year, procedure_code, npi);
CREATE TABLE mrf.pricing_provider_prescription (
    npi bigint NOT NULL,
    year integer NOT NULL,
    rx_code_system varchar(32) NOT NULL,
    rx_code varchar(64) NOT NULL,
    PRIMARY KEY (npi, year, rx_code_system, rx_code)
);
CREATE INDEX pricing_provider_rx_year_code_idx
    ON mrf.pricing_provider_prescription USING btree (year, rx_code_system, rx_code);
CREATE INDEX entity_address_unified_idx_procedures_array
    ON mrf.entity_address_unified USING gin (procedures_array gin__int_ops)
    WHERE ((type)::text = 'primary'::text);
CREATE INDEX entity_address_unified_idx_medications_array
    ON mrf.entity_address_unified USING gin (medications_array gin__int_ops)
    WHERE ((type)::text = 'primary'::text);
INSERT INTO mrf.npi (npi, entity_type_code, provider_last_name)
VALUES (301, 1, 'SecondaryOnly'), (302, 1, 'FacilityMatch'), (303, 1, 'FacilityStale');
INSERT INTO mrf.entity_address_unified
    (location_key, npi, address_key, lat, long, state_name, type, entity_type,
     taxonomy_array, procedures_array, medications_array, confidence_score, source_count)
VALUES
    ('loc-301-sec', 301, '00000000-0000-0000-0000-000000000301', 41.881, -87.631, 'IL',
     'secondary', 'npi', ARRAY[1], ARRAY[1654637488], ARRAY[0], 70, 1),
    ('loc-302-fa', 302, '00000000-0000-0000-0000-000000000302', 41.882, -87.632, 'IL',
     'site', 'facility_anchor', ARRAY[1], ARRAY[0], ARRAY[0], 70, 1),
    ('loc-303-fa', 303, '00000000-0000-0000-0000-000000000303', 41.883, -87.633, 'IL',
     'site', 'facility_anchor', ARRAY[1], ARRAY[0], ARRAY[0], 70, 1);
UPDATE mrf.entity_address_unified
   SET type = 'primary', procedures_array = ARRAY[1654637488], medications_array = ARRAY[1003287471]
 WHERE npi = 2;
UPDATE mrf.entity_address_unified
   SET type = 'primary', procedures_array = ARRAY[1654637488]
 WHERE npi IN (4, 6);
UPDATE mrf.entity_address_unified
   SET type = 'primary', procedures_array = ARRAY[20202]
 WHERE npi = 8;
UPDATE mrf.entity_address_unified
   SET type = 'primary', medications_array = ARRAY[1003287471]
 WHERE npi IN (10, 12);
INSERT INTO mrf.pricing_provider_procedure (npi, year, procedure_code) VALUES
    (2, 2024, 1654637488), (4, 2023, 1654637488), (301, 2023, 1654637488),
    (302, 2024, 1654637488), (303, 2023, 1654637488), (8, 2024, 1654637488), (8, 2023, 20202);
INSERT INTO mrf.pricing_provider_prescription (npi, year, rx_code_system, rx_code) VALUES
    (2, 2023, 'HP_RX_CODE', '1003287471'), (10, 2023, 'HP_RX_CODE', '1003287471');
ANALYZE mrf.entity_address_unified;
ANALYZE mrf.pricing_provider_procedure;
ANALYZE mrf.pricing_provider_prescription;
"""
_CLAIMS_CAPS_BY_NAME = {
    "npi_procedures_array_available": True,
    "npi_medications_array_available": True,
    "pricing_provider_procedure_available": True,
    "pricing_provider_prescription_available": True,
}
_CLAIMS_PARITY_CASES = (
    ("single_proc_2024", (1654637488,), (), 2024, "", 45, {2, 4, 6, 8, 301, 302}),
    ("multi_proc_asymmetric", (1654637488, 20202), (), 2024, "", 45, {8}),
    ("single_med_2024", (), (1003287471,), 2024, "", 45, {2, 10, 12}),
    ("proc_and_med_2024", (1654637488,), (1003287471,), 2024, "", 45, {2}),
    ("proc_zero_matches", (999999999,), (), 2024, "", 45, set()),
    ("proc_with_name", (1654637488,), (), 2024, "FacilityMatch", 45, {302}),
    ("proc_low_score", (1654637488,), (), 2024, "", 0, {2, 4, 6, 8, 301, 302}),
)


def _collect_plan_nodes(plan_node: dict) -> list[dict]:
    """Flatten a PostgreSQL EXPLAIN (FORMAT JSON) plan tree into a preorder node list."""
    nodes = [plan_node]
    for child in plan_node.get("Plans") or ():
        nodes.extend(_collect_plan_nodes(child))
    return nodes


def _build_claims_test_queries(search, case_spec):
    from api.endpoint.npi import _nearby_name_filter_clause
    from api.provider_geo_claims_sql import resolve_nearby_claims_filters
    from api.provider_geo_sql import nearby_extra_clauses

    _name, proc_codes, med_codes, year_val, raw_q, min_score, _expected = case_spec
    claims_clauses, code_params, claims_scope = resolve_nearby_claims_filters(
        procedure_codes=proc_codes,
        medication_codes=med_codes,
        filter_year=year_val,
        capabilities_by_name=_CLAIMS_CAPS_BY_NAME,
        is_verified_reader=False,
        address_table_sql="mrf.entity_address_unified",
        is_unified_geo=True,
    )
    ilike_clause, name_params, has_trigram = _nearby_name_filter_clause("d", raw_q) if raw_q else ("", {}, True)
    extra_clause, _ = nearby_extra_clauses(
        ["d.entity_type_code = :entity_type_code", *claims_clauses, f"a.confidence_score >= {min_score}"], None, 0
    )
    params_by_name = {**_CHICAGO, "radius": 25.0, "entity_type_code": 1, **code_params, **name_params}
    live_q = _query(None, extra_clause=extra_clause, ilike_clause=ilike_clause)
    proj_q = replace(
        _query(search, extra_clause=extra_clause, ilike_clause=ilike_clause),
        claims_scope=claims_scope,
        name_has_trigram=has_trigram,
    )
    return live_q, proj_q, params_by_name


async def _verify_claims_cursor_continuation(read, proj_q, params_by_name, expected_ids):
    from api.endpoint.npi import _nearby_cursor_filter
    from api.provider_geo_sql import fetch_nearby_batch

    first_two = await fetch_nearby_batch(
        read,
        replace(proj_q, include_total=False),
        "",
        {**params_by_name, "limit": 2},
        {"use_search_page": True, "legacy_page_clauses": None},
        is_requested_continuation=False,
    )
    first_ids = list(dict.fromkeys((rec._mapping["npi_code"], rec._mapping["address_key"]) for rec in first_two))
    last_map = first_two[-1]._mapping
    cursor_clause, cursor_params = _nearby_cursor_filter(
        (float(last_map["cursor_distance_meters"]), int(last_map["npi_code"]), str(last_map["address_key"]))
    )
    rest_rows = await fetch_nearby_batch(
        read,
        replace(proj_q, include_total=False),
        cursor_clause,
        {**params_by_name, **cursor_params, "limit": 50},
        {"use_search_page": True, "legacy_page_clauses": None},
        is_requested_continuation=True,
    )
    rest_ids = list(dict.fromkeys((rec._mapping["npi_code"], rec._mapping["address_key"]) for rec in rest_rows))
    assert first_ids + rest_ids == expected_ids


@pytest.mark.asyncio
@pytest.mark.parametrize("lookups_per_mile", [1_000.0, 0.0])
async def test_claims_code_geo_postgres_parity_and_cursor_continuation(geo_db, monkeypatch, lookups_per_mile):
    """Claims-code projection matches live entity_address_unified across all edge cases and regimes."""
    from api import provider_geo_scope_sql

    monkeypatch.setattr(provider_geo_scope_sql, "_NPI_LOOKUPS_PER_MILE", lookups_per_mile)
    await geo_db.connection.execute(_CLAIMS_FIXTURE_SQL)
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "status"
    ] == "published"
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_npi_index
        for case_spec in _CLAIMS_PARITY_CASES:
            case_name, expected_npis = case_spec[0], case_spec[-1]
            live_q, proj_q, params_by_name = _build_claims_test_queries(search, case_spec)
            live_total = (await read.all(text(build_native_nearby_count_sql(live_q)), **params_by_name))[0][0]
            proj_total = (await read.all(text(build_native_nearby_count_sql(proj_q)), **params_by_name))[0][0]
            assert proj_total == live_total, case_name
            live_page = await read.all(text(build_native_nearby_sql(live_q)), limit=200, **params_by_name)
            proj_page = await read.all(
                text(build_native_nearby_sql(proj_q, use_search_page=True)), limit=200, **params_by_name
            )
            live_ids = list(dict.fromkeys((rec._mapping["npi_code"], rec._mapping["address_key"]) for rec in live_page))
            proj_ids = list(dict.fromkeys((rec._mapping["npi_code"], rec._mapping["address_key"]) for rec in proj_page))
            assert proj_ids == live_ids and {npi_val for npi_val, _ in proj_ids} == expected_npis, case_name
            assert 303 not in {npi_val for npi_val, _ in proj_ids}
            assert page_total(proj_page) == (proj_total if proj_page else None)
            if case_name == "single_proc_2024":
                await _verify_claims_cursor_continuation(read, proj_q, params_by_name, proj_ids)


@pytest.mark.asyncio
async def test_claims_code_geo_explain_plan_regression_guard(geo_db, monkeypatch):
    """Guard EXPLAIN (ANALYZE, FORMAT JSON) against raw entity_address_unified geo scans and over-cap GIN scans."""
    from api import provider_geo_claims_sql, provider_geo_scope_sql

    await geo_db.connection.execute(_CLAIMS_FIXTURE_SQL)
    assert (await builder.rebuild_provider_geo_search(geo_db.connection, uses_service_locations=True))[
        "status"
    ] == "published"
    await geo_db.connection.execute("ANALYZE mrf.provider_geo_search_g1")
    async with geo_db.engine.connect() as connection:
        read = _ReadConnection(connection)
        search = await _lookup(read)
        assert search is not None and search.has_npi_index
        _live_q, proj_q, params_by_name = _build_claims_test_queries(search, _CLAIMS_PARITY_CASES[0])
        params_by_name = {**params_by_name, "limit": 15}

        monkeypatch.setattr(provider_geo_scope_sql, "_NPI_LOOKUPS_PER_MILE", 1_000.0)
        await connection.execute(text("SET LOCAL enable_seqscan = off"))
        under_plan = (
            await read.all(
                text(f"EXPLAIN (ANALYZE, FORMAT JSON) {build_native_nearby_sql(proj_q, use_search_page=True)}"),
                **params_by_name,
            )
        )[0][0]
        await connection.execute(text("SET LOCAL enable_seqscan = on"))
        under_nodes = _collect_plan_nodes(under_plan[0]["Plan"])
        assert any(
            node.get("Index Name") == "provider_geo_search_g1_npi_def45" and node.get("Actual Loops", 0) > 0
            for node in under_nodes
        )
        assert not any(
            node.get("Relation Name") == "entity_address_unified"
            and node.get("Node Type") == "Seq Scan"
            and node.get("Actual Loops", 0) > 0
            for node in under_nodes
        )

        monkeypatch.setattr(provider_geo_scope_sql, "_NPI_LOOKUPS_PER_MILE", 0.0)
        monkeypatch.setattr(provider_geo_claims_sql, "_CLAIMS_ARRAY_UNION_CAP", 1)
        over_plan = (
            await read.all(
                text(f"EXPLAIN (ANALYZE, FORMAT JSON) {build_native_nearby_count_sql(proj_q)}"),
                **params_by_name,
            )
        )[0][0]
        over_nodes = _collect_plan_nodes(over_plan[0]["Plan"])
        assert any(node.get("Node Type") == "Hash Join" and node.get("Join Type") == "Full" for node in over_nodes)
        assert any(
            node.get("Relation Name") == "provider_geo_search_g1" and node.get("Actual Loops", 0) > 0
            for node in over_nodes
        )
        assert not any(
            node.get("Index Name") == "entity_address_unified_idx_procedures_array" and node.get("Actual Loops", 0) > 0
            for node in over_nodes
        )
