# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify bounded narrow search preparation against independently read compact offices."""

import copy
import json
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

from api import network_compact_address
from api.network_address_scope import network_address_read_scope, scoped_address_parameters, scoped_address_relation_sql
from api.network_compact_address import compact_address_native_sql, compact_city_page, compact_city_search_relation
from api.provider_list_sql import _address_zip5_filter
from db.models import EntityAddressUnified
from process import network_geo_search as search
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_geo_search_candidate,
)
from process.network_membership_copy import MembershipCopyTarget
from tests.network_compact_address_postgres_support import _lookup_manifest
from tests.test_network_compact_address_postgres import compact_db as compact_db
from tests.test_network_membership_slices_postgres import slice_db as slice_db


@pytest.mark.asyncio
async def test_search_keyset_reuses_direct_range_shape_after_first_batch():
    candidate_id = str(UUID(int=1))
    namespace = "network_candidate_" + UUID(candidate_id).hex
    layout = CompactNetworkLayout(
        CompactAddressRelation(namespace, "network_slice_ref"),
        CompactAddressRelation("address_source", "entity_address_unified"),
        (CompactEdgeArtifact(candidate_id, namespace),),
    )
    connection = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"last_key": "office-a", "row_count": 2, "differs": False},
                {"last_key": "office-b", "row_count": 1, "differs": False},
                {"last_key": None, "row_count": 0, "differs": False},
            ]
        )
    )
    assert await search._insert_projection(connection, '"candidate".network_geo_search', layout) == 3
    first, second, final = connection.fetchrow.await_args_list
    assert "WHERE $1::text IS NULL" in first.args[0]
    assert "WHERE edge.location_key>$1::text" in second.args[0]
    assert "a.location_key=networks.location_key" in second.args[0]
    assert "IS NULL OR" not in second.args[0] and second.args[0] == final.args[0]
    assert first.args[1:] == (None, UUID(candidate_id))
    assert second.args[1:] == ("office-a", UUID(candidate_id))


def test_batch_ctes_defers_hash_and_batches_address_keys():
    first_id, second_id = str(UUID(int=1)), str(UUID(int=2))
    first_ns, second_ns = "network_candidate_" + UUID(first_id).hex, "network_candidate_" + UUID(second_id).hex
    layout = CompactNetworkLayout(
        CompactAddressRelation(second_ns, "network_slice_ref"),
        CompactAddressRelation("address_source", "entity_address_unified"),
        (CompactEdgeArtifact(first_id, first_ns), CompactEdgeArtifact(second_id, second_ns)),
        CompactAddressRelation(second_ns, "entity_address_unified"),
    )
    ctes = search._batch_ctes(layout, has_after=True)
    assert ctes.count("sha256(convert_to(") == 1
    assert "FROM (SELECT location_key FROM (" in ctes
    assert ctes.count("a.location_key=ANY(ka.keys)") == 2
    assert "JOIN addr_page a ON a.location_key=networks.location_key" in ctes


@pytest.mark.asyncio
async def test_search_generic_plan_uses_edge_range_and_exact_address_lookup(search_db):
    db, layout = search_db, search_db.second_layout
    base = search._qualified(layout.base)
    fields = ",".join(
        "'seek-'||lpad(sequence::text,5,'0')" if column.name == "location_key" else 'a."' + column.name + '"'
        for column in EntityAddressUnified.__table__.columns
    )
    await db.connection.execute(
        f"INSERT INTO {base} SELECT {fields} FROM generate_series(1,6000) sequence "
        f"CROSS JOIN (SELECT * FROM ONLY {base} ORDER BY location_key LIMIT 1) a"
    )
    await db.connection.execute(f"ANALYZE {base}")
    artifact = layout.artifacts[0]
    edge = '"' + artifact.schema_name + '".network_office_edge'
    await db.connection.execute(
        f"INSERT INTO {edge} SELECT slice_id,'seek-'||lpad(sequence::text,5,'0') "
        f"FROM (SELECT slice_id FROM {edge} ORDER BY slice_id LIMIT 1) selected "
        "CROSS JOIN generate_series(1,6000) sequence"
    )
    await db.connection.execute(f"ANALYZE {edge}")
    await db.connection.execute("SET LOCAL plan_cache_mode='force_generic_plan'")
    ctes = search._batch_ctes(layout, has_after=True)
    kinds = ",".join(("text", *("uuid" for _ in layout.artifacts)))
    await db.connection.execute(f"PREPARE search_keyset({kinds}) AS WITH {ctes} SELECT location_key FROM expected")
    prepared_arguments = ",".join(
        ("'seek-04000'", *("'" + artifact.candidate_id + "'" for artifact in layout.artifacts))
    )
    explained = json.loads(
        await db.connection.fetchval(
            f"EXPLAIN(ANALYZE,BUFFERS,VERBOSE,FORMAT JSON) EXECUTE search_keyset({prepared_arguments})"
        )
    )
    pending_nodes, nodes = [explained[0]["Plan"]], []
    while pending_nodes:
        plan_node = pending_nodes.pop()
        nodes.append(plan_node)
        pending_nodes.extend(plan_node.get("Plans", ()))
    assert any(
        node.get("Relation Name") == "network_office_edge" and "> $1" in node.get("Index Cond", "") for node in nodes
    ), json.dumps(explained)
    assert any(
        node.get("Schema") == layout.base.schema_name
        and node.get("Relation Name") == layout.base.table_name
        and "location_key" in node.get("Index Cond", "")
        and " = " in node["Index Cond"]
        for node in nodes
    ), json.dumps(explained)
    await db.connection.execute("DEALLOCATE search_keyset")


@pytest.fixture
async def search_db(compact_db):
    db = compact_db
    layout = db.second_layout
    entry = await db.connection.fetchrow(
        f'SELECT * FROM "{db.source_schema}".network_membership_candidate WHERE schema_name=$1',
        layout.ref_map.schema_name,
    )
    db.search_target = MembershipCopyTarget(**{field: str(entry[field]) for field in search._SCOPE_FIELDS})
    async with db.connection.transaction():
        await db.connection.execute("SET LOCAL work_mem='64MB'")
        await db.connection.execute("SET LOCAL temp_file_limit='256MB'")
        await db.connection.execute("SET LOCAL statement_timeout='60s'")
        await db.connection.execute("SET LOCAL jit=off")
        for relation in (layout.base, layout.custom):
            await db.connection.execute(
                f"UPDATE {search._qualified(relation)} SET lat=0,long=0,address_key='00000000-0000-0000-0000-000000000001',taxonomy_array=ARRAY[1],state_name='AA'"
            )
        await db.connection.execute(
            f"UPDATE {search._qualified(layout.custom)} SET lat=70,address_precision='city_zip',state_name='BB' WHERE location_key=$1",
            db.keys[0],
        )
        yield db


def _candidate(target, layout, descriptor):
    """Shape the published candidate row: its scope and the named search and edge inputs."""
    return {
        **{field: getattr(target, field) for field in search._SCOPE_FIELDS},
        "validation_json": {
            "serving_readiness": {
                "geo_search": descriptor,
                "edge_artifacts": [asdict(artifact) for artifact in layout.artifacts],
            },
        },
    }


@pytest.mark.asyncio
async def test_bounded_search_matches_full_compact_rows_and_custom_precedence(search_db, monkeypatch):
    db = search_db
    monkeypatch.setattr(search, "_BATCH_ROWS", 1)
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, db.second_layout)
    columns = ",".join("a." + column for column in search._LOCATION_COLUMNS)
    relation, arguments = compact_address_native_sql(db.second_layout, first_parameter=1, visible_membership_sql="TRUE")
    expected = await db.connection.fetch(
        f"SELECT {columns},{search._GEO} AS geo,a.canonical_network_ids,"
        "COALESCE(a.confidence_score,0)::smallint AS max_network_score,"
        "array_fill(COALESCE(a.confidence_score,0)::smallint,ARRAY[cardinality(a.canonical_network_ids)]) AS network_scores,"
        "NULL::integer AS entity_type_code,NULL::integer[] AS primary_taxonomy_array,"
        "false AS npi_exists,true AS zip5_valid,"
        "a.address_key AS office_key,false AS shares_office,NULL::text[] AS office_location_keys "
        f"FROM {relation} a WHERE cardinality(a.canonical_network_ids)>0 ORDER BY a.location_key",
        *arguments,
    )
    actual = await db.connection.fetch(
        f'SELECT * FROM "{db.search_target.schema_name}".{search.TABLE} ORDER BY location_key'
    )
    assert actual == expected and descriptor["row_count"] == len(expected) == 2
    assert actual[0]["lat"] == 70 and actual[0]["state_name"] == "BB"
    assert actual[0]["canonical_network_ids"] == [7, 42]
    assert len(actual[0]) == len(search._LOCATION_COLUMNS) + 11
    candidate = _candidate(db.search_target, db.second_layout, descriptor)
    assert search.geo_search_receipt(candidate) == descriptor
    assert search.geo_search_relation(candidate) == CompactAddressRelation(db.search_target.schema_name, search.TABLE)
    assert await db.connection.fetchval("SHOW work_mem") == "64MB"
    assert await db.connection.fetchval("SHOW temp_file_limit") == "256MB"


@pytest.mark.asyncio
async def test_search_rows_are_stored_in_spatial_order(search_db):
    """Neighbouring offices share heap pages: rows are written in geohash order and the staging heap is gone."""
    db = search_db
    await search.prepare_network_geo_search(db.connection, db.search_target, db.second_layout)
    table = f'"{db.search_target.schema_name}".{search.TABLE}'
    stored_keys = await db.connection.fetchval(f"SELECT array_agg(location_key ORDER BY ctid) FROM {table}")
    spatial_keys = await db.connection.fetchval(
        f'SELECT array_agg(location_key ORDER BY ST_GeoHash(geo::geometry) COLLATE "C",location_key COLLATE "C") FROM {table}'
    )
    assert stored_keys == spatial_keys and len(stored_keys) == 2
    assert stored_keys != sorted(stored_keys)
    assert await db.connection.fetchval("SELECT to_regclass($1)", table + "_staged") is None


@pytest.mark.asyncio
async def test_published_city_search_preserves_inferred_and_non_geocoded_offices(search_db):
    db, layout = search_db, search_db.second_layout
    await db.connection.execute(f"UPDATE {search._qualified(layout.base)} SET city_name='EXAMPLE CITY'")
    await db.connection.execute(
        f"""UPDATE {search._qualified(layout.custom)}
        SET city_name='EXAMPLE CITY',npi=NULL,inferred_npi=2222222222,lat=NULL,long=NULL,type='secondary'
        WHERE location_key=$1""",
        db.keys[2],
    )
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, layout)
    candidate = _candidate(db.search_target, layout, descriptor)
    assert bind_compact_geo_search_candidate(layout, candidate).city_search is None
    candidate["validation_json"]["serving_readiness"]["city_search"] = True
    projected = bind_compact_geo_search_candidate(layout, candidate)
    relation_name = search._qualified(projected.city_search)
    index_names = {index["name"] for index in await search._index_records(db.connection, relation_name)}
    assert search._CITY_INDEX in index_names
    assert search._CITY_INDEX not in {index["name"] for index in descriptor["indexes"]}

    for network_ids, expected_npis in (((42,), []), ((42, 99), [2222222222]), ((99,), [2222222222]), ((88,), [])):
        await _assert_published_city_search(db.connection, projected, network_ids, expected_npis)


_EVERY_TAXONOMY = "CROSS JOIN (SELECT ARRAY(SELECT generate_series(0, 9)) AS int_codes) AS q"
_SEARCH_CLAUSES = ["c.taxonomy_array && q.int_codes", "c.type IN ('primary','secondary','practice','site')"]


async def _union_page_npis(connection, layout, network_ids):
    """Run the search page and the ordinary page as the two arms of one statement, as a provider list does."""
    key_ctes, page_sql, fallback = network_compact_address.compact_network_search_page(
        layout, network_ids, _SEARCH_CLAUSES, _EVERY_TAXONOMY
    )
    compiled = text(f"WITH {key_ctes} ({page_sql}) UNION ALL (ORDINARY_PAGE)").compile(dialect=PGDialect_asyncpg())
    binds_by_name = {"_canonical_network_ids": list(network_ids), "limit": 100, "start": 0}
    page_binds = [binds_by_name[name] for name in compiled.positiontup]
    ordinary_sql, ordinary_binds = compact_address_native_sql(
        layout, first_parameter=len(page_binds) + 1, network_ids=network_ids
    )
    ordinary_page = (
        f"SELECT DISTINCT coalesce(c.npi,c.inferred_npi) AS npi FROM {ordinary_sql} c {_EVERY_TAXONOMY} "
        f"WHERE {' AND '.join(_SEARCH_CLAUSES)} AND {fallback} ORDER BY npi"
    )
    statement = str(compiled).replace("ORDINARY_PAGE", ordinary_page)
    found_rows = await connection.fetch(statement, *page_binds, *ordinary_binds)
    return [found_row[0] for found_row in found_rows]


@pytest.mark.asyncio
async def test_network_search_page_reads_small_selections(search_db, monkeypatch):
    db, layout = search_db, search_db.second_layout
    await db.connection.execute(f"UPDATE {search._qualified(layout.base)} SET taxonomy_array='{{1}}'")
    await db.connection.execute(f"UPDATE {search._qualified(layout.custom)} SET taxonomy_array='{{2}}'")
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, layout)
    candidate = _candidate(db.search_target, layout, descriptor)
    assert bind_compact_geo_search_candidate(layout, candidate).network_search is None
    candidate["validation_json"]["serving_readiness"]["network_search"] = True
    projected = bind_compact_geo_search_candidate(layout, candidate)
    index_records = await search._index_records(db.connection, search._qualified(projected.network_search))
    definition_by_name = {index["name"]: index["definition"] for index in index_records}
    assert "USING gin (canonical_network_ids" in definition_by_name[search._NETWORK_INDEX]
    assert search._NETWORK_INDEX not in {index["name"] for index in descriptor["indexes"]}

    selections = ((42,), (42, 99), (99,), (88,))
    search_pages = [await _union_page_npis(db.connection, projected, network_ids) for network_ids in selections]
    assert any(search_pages)
    # Above the bound the search arm reads nothing and the ordinary arm answers alone, with the same providers.
    monkeypatch.setattr(network_compact_address, "SEARCH_PAGE_MEMBERSHIPS", -1)
    ordinary_pages = [await _union_page_npis(db.connection, projected, network_ids) for network_ids in selections]
    assert search_pages == ordinary_pages


@pytest.mark.asyncio
async def test_zip_search_uses_projection_for_exact_office_membership(search_db):
    db, layout = search_db, search_db.second_layout
    for relation in (layout.base, layout.custom):
        await db.connection.execute(f"UPDATE {search._qualified(relation)} SET zip5=NULL,postal_code='60601-1234'")
    await db.connection.execute(
        f"UPDATE {search._qualified(layout.custom)} SET zip5='60601',postal_code='' WHERE location_key=$1",
        db.keys[0],
    )
    await db.connection.execute(
        f"""UPDATE {search._qualified(layout.custom)}
        SET npi=NULL,inferred_npi=2222222222,lat=NULL,long=NULL,type='secondary'
        WHERE location_key=$1""",
        db.keys[2],
    )
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, layout)
    bind_compact_geo_search_candidate(layout, _candidate(db.search_target, layout, descriptor))
    assert layout.city_search is None
    manifest = _lookup_manifest(layout)

    for network_ids, expected_keys in (((42, 99, *range(500, 551)), {db.keys[0], db.keys[2]}), ((88,), set())):
        with network_address_read_scope(manifest, network_ids):
            paired_rows = []
            for lookup in ({"location_lookup": True}, {"zip_lookup": True}):
                relation = scoped_address_relation_sql("mrf.entity_address_unified", **lookup)
                zip_filter = _address_zip5_filter("c", relation)
                statement = text(f"""SELECT c.location_key, coalesce(c.npi,c.inferred_npi) npi,
                      c.entity_name, c.canonical_network_ids, c.lat
                 FROM {relation} c WHERE {zip_filter} ORDER BY c.location_key""")
                compiled = statement.compile(dialect=PGDialect_asyncpg())
                params = scoped_address_parameters({"zip_code": "60601"})
                paired_rows.append(
                    await db.connection.fetch(str(compiled), *(params[name] for name in compiled.positiontup))
                )
        reference, actual = paired_rows
        assert actual == reference
        assert {office["location_key"] for office in actual} == expected_keys
        if actual:
            by_key = {office["location_key"]: office for office in actual}
            assert by_key[db.keys[0]]["entity_name"] == "manual override"
            assert by_key[db.keys[0]]["canonical_network_ids"] == [7, 42]
            assert by_key[db.keys[2]]["npi"] == 2222222222
            assert by_key[db.keys[2]]["lat"] is None


async def _assert_published_city_search(connection, layout, network_ids, expected_npis):
    address_type = "c.type IN ('primary','secondary','practice','site')"
    ordinary_sql, ordinary_binds = compact_address_native_sql(layout, first_parameter=1, network_ids=network_ids)
    reference_rows = await connection.fetch(
        f"SELECT DISTINCT coalesce(c.npi,c.inferred_npi) npi FROM {ordinary_sql} c "
        f"WHERE city_name='EXAMPLE CITY' AND state_name='AA' AND {address_type} ORDER BY npi",
        *ordinary_binds,
    )
    assert [reference_row["npi"] for reference_row in reference_rows] == expected_npis
    key_ctes, page_sql, fallback_filter = compact_city_page(layout, network_ids, address_type)
    assert key_ctes is None and fallback_filter == "FALSE"
    relation_sql = compact_city_search_relation(layout, network_ids)
    count_sql = (
        f"SELECT count(DISTINCT coalesce(c.npi,c.inferred_npi)) FROM {relation_sql} c "
        f"WHERE city_name=:city AND state_name=:state AND {address_type}"
    )
    probe = "JOIN LATERAL (SELECT 1 WHERE {}) kept ON TRUE"
    probed_sql = compact_city_page(layout, network_ids, address_type, probe.format("c.type IS NOT NULL"))[1]
    unmatched_sql = compact_city_page(layout, network_ids, address_type, probe.format("FALSE"))[1]
    for statement, offset, expected_values in (
        (count_sql, 0, [len(expected_npis)]),
        (page_sql, 0, expected_npis),
        (page_sql, 1, []),
        (probed_sql, 0, expected_npis),
        (unmatched_sql, 0, []),
    ):
        compiled = text(statement).compile(dialect=PGDialect_asyncpg())
        binds_by_name = {
            "_canonical_network_ids": list(network_ids),
            "city": "EXAMPLE CITY",
            "state": "AA",
            "limit": 1,
            "start": offset,
        }
        observed_rows = await connection.fetch(str(compiled), *(binds_by_name[name] for name in compiled.positiontup))
        assert [observed_row[0] for observed_row in observed_rows] == expected_values


@pytest.mark.asyncio
async def test_search_rejects_changed_index_identity_and_receipt_scope(search_db):
    db = search_db
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, db.second_layout)
    candidate = _candidate(db.search_target, db.second_layout, descriptor)
    for change in ("schema_name", "artifacts"):
        altered = copy.deepcopy(candidate)
        if change == "schema_name":
            altered["schema_name"] = "network_candidate_" + "0" * 32
        else:
            altered["validation_json"]["serving_readiness"]["edge_artifacts"] = []
        with pytest.raises(search.NetworkGeoSearchError):
            search.geo_search_relation(altered)
    relation = search._qualified(CompactAddressRelation(db.search_target.schema_name, search.TABLE))
    await db.connection.execute(f'DROP INDEX "{db.search_target.schema_name}".{search.TABLE}_gn')
    with pytest.raises(search.NetworkGeoSearchError):
        await search.verify_geo_search_indexes(db.connection, descriptor)
    await db.connection.execute(
        f'CREATE INDEX {search.TABLE}_gn ON "{db.search_target.schema_name}".{search.TABLE} USING gin(canonical_network_ids)'
    )
    descriptor["indexes"] = [
        {field: index[field] for field in ("name", *search._INDEX_FIELDS)}
        for index in await search._index_records(db.connection, relation)
        if index["name"]
        not in (search._CITY_INDEX, search._NETWORK_INDEX, search._DEFAULT_SCORE_INDEX, search._TAXONOMY_SCORE_INDEX)
    ]
    descriptor["sha256"] = search._digest({key: entry for key, entry in descriptor.items() if key != "sha256"})
    with pytest.raises(search.NetworkGeoSearchError):
        await search.verify_geo_search_indexes(db.connection, descriptor)
    # Receipt content changes come last: a changed digest is refused only while the receipt digest is verified.
    for field in ("table_name", "row_count", "sha256"):
        altered = copy.deepcopy(candidate)
        altered["validation_json"]["serving_readiness"]["geo_search"][field] = "invalid"
        with pytest.raises(search.NetworkGeoSearchError):
            search.geo_search_receipt(altered)


@pytest.mark.asyncio
async def test_duplicate_office_fails_the_native_key_and_rolls_back_the_projection(search_db):
    db = search_db
    custom = search._qualified(db.second_layout.custom)
    primary_key = await db.connection.fetchval(
        "SELECT conname FROM pg_constraint WHERE conrelid=to_regclass($1::text) AND contype='p'", custom
    )
    await db.connection.execute(f"ALTER TABLE {custom} DROP CONSTRAINT {search.compact_identifier(primary_key)}")
    await db.connection.execute(f"INSERT INTO {custom} SELECT * FROM {custom} WHERE location_key=$1", db.keys[0])
    with pytest.raises(asyncpg.UniqueViolationError):
        await search.prepare_network_geo_search(db.connection, db.search_target, db.second_layout)
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", db.search_target.schema_name + "." + search.TABLE)
        is None
    )
    assert await db.connection.fetchval("SELECT to_regclass($1)", search._qualified(db.second_layout.base)) is not None


@pytest.mark.asyncio
async def test_old_incompatible_profile_has_no_search_receipt_or_heap(search_db):
    db = search_db
    await db.connection.execute(f"ALTER TABLE {search._qualified(db.second_layout.base)} DROP COLUMN aca_plan_array")
    assert await search.prepare_network_geo_search(db.connection, db.search_target, db.second_layout) is None
    assert search.geo_search_receipt({"validation_json": json.dumps({"serving_readiness": {}})}) is None
    assert search.geo_search_relation({"validation_json": {}}) is None
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", db.search_target.schema_name + "." + search.TABLE)
        is None
    )


async def _seed_taxonomy_page_fixture(connection, layout, search_target):
    await connection.execute(
        f"UPDATE {search._qualified(layout.base)} SET state_name='TX', type='primary', taxonomy_array='{{1}}'"
    )
    await connection.execute(
        f"UPDATE {search._qualified(layout.custom)} SET state_name='TX', type='primary', taxonomy_array='{{1}}'"
    )
    has_mrf_schema = await connection.fetchval("SELECT to_regnamespace('mrf') IS NOT NULL")
    has_tax_table = await connection.fetchval("SELECT to_regclass('mrf.npi_taxonomy') IS NOT NULL")
    await connection.execute("CREATE SCHEMA IF NOT EXISTS mrf")
    await connection.execute(
        """CREATE TABLE IF NOT EXISTS mrf.npi_taxonomy (
          npi bigint NOT NULL,
          checksum integer NOT NULL DEFAULT 1,
          healthcare_provider_taxonomy_code text NOT NULL,
          healthcare_provider_primary_taxonomy_switch text
        )"""
    )
    await connection.execute("DELETE FROM mrf.npi_taxonomy WHERE npi IN (1111111111, 2222222222)")
    await connection.execute(
        """INSERT INTO mrf.npi_taxonomy (npi, checksum, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch)
        VALUES
          (1111111111, 1, '207Q00000X', 'Y'),
          (2222222222, 2, '207Q00000X', 'N')"""
    )
    descriptor = await search.prepare_network_geo_search(connection, search_target, layout)
    candidate = _candidate(search_target, layout, descriptor)
    candidate["validation_json"]["serving_readiness"]["network_search"] = True
    return bind_compact_geo_search_candidate(layout, candidate), (has_mrf_schema, has_tax_table)


async def _cleanup_taxonomy_page_fixture(connection, existed):
    has_mrf_schema, has_tax_table = existed
    if not has_mrf_schema:
        await connection.execute("DROP SCHEMA IF EXISTS mrf CASCADE")
    elif not has_tax_table:
        await connection.execute("DROP TABLE IF EXISTS mrf.npi_taxonomy")
    else:
        await connection.execute("DELETE FROM mrf.npi_taxonomy WHERE npi IN (1111111111, 2222222222)")


async def _fetch_compiled_npis(connection, sql, binds_by_name):
    compiled = text(sql).compile(dialect=PGDialect_asyncpg())
    rows = await connection.fetch(str(compiled), *(binds_by_name[name] for name in compiled.positiontup))
    return [row[0] for row in rows]


async def _assert_taxonomy_prefix_parity(connection, projected, network_ids, state_clauses, unfiltered_full, binds):
    for primary_only, expected_npis in ((True, [1111111111]), (False, [1111111111, 2222222222])):
        primary_filter = (
            "AND UPPER(COALESCE(pt.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'" if primary_only else ""
        )
        tax_join = (
            "JOIN LATERAL (SELECT 1 FROM mrf.npi_taxonomy pt "
            "WHERE pt.npi = COALESCE(c.npi, c.inferred_npi) "
            f"AND pt.healthcare_provider_taxonomy_code = :tax_code {primary_filter} LIMIT 1) tm ON TRUE"
        )
        for limit in (1, 10):
            page_sql = network_compact_address.compact_taxonomy_npi_page(
                projected,
                network_ids,
                state_clauses,
                ":tax_code",
                tax_join,
                unfiltered_full,
                primary_only=primary_only,
            )
            observed = await _fetch_compiled_npis(connection, page_sql, {**binds, "limit": limit})
            assert observed == expected_npis[:limit]


@pytest.mark.asyncio
async def test_gated_npi_and_taxonomy_prefix_pages_keep_exact_parity(search_db, monkeypatch):
    db = search_db
    projected, existed = await _seed_taxonomy_page_fixture(db.connection, db.second_layout, db.search_target)
    try:
        network_ids = (42, 99)
        type_clause = "c.type IN ('primary','secondary','practice','site')"
        binds_by_name = {
            **network_compact_address.compact_address_parameters(projected),
            "_canonical_network_ids": list(network_ids),
            "state": "TX",
            "tax_code": "207Q00000X",
            "start": 0,
        }
        ordinary_rel = network_compact_address.compact_address_relation_sql(projected, network_ids=network_ids)
        unfiltered_full = (
            f"SELECT DISTINCT COALESCE(c.npi,c.inferred_npi) AS npi FROM {ordinary_rel} c "
            f"WHERE {type_clause} AND COALESCE(c.npi,c.inferred_npi) IS NOT NULL ORDER BY npi LIMIT :limit OFFSET :start"
        )
        expected_unfiltered = await _fetch_compiled_npis(db.connection, unfiltered_full, {**binds_by_name, "limit": 10})
        for bound in (1_000_000, -1):
            monkeypatch.setattr(network_compact_address, "SEARCH_PAGE_MEMBERSHIPS", bound)
            keys, search_page, fallback = network_compact_address.compact_network_search_page(
                projected, network_ids, [type_clause], ""
            )
            gated_unfiltered = (
                f"WITH {keys} ({search_page}) UNION ALL "
                f"({network_compact_address.compact_npi_page(projected, network_ids, type_clause, unfiltered_full, gate=fallback)})"
            )
            observed = await _fetch_compiled_npis(db.connection, gated_unfiltered, {**binds_by_name, "limit": 10})
            assert observed == expected_unfiltered
        await _assert_taxonomy_prefix_parity(
            db.connection, projected, network_ids, [type_clause, "state_name = :state"], unfiltered_full, binds_by_name
        )
    finally:
        await _cleanup_taxonomy_page_fixture(db.connection, existed)


async def _seed_v3_network_enrichment_tables(connection, base_schema: str, lineage: str, layout, custom_key) -> None:
    await connection.execute(
        f"""
        CREATE TABLE "{base_schema}".zcta5 (zcta5ce varchar(5) NOT NULL);
        INSERT INTO "{base_schema}".zcta5 VALUES ('60601');
        CREATE TABLE "{base_schema}".npi (npi bigint PRIMARY KEY, entity_type_code integer);
        CREATE TABLE "{base_schema}".npi_taxonomy (
            npi bigint NOT NULL,
            healthcare_provider_taxonomy_code text NOT NULL,
            healthcare_provider_primary_taxonomy_switch text
        );
        CREATE TABLE "{base_schema}".nucc_taxonomy (code text PRIMARY KEY, int_code integer NOT NULL);
        CREATE TABLE "{base_schema}".npi_result_generation (
            singleton boolean PRIMARY KEY,
            local_lineage_id uuid NOT NULL,
            local_generation bigint NOT NULL,
            origin_lineage_id uuid,
            origin_generation bigint,
            published_at timestamptz
        );
        INSERT INTO "{base_schema}".nucc_taxonomy VALUES ('207Q00000X', 1), ('225100000X', 2);
        INSERT INTO "{base_schema}".npi VALUES (1111111111, 1);
        INSERT INTO "{base_schema}".npi_taxonomy VALUES (1111111111, '207Q00000X', 'Y'), (1111111111, '225100000X', 'N');
        INSERT INTO "{base_schema}".npi_result_generation
        VALUES (true, '{lineage}', 1, '{lineage}', 1, '2026-12-10 00:00:00+00');
        """
    )
    await connection.execute(
        f"ALTER TABLE {search._qualified(layout.base)} ADD COLUMN IF NOT EXISTS source_count integer DEFAULT 2"
    )
    await connection.execute(
        f"ALTER TABLE {search._qualified(layout.custom)} ADD COLUMN IF NOT EXISTS source_count integer DEFAULT 3"
    )
    await connection.execute(
        f"UPDATE {search._qualified(layout.base)} SET zip5='60601', taxonomy_array='{{1,2}}', confidence_score=80, source_count=2"
    )
    await connection.execute(
        f"UPDATE {search._qualified(layout.custom)} SET zip5='60601', taxonomy_array='{{1,2}}', confidence_score=80, source_count=3"
    )
    await connection.execute(
        f"UPDATE {search._qualified(layout.custom)} SET zip5='99999', taxonomy_array='{{1}}', confidence_score=80, source_count=4 "
        "WHERE location_key=$1",
        custom_key,
    )


@pytest.mark.asyncio
async def test_v3_network_geo_search_facts_and_npi_invalidation(search_db):
    """Verify v3 gn_tax_def45 index, zip5_valid, provider facts, and automatic fallback on NPI refresh."""
    from uuid import uuid4

    from process.network_published_api_pin import _GEO_SEARCH_NPI_CURRENT_SQL

    db, layout = search_db, search_db.second_layout
    base_schema = layout.base.schema_name
    await _seed_v3_network_enrichment_tables(db.connection, base_schema, str(uuid4()), layout, db.keys[2])
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, layout)
    assert descriptor["contract"] == search.CONTRACT
    assert descriptor["zip5_valid_populated"] is True
    assert descriptor["provider_facts_populated"] is True
    assert descriptor["source_count_populated"] is True
    assert descriptor["npi_input"]["origin_generation"] == 1
    assert "local_lineage_id" not in descriptor["npi_input"]

    relation = f'"{db.search_target.schema_name}".{search.TABLE}'
    index_names = {entry["name"] for entry in await search._index_records(db.connection, relation)}
    assert search._TAXONOMY_SCORE_INDEX in index_names
    assert search._TAXONOMY_SCORE_INDEX not in {entry["name"] for entry in descriptor["indexes"]}

    search_records = await db.connection.fetch(
        f"SELECT location_key, npi, entity_type_code, primary_taxonomy_array, npi_exists, zip5_valid, source_count "
        f"FROM {relation} ORDER BY location_key"
    )
    record_by_key = {entry["location_key"]: entry for entry in search_records}
    assert record_by_key[db.keys[0]]["entity_type_code"] == 1
    assert record_by_key[db.keys[0]]["primary_taxonomy_array"] == [1]
    assert record_by_key[db.keys[0]]["npi_exists"] is True
    assert record_by_key[db.keys[0]]["zip5_valid"] is True
    assert record_by_key[db.keys[0]]["source_count"] == 3
    assert record_by_key[db.keys[2]]["zip5_valid"] is False
    assert record_by_key[db.keys[2]]["source_count"] == 4

    validation_json = json.dumps({"serving_readiness": {"geo_search": descriptor}})
    check_sql = f"SELECT {_GEO_SEARCH_NPI_CURRENT_SQL} FROM (SELECT $1::jsonb AS validation_json) AS candidate"
    assert await db.connection.fetchval(check_sql, validation_json) is True
    await db.connection.execute(f'UPDATE "{base_schema}".npi_result_generation SET origin_generation = 2')
    assert await db.connection.fetchval(check_sql, validation_json) is False


def _rehashed_descriptor_for_indexes(descriptor: dict, index_entries: list[dict]) -> dict:
    """Rebuild a geo-search receipt with updated pkey/gn catalog definitions and fresh digest."""
    rebuilt_by_field = {
        **{field_name: field_value for field_name, field_value in descriptor.items() if field_name != "sha256"},
        "indexes": [
            {"name": entry["name"], "definition": entry["definition"]}
            for entry in index_entries
            if entry["name"] in {search.TABLE + "_pkey", search.TABLE + "_gn"}
        ],
    }
    rebuilt_by_field["sha256"] = search._digest(rebuilt_by_field)
    return rebuilt_by_field


async def _fetch_raw_index_entries(connection, relation: str, search_path: str) -> list[dict]:
    """Fetch pg_get_indexdef entries under an explicit transaction-local search_path."""
    async with connection.transaction():
        await connection.execute(f"SET LOCAL search_path TO {search_path}")
        raw_records = await connection.fetch(
            "SELECT c.relname AS name, i.indisvalid, i.indisready, i.indislive, "
            "pg_catalog.pg_get_indexdef(i.indexrelid) AS definition "
            "FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
            "WHERE i.indrelid = pg_catalog.to_regclass($1::text) ORDER BY c.relname",
            relation,
        )
    return [dict(entry) for entry in raw_records]


@pytest.mark.asyncio
async def test_geo_search_taxonomy_siglen_and_compact_gn_profile_acceptance(search_db):
    """Verify PostgreSQL deparser output for gn siglen=120, taxonomy siglen=56, and legacy gn acceptance."""
    db, layout = search_db, search_db.second_layout
    descriptor = await search.prepare_network_geo_search(db.connection, db.search_target, layout)
    schema = db.search_target.schema_name
    relation = f'"{schema}".{search.TABLE}'
    records_by_name = {entry["name"]: entry for entry in await search._index_records(db.connection, relation)}
    gn_def = records_by_name[search.TABLE + "_gn"]["definition"]
    assert "canonical_network_ids public.gist__intbig_ops (siglen='120')" in gn_def
    tax_def = records_by_name[search._TAXONOMY_SCORE_INDEX]["definition"]
    assert "taxonomy_array public.gist__intbig_ops (siglen='56')" in tax_def
    assert "canonical_network_ids public.gist__intbig_ops (siglen='120')," in tax_def
    default_def = records_by_name[search._DEFAULT_SCORE_INDEX]["definition"]
    assert "canonical_network_ids public.gist__intbig_ops (siglen='120')" in default_def

    for search_path in ("pg_catalog", "public, pg_catalog"):
        index_entries = await _fetch_raw_index_entries(db.connection, relation, search_path)
        compact_descriptor_by_field = _rehashed_descriptor_for_indexes(descriptor, index_entries)
        search.require_geo_search_index_records(index_entries, compact_descriptor_by_field)
        search._require_built_geo_indexes(index_entries, schema)

    await db.connection.execute(f'DROP INDEX "{schema}".{search.TABLE}_gn')
    await db.connection.execute(
        f"CREATE INDEX {search.TABLE}_gn ON {relation} "
        f"USING gist (geo, canonical_network_ids public.gist__intbig_ops) "
        f"INCLUDE (max_network_score) WHERE {search._PREDICATE}"
    )
    for search_path in ("pg_catalog", "public, pg_catalog"):
        legacy_entries = await _fetch_raw_index_entries(db.connection, relation, search_path)
        with pytest.raises(search.NetworkGeoSearchError):
            search.require_geo_search_index_records(legacy_entries, descriptor)
        legacy_descriptor_by_field = _rehashed_descriptor_for_indexes(descriptor, legacy_entries)
        search.require_geo_search_index_records(legacy_entries, legacy_descriptor_by_field)
        with pytest.raises(search.NetworkGeoSearchError):
            search._require_built_geo_indexes(legacy_entries, schema)

    await db.connection.execute(f'DROP INDEX "{schema}".{search.TABLE}_gn')
    await db.connection.execute(
        f"CREATE INDEX {search.TABLE}_gn ON {relation} "
        f"USING gist (geo, canonical_network_ids public.gist__intbig_ops(siglen=124)) "
        f"INCLUDE (max_network_score) WHERE {search._PREDICATE}"
    )
    rejected_indexes = await search._index_records(db.connection, relation)
    rejected_descriptor_by_field = _rehashed_descriptor_for_indexes(descriptor, rejected_indexes)
    with pytest.raises(search.NetworkGeoSearchError):
        search.require_geo_search_index_records(rejected_indexes, rejected_descriptor_by_field)
    with pytest.raises(search.NetworkGeoSearchError):
        search._require_built_geo_indexes(rejected_indexes, schema)
