# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Round-2 adversarial regression tests for office.v1 ranking, conflicts, locks, and index plans."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from api import provider_detail_network_metadata as metadata
from api import provider_geo_office as geo_office
from api import provider_geo_scope_sql as scope_sql
from api.network_address_scope import network_address_read_scope
from api.npi_address_alias_hydration import bind_merged_office_location_keys, record_merged_office_location_keys
from api.provider_geo_cursor import encode_nearby_cursor
from api.provider_geo_search import current_provider_geo_search, nearby_search_fields
from api.provider_geo_sql import (
    NearbySqlQuery,
    _hydrated_geo_cte,
    _search_geo_predicates,
    build_native_nearby_sql,
)
from process import network_geo_search as ngs
from process import network_geo_search_office as ngs_office
from process import provider_geo_search as pgs_builder
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_membership_copy import MembershipCopyTarget
from process.registry_network_catalog_read import RegistryNetworkCatalogError
from tests.test_geo_search_office_collapse import (
    _CHICAGO,
    _NGS_EXTENSION_SQL,
    _PG_SCHEMA_SQL,
    _PRECISION_CLAUSE,
    _TYPE_CLAUSE,
    _connect_test_db,
    _drop_test_db,
    _SaAdapter,
    _uuid,
)
from tests.test_provider_detail_network_metadata import _fact, _session
from tests.test_provider_profile_network_read import address_manifest


def test_calibrated_score_outranks_higher_loo_score_for_selected_network():
    """Selected-network ranking picks calibrated 92 (LOO 46) over calibrated 55 (LOO 54) in Python and SQL."""
    ak_bare, ak_suite = _uuid(1101), _uuid(1102)
    bare_member = geo_office.EligibleOfficeSibling(
        npi=4001,
        office_key=ak_suite,
        address_key=ak_bare,
        location_key="lk-bare",
        row_type="practice",
        distance_meters=120.0,
        effective_score=46,
        calibrated_score=92,
    )
    suite_low_cal = geo_office.EligibleOfficeSibling(
        npi=4001,
        office_key=ak_suite,
        address_key=ak_suite,
        location_key="lk-suite-low",
        row_type="practice",
        distance_meters=100.0,
        effective_score=54,
        calibrated_score=55,
    )
    ranked = sorted([suite_low_cal, bare_member], key=geo_office._sibling_rank_key)
    assert ranked[0].location_key == "lk-bare"

    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.max_network_score >= 45",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql='"cand"."network_geo_search"',
        search_has_network_scores=True,
        search_network_ids=(7,),
        search_has_office_key=True,
        use_office_identity=True,
    )
    cursor_sql = build_native_nearby_sql(nearby, cursor_clause=" AND TRUE", use_search_page=False)
    assert "_geo_calibrated_score DESC NULLS LAST" in cursor_sql
    assert cursor_sql.index("_geo_calibrated_score DESC") < cursor_sql.index("_geo_effective_score DESC")
    sibling_sql = geo_office._build_sibling_query_sql(nearby)
    assert "a.confidence_score AS _calibrated_score" in sibling_sql


@pytest.mark.parametrize("is_factored", [False, True])
@pytest.mark.asyncio
async def test_location_scoped_verification_rejects_uncovered_physical_copy(is_factored):
    """Fail closed when two physical copies share an AK but only one returns a qualifying membership."""
    ak_shown = "22222222-2222-4222-8222-222222222222"
    provider_rows = [{"npi": 1000000491, "address_key": ak_shown, "location_key": "lk-x"}]
    manifest = address_manifest()
    object.__setattr__(manifest, "_factored_membership", is_factored)
    session = _session([{**_fact(address_key=ak_shown, network_id=7), "location_key": "lk-x"}])
    with (
        network_address_read_scope(manifest, (7,), access_scope_sha256="e" * 64),
        bind_merged_office_location_keys(),
    ):
        record_merged_office_location_keys({(1000000491, ak_shown): ("lk-x", "lk-y")})
        with pytest.raises(RegistryNetworkCatalogError):
            await metadata.project_managed_collection_metadata(
                session, manifest, provider_rows, include_sources=False, include_evidence=False
            )
    executed_sql = str(session.execute.call_args[0][0])
    assert "office.location_key" in executed_sql
    if is_factored:
        assert "network_office_membership" in executed_sql


@pytest.mark.asyncio
async def test_unresolved_code_filter_returns_empty_without_cursor_and_rejects_deferred_cursors(monkeypatch):
    """Deferred office.v1 returns an empty page without a cursor and rejects any deferred cursor with 400."""
    import sanic.exceptions
    from sanic.request.parameters import RequestParameters

    from api.endpoint import npi as npi_ep

    monkeypatch.setenv(geo_office.GEO_OFFICE_COLLAPSE_ENV, "true")

    @asynccontextmanager
    async def _fake_snapshot(*_args, **_kwargs):
        yield object()

    async def _fake_year(*_args, **_kwargs):
        return 2025, "default"

    async def _fake_codes(*_args, **_kwargs):
        return [], "internal"

    monkeypatch.setattr(npi_ep, "provider_geo_read_snapshot", _fake_snapshot)
    monkeypatch.setattr(npi_ep, "_resolve_filter_year", _fake_year)
    monkeypatch.setattr(npi_ep, "_resolve_internal_filter_codes", _fake_codes)
    empty_req = SimpleNamespace(
        args=RequestParameters(
            {
                "lat": ["41.8781"],
                "long": ["-87.6298"],
                "procedure_codes": ["NO_SUCH_CODE"],
                "paginate": ["1"],
            }
        ),
        ctx=SimpleNamespace(),
    )
    resp = await npi_ep.get_near_npi.__wrapped__(empty_req)
    body = json.loads(resp.body)
    assert body["items"] == [] and body["has_more"] is False and body["next_cursor"] is None

    mismatched_cursor = encode_nearby_cursor("scope-hash-v1", 10.0, 1000000001, _uuid(1201))
    for bad_cursor in (mismatched_cursor, "corrupt-cursor"):
        bad_req = SimpleNamespace(
            args=RequestParameters(
                {
                    "lat": ["41.8781"],
                    "long": ["-87.6298"],
                    "procedure_codes": ["NO_SUCH_CODE"],
                    "cursor": [bad_cursor],
                }
            ),
            ctx=SimpleNamespace(),
        )
        with pytest.raises(sanic.exceptions.InvalidUsage, match="cursor is invalid"):
            await npi_ep.get_near_npi.__wrapped__(bad_req)


class _CatalogConstraintConn:
    """Fake asyncpg connection exposing office columns and a validated CHECK constraint."""

    def __init__(self, queries: list[str], *, check_result: object = True) -> None:
        self._queries = queries
        self._check_result = check_result

    async def fetch(self, sql, *_args):
        """Record catalog attribute query and return office column nullability metadata."""
        self._queries.append(sql)
        return [
            {"attname": "office_key", "attnotnull": False},
            {"attname": "shares_office", "attnotnull": True},
            {"attname": "office_location_keys", "attnotnull": False},
        ]

    async def fetchval(self, sql, *_args):
        """Record pg_constraint query and return configured scalar result."""
        self._queries.append(sql)
        return self._check_result


@pytest.mark.asyncio
async def test_has_validated_office_columns_uses_catalog_constraint_without_table_scan():
    """has_validated_geo_search_office_columns checks pg_constraint instead of scanning network_geo_search."""
    queries: list[str] = []
    assert await ngs_office.has_validated_geo_search_office_columns(_CatalogConstraintConn(queries), "cand_schema")
    assert any("pg_catalog.pg_constraint" in sql for sql in queries)
    assert all("FROM ONLY" not in sql for sql in queries)


async def _create_ngs_candidate_tables(conn, cand_schema: str) -> None:
    """Create unified + candidate slice, edge, and custom address tables for NGS regression tests."""
    await conn.execute(
        _PG_SCHEMA_SQL
        + _NGS_EXTENSION_SQL
        + f"""
        ALTER TABLE mrf.entity_address_unified ADD COLUMN IF NOT EXISTS source_record_ids text[];
        CREATE SCHEMA "{cand_schema}";
        CREATE TABLE "{cand_schema}".network_slice_ref (
            artifact_candidate_id uuid NOT NULL,
            network_id integer NOT NULL,
            office_bucket integer NOT NULL,
            slice_id uuid NOT NULL
        );
        CREATE TABLE "{cand_schema}".network_office_edge (slice_id uuid NOT NULL, location_key text NOT NULL);
        CREATE TABLE "{cand_schema}".custom_addresses (LIKE mrf.entity_address_unified INCLUDING ALL);
        """
    )


_NGS_R2_SEED_SPECS: tuple[tuple[object, ...], ...] = (
    ("c-k", 2001, "pk_p", "pk_p", "base", 41.8781, "100 Main St", "", "street", ["x1"]),
    ("c-s-p", 2001, "ak_s_conflict", "pk_p", "base", 41.8781, "100 Main St", "Suite 100", "street", ["x2"]),
    ("c-s-q", 2001, "ak_s_conflict", "pk_q", "base", 41.8782, "102 Main St", "Suite 100", "street", ["x3"]),
    ("s-rm-1", 2002, "ak_rm100", "pk_srid", "base", 41.8791, "200 Oak St", "Room 100", "street", ["a", "b"]),
    ("s-rm-2", 2002, "ak_rm100", "pk_srid", "base", 41.8791, "200 Oak St", "Room 100", "street", ["c", "d"]),
    ("s-ste-1", 2002, "ak_ste100", "pk_srid", "base", 41.8791, "200 Oak St", "Suite 100", "street", ["e", "f", "g"]),
    ("h-bare", 2003, "pk_hist", "pk_hist", "network_custom", 41.8801, "300 Pine St", "East Tower", "street", ["h1"]),
    ("h-ste", 2003, "ak_hist_ste", "pk_hist", "base", 41.8801, "300 Pine St", "Suite 100", "street", ["h2"]),
    ("t1-bare", 2004, "pk_t1", "pk_t1", "base", 41.8811, "700 Main St", "", "street", ["t1"]),
    ("t1-west", 2004, "ak_t1_west", "pk_t1", "base", 41.8811, "700 Main St", "Suite 100 West Tower", "street", ["t2"]),
    ("t1-east-null", 2004, "pk_t1", None, "base", 41.8811, "700 Main St", "East Tower", "street", ["t3"]),
    ("t2-bare", 2005, "pk_t2", "pk_t2", "base", 41.8821, "701 Main St", "", "street", ["u1"]),
    ("t2-west", 2005, "ak_t2_west", "pk_t2", "base", 41.8821, "701 Main St", "Suite 100 West Tower", "street", ["u2"]),
    ("t2-east-unk", 2005, "pk_t2", "pk_t2", "base", 41.8821, "701 Main St", "East Tower", "unknown", ["u3"]),
)


def _ngs_r2_seed_rows(keys_by_name: dict[str, str]) -> list[tuple[object, ...]]:
    """Expand synthetic NGS Round-2 seed specs with concrete address and premise UUIDs."""
    return [
        (
            lk,
            npi,
            keys_by_name[ak_name],
            keys_by_name[pk_name] if pk_name else None,
            origin,
            lat,
            -87.6298,
            l1,
            l2,
            prec,
            srids,
        )
        for lk, npi, ak_name, pk_name, origin, lat, l1, l2, prec, srids in _NGS_R2_SEED_SPECS
    ]


async def _seed_ngs_r2_cases(conn, cand_id, cand_schema: str) -> dict[str, str]:
    """Seed out-of-projection premise conflict, distinct SRID union, historical custom, and tower veto cases."""
    keys_by_name = {
        "pk_p": _uuid(1301),
        "pk_q": _uuid(1302),
        "ak_s_conflict": _uuid(1303),
        "pk_srid": _uuid(1311),
        "ak_rm100": _uuid(1312),
        "ak_ste100": _uuid(1313),
        "pk_hist": _uuid(1321),
        "ak_hist_ste": _uuid(1322),
        "pk_t1": _uuid(1331),
        "ak_t1_west": _uuid(1332),
        "pk_t2": _uuid(1341),
        "ak_t2_west": _uuid(1342),
    }
    seed_rows = _ngs_r2_seed_rows(keys_by_name)
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, row_origin, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5,
            address_precision, source_record_ids
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi',$5,$6,$7,'IL','practice',$8,$9,92,5,ARRAY[1],'60601',$10,$11)""",
        seed_rows,
    )
    await conn.execute(
        f"""INSERT INTO "{cand_schema}".custom_addresses (
            location_key, npi, address_key, premise_key, entity_type, row_origin, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5,
            address_precision, source_record_ids
        ) VALUES ('h-bare',2003,$1::uuid,$1::uuid,'npi','network_custom',41.8801,-87.6298,'IL',
                  'practice','300 Pine St','',92,5,ARRAY[1],'60601','street',ARRAY['h1'])""",
        keys_by_name["pk_hist"],
    )
    slice_id = uuid4()
    await conn.execute(f'INSERT INTO "{cand_schema}".network_slice_ref VALUES ($1,10,0,$2)', cand_id, slice_id)
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_office_edge VALUES ($1,$2)',
        [(slice_id, entry[0]) for entry in seed_rows if entry[0] != "c-s-q"],
    )
    return keys_by_name


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_ngs_global_conflict_distinct_srid_and_historical_custom_exclusion():
    """NGS blocks out-of-projection premise conflict, unions distinct SRIDs, and ignores historical network_custom text."""
    admin_conn, db_name, test_dsn, _sa_url = await _connect_test_db()
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            cand_id = uuid4()
            cand_schema = f"network_candidate_{cand_id.hex}"
            await _create_ngs_candidate_tables(conn, cand_schema)
            expected_keys_by_name = await _seed_ngs_r2_cases(conn, cand_id, cand_schema)
            layout = CompactNetworkLayout(
                CompactAddressRelation(cand_schema, "network_slice_ref"),
                CompactAddressRelation("mrf", "entity_address_unified"),
                (CompactEdgeArtifact(str(cand_id), cand_schema),),
                custom=CompactAddressRelation(cand_schema, "custom_addresses"),
            )
            copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), cand_schema)
            async with conn.transaction():
                assert await ngs.prepare_network_geo_search(conn, copy_target, layout) is not None
            projected_rows = await conn.fetch(
                f'SELECT location_key, office_key::text FROM "{cand_schema}".network_geo_search'
            )
            by_lk = {entry["location_key"]: entry["office_key"] for entry in projected_rows}
            assert by_lk["c-k"] == expected_keys_by_name["pk_p"]
            assert by_lk["s-rm-1"] == expected_keys_by_name["ak_rm100"]
            assert by_lk["s-ste-1"] == expected_keys_by_name["ak_rm100"]
            assert by_lk["h-bare"] == expected_keys_by_name["ak_hist_ste"]
            assert by_lk["h-ste"] == expected_keys_by_name["ak_hist_ste"]
            assert by_lk["t1-bare"] == expected_keys_by_name["pk_t1"]
            assert by_lk["t2-bare"] == expected_keys_by_name["pk_t2"]
            assert await ngs_office.has_validated_geo_search_office_columns(conn, cand_schema) is True
        finally:
            await conn.close()
    finally:
        await _drop_test_db(admin_conn, db_name)


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_pgs_rebuild_mismatch_and_legacy_missing_second_line():
    """Mismatched inputs during rebuild disable has_office_key; missing second_line skips cross-key folds."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            lineage = str(uuid4())
            await conn.execute(_PG_SCHEMA_SQL)
            await conn.execute("ALTER TABLE mrf.entity_address_unified DROP COLUMN second_line")
            await conn.execute("INSERT INTO mrf.npi VALUES (1000000001, 1, 'Alpha')")
            await conn.execute(
                "INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage
            )
            await conn.execute(
                "INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage
            )
            pk1, ak_range = _uuid(1401), _uuid(1402)
            await conn.executemany(
                """INSERT INTO mrf.entity_address_unified (
                    location_key, npi, address_key, premise_key, entity_type, lat, long, state_name,
                    type, first_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
                ) VALUES ($1,1000000001,$2::uuid,$3::uuid,'npi',41.8781,-87.6298,'IL','practice',$4,92,5,ARRAY[1],'60601','street')""",
                [("leg-bare", pk1, pk1, "100 Oak Road"), ("leg-range", ak_range, pk1, "100 Oak Road")],
            )
            await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", uses_service_locations=True)
            projected_rows = await conn.fetch("SELECT location_key, office_key::text FROM mrf.provider_geo_search_g1")
            by_lk = {entry["location_key"]: entry["office_key"] for entry in projected_rows}
            assert by_lk["leg-bare"] == pk1 and by_lk["leg-range"] == ak_range
            await conn.execute("UPDATE mrf.entity_address_result_generation SET local_generation = 2")
            await conn.execute("SELECT pg_advisory_lock($1)", pgs_builder.BUILD_LOCK_ID)
            try:
                async with engine.connect() as sa_conn:
                    proj = await current_provider_geo_search(
                        _SaAdapter(sa_conn), schema="mrf", include_service_locations=True
                    )
                    assert proj is not None and proj.has_office_key is False
            finally:
                await conn.execute("SELECT pg_advisory_unlock($1)", pgs_builder.BUILD_LOCK_ID)
        finally:
            await conn.close()
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)


async def _seed_distance_and_index_fixture(conn) -> tuple[str, str]:
    """Seed an Austin edge office at 9.99 spheroidal miles (10.02 spherical) plus sibling rows for EXPLAIN."""
    lineage = str(uuid4())
    await conn.execute(_PG_SCHEMA_SQL)
    await conn.execute("INSERT INTO mrf.npi VALUES (1000000001, 1, 'Alpha'), (1000000002, 1, 'Beta')")
    await conn.execute("INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage)
    await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
    pk_edge, pk_pair, ak_pair_ste = _uuid(1501), _uuid(1502), _uuid(1503)
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi',$5,$6,'TX','practice',$7,$8,92,5,ARRAY[1],'78701','street')""",
        [
            ("edge-single", 1000000001, pk_edge, pk_edge, 30.145, -97.0, "100 Edge Rd", ""),
            ("pair-bare", 1000000002, pk_pair, pk_pair, 30.145, -97.0, "200 Pair Rd", ""),
            ("pair-ste", 1000000002, ak_pair_ste, pk_pair, 30.1452, -97.0, "200 Pair Rd", "Suite 100"),
        ],
    )
    await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", uses_service_locations=True)
    return pk_edge, ak_pair_ste


async def _verify_spheroidal_and_ios_plan(sa_conn, ak_pair_ste: str) -> None:
    """Verify <=10.0 mi spheroidal distance and Index Only Scan (Heap Fetches: 0) with zip5_valid enabled."""
    adapter = _SaAdapter(sa_conn)
    proj = await current_provider_geo_search(adapter, schema="mrf", include_service_locations=True)
    assert proj is not None and proj.has_office_key is True
    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.address_score >= 45\n          AND a.zip5_valid IS TRUE",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        use_office_identity=True,
        **nearby_search_fields(None, proj),
    )
    austin_params_by_name = {"in_lat": 30.0, "in_long": -97.0, "radius": 10.0}
    for use_page in (True, False):
        sql = build_native_nearby_sql(nearby, cursor_clause="" if use_page else " AND TRUE", use_search_page=use_page)
        fetched = await adapter.all(text(sql), **austin_params_by_name, limit=10)
        assert len(fetched) >= 2
        for entry in fetched:
            assert float(entry._mapping["distance"]) <= 10.0
    await sa_conn.execute(text("SET LOCAL enable_seqscan = off"))
    sibling_plan_rows = await adapter.all(
        text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + geo_office._build_sibling_query_sql(nearby)),
        **austin_params_by_name,
        _office_sibling_npis=[1000000002],
        _office_sibling_office_keys=[ak_pair_ste],
        _office_page_location_keys=["pair-bare"],
    )
    plan_json = json.dumps(sibling_plan_rows[0][0])
    assert "Index Only Scan" in plan_json and '"Heap Fetches": 0' in plan_json
    name_plan_nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.address_score >= 45\n          AND a.zip5_valid IS TRUE",
        ilike_clause=" AND d.provider_last_name ILIKE :name_like",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        use_office_identity=True,
        **nearby_search_fields(None, proj),
    )
    full_join_sql = scope_sql.projected_full_join_page_sql(
        name_plan_nearby,
        (
            "matched_npis AS MATERIALIZED (SELECT 1000000001::bigint AS npi)",
            "matched_npis",
            "\n          AND a.address_score >= 45\n          AND a.zip5_valid IS TRUE",
            "",
        ),
        taxonomy_where="",
        search_geo_predicates=_search_geo_predicates,
        hydrated_geo_cte=_hydrated_geo_cte,
    )
    assert "SELECT *" not in full_join_sql.split("CROSS JOIN LATERAL")[1].split("OFFSET 0")[0]


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_spheroidal_public_distance_and_zip5_valid_index_only_scan_postgres():
    """Singleton and collapsed offices display spheroidal 9.99 mi (not 10.02), and selective scans hit _npi_def45 IOS."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            _pk_edge, ak_pair_ste = await _seed_distance_and_index_fixture(conn)
        finally:
            await conn.close()
        async with engine.connect() as sa_conn:
            await _verify_spheroidal_and_ios_plan(sa_conn, ak_pair_ste)
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)


def _install_inline_loo_stubs(monkeypatch, cand_schema: str, observed_events: list) -> None:
    from process import network_geo_search_loo as loo_mod
    from process import network_phase_transactions as phases

    fake_plan = SimpleNamespace(
        credit_table="mrf.credit",
        has_inline_logits=False,
        direct_networks_by_parent={},
        fallback_networks_by_parent={},
    )

    async def _fake_extra(_conn, _target):
        return ("entity_type_code", "office_key", "shares_office", "office_location_keys"), True

    async def _fake_context(_conn, _staged, _layout, **_kw):
        return ("location_key",), True, True, fake_plan, None

    async def _fake_repin(_conn, base_rel):
        return base_rel

    async def _fake_enrichment(_conn, _base):
        return SimpleNamespace(has_provider_facts=False, zcta_table=None)

    async def _fake_materialize_loo(_conn, schema, _staged, _layout, _plan, **_kw):
        tbl = f'"{schema}"."network_geo_search_loo_scores"'
        observed_events.append(("inline_loo_table", tbl))
        return tbl

    async def _fake_office_map(_conn, _schema, _staged, _layout, **kw):
        observed_events.append(("office_map_loo_table", kw["loo_scores_table"]))
        return f'"{cand_schema}"."network_geo_search_office_map"'

    async def _fake_target(_conn, copy_spec):
        observed_events.append(("target_loo_table", copy_spec.loo_scores_table))
        return "INSERT 0 1"

    monkeypatch.setattr(loo_mod, "_resolve_target_extra_columns", _fake_extra)
    monkeypatch.setattr(loo_mod, "_resolve_staged_loo_context", _fake_context)
    monkeypatch.setattr(phases, "phase_address_heap", _fake_repin)
    monkeypatch.setattr(loo_mod, "_resolve_enrichment_inputs", _fake_enrichment)
    monkeypatch.setattr(loo_mod, "_materialize_inline_loo_scores_table", _fake_materialize_loo)
    monkeypatch.setattr(ngs_office, "build_network_geo_office_map", _fake_office_map)
    monkeypatch.setattr(loo_mod, "_materialize_geo_search_target", _fake_target)


@pytest.mark.asyncio
async def test_inline_loo_materializes_once_before_office_map(monkeypatch):
    """Inline LOO materializes sparse loo_scores_table once and passes it to both office_map and final CTAS."""
    from process import network_geo_search_loo as loo_mod

    cand_id = uuid4()
    cand_schema = f"network_candidate_{cand_id.hex}"
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact(str(cand_id), cand_schema),),
    )
    observed_events: list[tuple[str, object]] = []
    _install_inline_loo_stubs(monkeypatch, cand_schema, observed_events)

    class _Conn:
        async def execute(self, _sql, *_args):
            return "DROP TABLE"

    status, _meta = await loo_mod.copy_geo_search_with_loo_scores(
        _Conn(), f'"{cand_schema}"."network_geo_search"', f'"{cand_schema}"."staged"', layout
    )
    expected_loo = f'"{cand_schema}"."network_geo_search_loo_scores"'
    assert status == "INSERT 0 1"
    assert observed_events == [
        ("inline_loo_table", expected_loo),
        ("office_map_loo_table", expected_loo),
        ("target_loo_table", expected_loo),
    ]


async def _seed_hydration_parity_fixture(conn) -> tuple[str, str]:
    """Seed a collapsed bare+suite office with different distances and a second NPI for page 2."""
    lineage = str(uuid4())
    await conn.execute(_PG_SCHEMA_SQL)
    await conn.execute("INSERT INTO mrf.npi VALUES (1000000001, 1, 'Alpha'), (1000000002, 1, 'Beta')")
    await conn.execute("INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage)
    await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
    pk1, ak1_ste, pk2 = _uuid(1601), _uuid(1602), _uuid(1603)
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi',$5,$6,'IL','practice',$7,$8,$9,5,ARRAY[1],'60601','street')""",
        [
            ("hp-bare", 1000000001, pk1, pk1, 41.8781, -87.6298, "100 Parity St", "", 92),
            ("hp-ste", 1000000001, ak1_ste, pk1, 41.8785, -87.6298, "100 Parity St", "Suite 100", 92),
            ("hp-next", 1000000002, pk2, pk2, 41.8820, -87.6298, "200 Parity St", "Suite 200", 90),
        ],
    )
    await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", uses_service_locations=True)
    return ak1_ste, pk2


def _hydration_parity_item(first_mapping: dict[str, object]) -> dict[str, object]:
    return {
        "npi": int(first_mapping["npi_code"]),
        "address_key": str(first_mapping["address_key"]),
        "location_key": str(first_mapping["location_key"]),
        "distance": float(first_mapping["distance"]),
        "_cursor_distance_meters": float(first_mapping["cursor_distance_meters"]),
        "_cursor_npi": int(first_mapping["npi_code"]),
        "_cursor_address_key": str(first_mapping["address_key"]),
        "_geo_office_key": str(first_mapping["_geo_office_key"]),
        "_cursor_office_key": str(first_mapping["_geo_office_key"]),
        "_geo_shares_office": bool(first_mapping["_geo_shares_office"]),
        "_geo_location_key": str(first_mapping["location_key"]),
    }


async def _hydration_parity_query(adapter: _SaAdapter):
    """Build custom-import context and office.v1 nearby descriptor for hydration parity tests."""
    from sqlalchemy import literal, select

    from api.custom_import_provider_sql import ProviderImportQuery, compile_npi_entity_relation
    from process.custom_import.read_core import PreparedNpiEntityRelation

    proj = await current_provider_geo_search(adapter, schema="mrf", include_service_locations=True)
    relation = select(literal("1000000001").label("entity_value")).union_all(
        select(literal("1000000002").label("entity_value"))
    )
    imp_ctx = ProviderImportQuery(
        PreparedNpiEntityRelation(relation, (), "a" * 64, "b" * 64),
        compile_npi_entity_relation(relation),
        require_match=True,
    )
    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.address_score >= 45",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        use_office_identity=True,
        **nearby_search_fields(None, proj),
    )
    return imp_ctx, nearby


async def _run_hydration_parity_pages(adapter: _SaAdapter, ak1_ste: str, pk2: str) -> None:
    """Execute custom-import page 1, run prepare_near_office_page_hydration, and advance to page 2."""
    from api.provider_geo_sql import ImportedGeoQuery, build_imported_geo_statements

    imp_ctx, nearby = await _hydration_parity_query(adapter)
    params_by_name = {**_CHICAGO, "radius": 10.0}
    stmts1 = build_imported_geo_statements(imp_ctx, ImportedGeoQuery(nearby, params_by_name, 1, None))
    page1_rows = await adapter.all(stmts1.page, **stmts1.parameters)
    page_items = [_hydration_parity_item(dict(page1_rows[0]._mapping))]

    @asynccontextmanager
    async def _conn_factory():
        yield adapter

    def _pop(target_row, row_map, npi_val, ak_val, _tbl):
        target_row["npi"] = npi_val
        target_row["address_key"] = ak_val
        target_row["location_key"] = row_map["location_key"]

    await geo_office.prepare_near_office_page_hydration(
        page_items,
        nearby=nearby,
        query_parameters_by_name=params_by_name,
        connection_factory=_conn_factory,
        populate_row=_pop,
        view_mode="",
    )
    assert page_items[0]["address_key"] == ak1_ste
    _, anchor = geo_office.build_near_next_cursor(
        page_items,
        has_more=True,
        use_office_identity=True,
        is_imported=True,
        cursor_state=(None, True, 2, ()),
        encode_cursor=lambda *a: "unused",
    )
    stmts2 = build_imported_geo_statements(imp_ctx, ImportedGeoQuery(nearby, params_by_name, 1, (anchor[0], anchor[1])))
    assert int((await adapter.all(stmts2.anchor, **stmts2.parameters))[0][0]) == 1
    page2_rows = await adapter.all(stmts2.page, **stmts2.parameters)
    assert len(page2_rows) == 1 and str(page2_rows[0]._mapping["address_key"]) == pk2


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_custom_import_hydration_parity_between_pages_postgres():
    """Running prepare_near_office_page_hydration between custom-import pages preserves page-2 anchor lookup."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            ak1_ste, pk2 = await _seed_hydration_parity_fixture(conn)
        finally:
            await conn.close()
        async with engine.connect() as sa_conn:
            await _run_hydration_parity_pages(_SaAdapter(sa_conn), ak1_ste, pk2)
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)


@pytest.mark.parametrize("backend", ["python", "rust"])
def test_null_premise_and_unknown_precision_east_tower_block_cross_tower_collapse(monkeypatch, backend):
    """Unresolved NULL premise_key and unknown-precision East Tower copies both veto West Tower collapses."""
    import ptg2_address_canon as canon

    from api import npi_address_site_collapse_native as collapse_native
    from process.geo_search_office_key import group_rows_by_site, plan_geo_office_keys
    from tests.test_geo_search_office_collapse import _site_row

    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", backend)
    canon_bare, canon_west, canon_east = canon.canonicalize_batch(
        [
            ("700 Main St", "", "Chicago", "IL", "60601", "US"),
            ("700 Main St", "Suite 100 West Tower", "Chicago", "IL", "60601", "US"),
            ("700 Main St", "East Tower", "Chicago", "IL", "60601", "US"),
        ]
    )
    pk = canon_bare["premise_key"]
    assert canon_east["address_key"] == canon_bare["address_key"]

    null_premise_rows = [
        _site_row(5001, canon_bare["address_key"], pk, "lk-bare", "700 Main St", score=92),
        _site_row(
            5001, canon_west["address_key"], pk, "lk-west", "700 Main St", second_line="Suite 100 West Tower", score=92
        ),
        {
            **_site_row(
                5001, canon_east["address_key"], pk, "lk-east-null", "700 Main St", second_line="East Tower", score=92
            ),
            "premise_key": None,
        },
    ]
    vis_a, amb_a = group_rows_by_site(null_premise_rows)
    assert plan_geo_office_keys(vis_a, amb_a).merged_cluster_count == 0

    unknown_prec_rows = [
        _site_row(5002, canon_bare["address_key"], pk, "lk-bare2", "700 Main St", score=92),
        _site_row(
            5002, canon_west["address_key"], pk, "lk-west2", "700 Main St", second_line="Suite 100 West Tower", score=92
        ),
        {
            **_site_row(
                5002,
                canon_east["address_key"],
                pk,
                "lk-east-unk",
                "700 Main St",
                second_line="East Tower",
                score=92,
                is_visible_eligible=False,
            ),
            "address_precision": "unknown",
        },
    ]
    vis_b, amb_b = group_rows_by_site(unknown_prec_rows)
    assert plan_geo_office_keys(vis_b, amb_b).merged_cluster_count == 0


def test_null_calibrated_score_ranks_last_in_python_matching_sql_nulls_last():
    """Explicit NULL calibrated_score is preserved and ranked last, matching SQL DESC NULLS LAST."""
    ak_bare, ak_suite = _uuid(1701), _uuid(1702)
    bare_rec = geo_office._parse_sibling_record(
        SimpleNamespace(
            _mapping={
                "npi": 6001,
                "office_key": ak_suite,
                "address_key": ak_bare,
                "location_key": "lk-bare",
                "type": "practice",
                "member_distance_meters": 110.0,
                "_calibrated_score": 92,
                "_effective_score": 46,
            }
        )
    )
    suite_null_cal = geo_office._parse_sibling_record(
        SimpleNamespace(
            _mapping={
                "npi": 6001,
                "office_key": ak_suite,
                "address_key": ak_suite,
                "location_key": "lk-suite-null",
                "type": "practice",
                "member_distance_meters": 100.0,
                "_calibrated_score": None,
                "_effective_score": 95,
            }
        )
    )
    assert bare_rec is not None and suite_null_cal is not None
    assert suite_null_cal.calibrated_score is None
    ranked = sorted([suite_null_cal, bare_rec], key=geo_office._sibling_rank_key)
    assert ranked[0].location_key == "lk-bare"


def _managed_ngs_office_query() -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.max_network_score >= 45",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql='"cand"."network_geo_search"',
        search_has_network_scores=True,
        search_has_office_key=True,
        use_office_identity=True,
    )


@pytest.mark.asyncio
async def test_managed_singleton_binds_location_key_and_unresolved_shared_fails_closed():
    """Managed singleton rows bind exact location_key; unresolved shared offices fail closed with HTTP 503."""
    from sanic.exceptions import ServiceUnavailable

    ak_single, ak_shared = _uuid(1801), _uuid(1802)
    manifest = address_manifest()
    nearby = _managed_ngs_office_query()

    class _EmptySiblingConn:
        async def all(self, _stmt, **_kw):
            return []

    @asynccontextmanager
    async def _empty_factory():
        yield _EmptySiblingConn()

    with network_address_read_scope(manifest, (7, 42), access_scope_sha256="f" * 64):
        singleton_rows = [
            {
                "npi": 7001,
                "address_key": ak_single,
                "location_key": "lk-direct-x",
                "_geo_location_key": "lk-direct-x",
                "_geo_office_key": ak_single,
                "_geo_shares_office": False,
            }
        ]
        plan = await geo_office.prepare_near_office_page_hydration(
            singleton_rows,
            nearby=nearby,
            query_parameters_by_name={},
            connection_factory=_empty_factory,
            populate_row=lambda *a: None,
            view_mode="",
        )
        assert plan.allowed_location_keys_by_office == {(7001, ak_single): ("lk-direct-x",)}
        assert plan.merged_keys_by_office == {}

        unresolved_shared_rows = [
            {
                "npi": 7002,
                "address_key": ak_shared,
                "location_key": "lk-shared-1",
                "_geo_location_key": "lk-shared-1",
                "_geo_office_key": ak_shared,
                "_geo_shares_office": True,
            }
        ]
        with pytest.raises(ServiceUnavailable) as exc_info:
            await geo_office.prepare_near_office_page_hydration(
                unresolved_shared_rows,
                nearby=nearby,
                query_parameters_by_name={"in_lat": 41.8, "in_long": -87.6, "radius": 10.0},
                connection_factory=_empty_factory,
                populate_row=lambda *a: None,
                view_mode="",
            )
        assert exc_info.value.status_code == 503
        assert exc_info.value.headers.get("Cache-Control") == "private, no-store"
        assert isinstance(exc_info.value.__cause__, RegistryNetworkCatalogError)


def test_office_unscoped_name_keeps_zip5_valid():
    """office.v1 selective name probes keep covered a.zip5_valid instead of switching to live tiger.zcta5."""
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE, _projected_eligible_geo_cte

    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.address_score >= 45",
        ilike_clause=" AND d.provider_last_name ILIKE :name_like",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=EXACT_GEO_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql='"mrf"."provider_geo_search_g1"',
        search_provider_facts=True,
        search_has_address_score=True,
        search_has_npi_index=True,
        search_has_zip5_valid=True,
        search_has_office_key=True,
        use_office_identity=True,
        name_has_trigram=True,
    )
    unscoped = scope_sql.unscoped_name_scope(nearby)
    assert unscoped is not None
    page_sql = scope_sql.projected_unscoped_name_page_sql(
        nearby,
        unscoped,
        taxonomy_where="",
        search_geo_predicates=_search_geo_predicates,
        hydrated_geo_cte=_hydrated_geo_cte,
    )
    eligible_sql = _projected_eligible_geo_cte(
        nearby, spatial_first=False, cursor_bounded=False, radius=":radius * 1609.34"
    )
    assert eligible_sql is not None
    assert "tiger.zcta5" not in page_sql and "a.zip5_valid" in page_sql
    assert "tiger.zcta5" not in eligible_sql and "a.zip5_valid" in eligible_sql


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_staged_office_candidates_cleanup_restores_nestloop_and_validates_split_office():
    """Staged PGS/NGS office planning leaves zero intermediate tables, restores enable_nestloop, and catches splits."""
    from process import network_compact_preparation as compact_prep
    from process import network_geo_search_office as ngs_office_mod
    from process import provider_geo_search as pgs_mod

    assert set(ngs_office_mod.OFFICE_STAGE_TABLES) <= set(compact_prep._UNFINISHED_OUTPUTS)
    val_sql = pgs_mod._projection_count_validation_sql('"mrf"."provider_geo_search_g1"', has_office_cols=True)
    assert "count(DISTINCT office_key)" not in val_sql
    assert 'min(office_key::text COLLATE "C") <> max(office_key::text COLLATE "C")' in val_sql

    admin_conn, db_name, test_dsn, _sa_url = await _connect_test_db()
    conn = await asyncpg.connect(test_dsn)
    try:
        lineage = str(uuid4())
        await conn.execute(_PG_SCHEMA_SQL)
        await conn.execute(
            "INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage
        )
        await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
        pk, ak_bare, ak_ste = _uuid(1901), _uuid(1902), _uuid(1903)
        await conn.executemany(
            """INSERT INTO mrf.entity_address_unified (
                location_key, npi, address_key, premise_key, entity_type, lat, long, state_name, type,
                first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
            ) VALUES ($1,$2,$3,$4,'npi',$5,$6,'IL','primary',$7,$8,92,4,ARRAY[101],'60601','street')""",
            [
                ("lk-bare", 19001, ak_bare, pk, 41.8781, -87.6298, "100 Main St", ""),
                ("lk-ste", 19001, ak_ste, pk, 41.8781, -87.6298, "100 Main St", "Suite 100"),
            ],
        )
        await conn.execute("INSERT INTO mrf.npi (npi, entity_type_code) VALUES (19001, 1)")
        rebuild_outcome = await pgs_mod.rebuild_provider_geo_search(conn, schema="mrf", force=True)
        assert rebuild_outcome["status"] == "published"
        assert await conn.fetchval("SHOW enable_nestloop") == "on"
        leftover = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'mrf' AND tablename LIKE '%_office_%'"
        )
        assert leftover == []
        await conn.execute(
            'UPDATE "mrf"."provider_geo_search_g1" SET shares_identity = true WHERE location_key = \'lk-ste\''
        )
        await conn.execute(
            'INSERT INTO "mrf"."provider_geo_search_g1" '
            "(location_key, npi, address_key, lat, long, state_name, type, address_precision, "
            "taxonomy_array, zip5, address_score, source_count, entity_type_code, zip5_valid, "
            "geo, shares_identity, office_key, shares_office) "
            "SELECT 'lk-split', npi, address_key, lat, long, state_name, type, address_precision, "
            "taxonomy_array, zip5, address_score, source_count, entity_type_code, zip5_valid, "
            'geo, true, $1::uuid, false FROM "mrf"."provider_geo_search_g1" WHERE location_key = \'lk-ste\'',
            _uuid(1999),
        )
        with pytest.raises(pgs_mod.ProviderGeoSearchError, match="office_key"):
            await pgs_mod._validate_projection_counts(conn, '"mrf"."provider_geo_search_g1"', has_office_cols=True)
    finally:
        await conn.close()
        await _drop_test_db(admin_conn, db_name)
        await admin_conn.close()


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_pgs_midstage_failure_preserves_nestloop_and_cleans_intermediates(monkeypatch):
    """PGS mid-stage failure preserves caller enable_nestloop, cleans all stages, and empty sites short-circuit."""
    admin_conn, db_name, test_dsn, _sa_url = await _connect_test_db()
    conn = await asyncpg.connect(test_dsn)
    try:
        lineage = str(uuid4())
        await conn.execute(_PG_SCHEMA_SQL)
        await conn.execute(
            "INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage
        )
        await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
        pk, ak_bare, ak_ste = _uuid(1911), _uuid(1912), _uuid(1913)
        await conn.execute(
            """INSERT INTO mrf.entity_address_unified (
                location_key, npi, address_key, premise_key, entity_type, lat, long, state_name, type,
                first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
            ) VALUES ('lk-only',19002,$1,$2,'npi',41.8781,-87.6298,'IL','primary','100 Solo St','',92,4,ARRAY[101],'60601','street')""",
            ak_bare,
            pk,
        )
        await conn.execute("INSERT INTO mrf.npi (npi, entity_type_code) VALUES (19002, 1)")

        async def _unexpected_stage(*_args, **_kwargs):
            raise AssertionError("empty raw_sites must short-circuit before source stages")

        monkeypatch.setattr(pgs_builder, "_build_pgs_site_and_conflict_stages", _unexpected_stage)
        short_circuit_outcome = await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", force=True)
        assert short_circuit_outcome["status"] == "published"

        await conn.execute(
            """INSERT INTO mrf.entity_address_unified (
                location_key, npi, address_key, premise_key, entity_type, lat, long, state_name, type,
                first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
            ) VALUES ('lk-ste2',19002,$1,$2,'npi',41.8781,-87.6298,'IL','primary','100 Solo St','Suite 2',92,4,ARRAY[101],'60601','street')""",
            ak_ste,
            pk,
        )

        async def _boom(*_args, **_kwargs):
            raise RuntimeError("injected pgs stage failure")

        monkeypatch.setattr(pgs_builder, "_build_pgs_site_and_conflict_stages", _boom)
        await conn.execute("SET enable_nestloop = off")
        with pytest.raises(RuntimeError, match="injected pgs stage failure"):
            await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", force=True)
        assert await conn.fetchval("SHOW enable_nestloop") == "off"
        leftover = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'mrf' AND tablename LIKE '%_load%'"
        )
        assert leftover == []
    finally:
        await conn.close()
        await _drop_test_db(admin_conn, db_name)
        await admin_conn.close()


def _make_worker_pool_factory(test_dsn: str):
    """Build a real asyncpg worker pool factory matching production network_worker_pool_factory."""

    @asynccontextmanager
    async def _worker_pool_factory(*, max_workers: int = 1):
        worker_pool = await asyncpg.create_pool(test_dsn, min_size=1, max_size=max(1, max_workers))
        try:
            yield worker_pool
        finally:
            await worker_pool.close()

    return _worker_pool_factory


async def _fetch_leftover_scratch_tables(conn, schema_name: str, scratch_table_names: list[str]):
    return await conn.fetch(
        "SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = ANY($2::text[])",
        schema_name,
        scratch_table_names,
    )


async def _verify_post_commit_cleanup_paths(monkeypatch, conn, engine, copy_target, layout, pool_factory) -> None:
    """Verify post-commit failure cleans all 9 office stages + LOO on both phased_transaction and PTG approval session."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from process.network_geo_search_parallel import LOO_SCORES_TABLE
    from process.network_phase_transactions import network_worker_pool_factory, phased_transaction
    from process.registry_company_approval_fence import _phased_approval_session

    cand_schema = copy_target.schema_name
    scratch_table_names = [*ngs_office.OFFICE_STAGE_TABLES, LOO_SCORES_TABLE]

    async def _boom_after(*_args, **_kwargs):
        raise RuntimeError("injected post-commit failure")

    real_build_office_map = ngs_office.build_network_geo_office_map

    async def _build_with_inline_loo(conn_arg, schema_arg, *args, **kwargs):
        await conn_arg.execute(f'CREATE UNLOGGED TABLE "{schema_arg}"."{LOO_SCORES_TABLE}" (location_key text)')
        return await real_build_office_map(conn_arg, schema_arg, *args, **kwargs)

    with monkeypatch.context() as post_patch:
        post_patch.setattr(ngs_office, "build_network_geo_office_map", _build_with_inline_loo)
        post_patch.setattr(ngs_office, "stream_plan_office_map_from_candidates", _boom_after)
        with network_worker_pool_factory(pool_factory), pytest.raises(RuntimeError, match="post-commit"):
            async with phased_transaction(conn):
                await ngs.prepare_network_geo_search(conn, copy_target, layout)
        assert await _fetch_leftover_scratch_tables(conn, cand_schema, scratch_table_names) == []

        sessions = async_sessionmaker(expire_on_commit=False)
        async with engine.connect() as sa_conn:
            await sa_conn.execution_options(isolation_level="REPEATABLE READ")
            with network_worker_pool_factory(pool_factory), pytest.raises(RuntimeError, match="post-commit"):
                async with _phased_approval_session(sessions, sa_conn) as session:
                    raw_driver = (await (await session.connection()).get_raw_connection()).driver_connection
                    await ngs.prepare_network_geo_search(raw_driver, copy_target, layout)
    assert await _fetch_leftover_scratch_tables(conn, cand_schema, scratch_table_names) == []


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_ngs_phased_failure_before_and_after_commit_leaves_zero_intermediates(monkeypatch):
    """NGS phased failures before or after commit_phase clean all 9 office stages and LOO without self-locking."""
    from process.network_geo_search_parallel import LOO_SCORES_TABLE
    from process.network_phase_transactions import network_worker_pool_factory, phased_transaction

    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    conn = await asyncpg.connect(test_dsn)
    engine = create_async_engine(sa_url)
    try:
        cand_id = uuid4()
        cand_schema = f"network_candidate_{cand_id.hex}"
        await _create_ngs_candidate_tables(conn, cand_schema)
        await _seed_ngs_r2_cases(conn, cand_id, cand_schema)
        layout = CompactNetworkLayout(
            CompactAddressRelation(cand_schema, "network_slice_ref"),
            CompactAddressRelation("mrf", "entity_address_unified"),
            (CompactEdgeArtifact(str(cand_id), cand_schema),),
            custom=CompactAddressRelation(cand_schema, "custom_addresses"),
        )
        copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), cand_schema)
        scratch_table_names = [*ngs_office.OFFICE_STAGE_TABLES, LOO_SCORES_TABLE]
        pool_factory = _make_worker_pool_factory(test_dsn)

        async def _boom_before(*_args, **_kwargs):
            raise RuntimeError("injected pre-commit failure")

        with monkeypatch.context() as pre_patch:
            pre_patch.setattr(ngs_office, "_materialize_office_source_stages", _boom_before)
            with network_worker_pool_factory(pool_factory), pytest.raises(RuntimeError, match="pre-commit"):
                async with phased_transaction(conn):
                    await ngs.prepare_network_geo_search(conn, copy_target, layout)
        assert await _fetch_leftover_scratch_tables(conn, cand_schema, scratch_table_names) == []

        await _verify_post_commit_cleanup_paths(monkeypatch, conn, engine, copy_target, layout, pool_factory)
    finally:
        await engine.dispose()
        await conn.close()
        await _drop_test_db(admin_conn, db_name)
        await admin_conn.close()
