# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adversarial regression tests for office.v1 planning, indexing, hydration, and pagination."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from api import custom_import_provider_geo as custom_geo
from api import provider_detail_network_metadata as metadata
from api import provider_geo_office as geo_office
from api import provider_geo_scope_sql as scope_sql
from api.network_address_scope import network_address_read_scope, scoped_geo_search_capabilities
from api.npi_address_alias_hydration import bind_merged_office_location_keys, record_merged_office_location_keys
from api.provider_geo_sql import (
    NearbySqlQuery,
    _anchor_ctes,
    _hydrated_geo_cte,
    _search_geo_predicates,
    build_native_nearby_sql,
)
from process import provider_geo_search as pgs_builder
from process.geo_search_office_key import (
    group_rows_by_site,
    plan_geo_office_keys,
    stream_plan_office_map_from_candidates,
)
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_geo_search_office import _effective_address_source_sql
from tests.test_geo_search_office_collapse import (
    _CHICAGO,
    _NGS_EXTENSION_SQL,
    _PG_SCHEMA_SQL,
    _PRECISION_CLAUSE,
    _TYPE_CLAUSE,
    _connect_test_db,
    _drop_test_db,
    _SaAdapter,
    _site_row,
    _uuid,
)
from tests.test_provider_detail_network_metadata import _fact, _session
from tests.test_provider_profile_network_read import address_manifest


@pytest.mark.parametrize("backend", ["python", "rust"])
def test_hidden_exact_key_qualifier_variants_block_false_merges(monkeypatch, backend):
    """Hidden low-score and group_rank>1 variants sharing a visible address_key preserve qualifier conflicts."""
    import ptg2_address_canon as canon

    from api import npi_address_site_collapse_native as collapse_native

    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", backend)
    cases = [
        [("", 92, True), ("Suite 100 West Tower", 92, True), ("East Tower", 34, False)],
        [("Suite 100", 92, True), ("Bldg A Ste 100 Fl 3", 92, True), ("Ste 100 Fl 2", 34, False)],
        [("Ste 200", 92, True), ("Fl 2 Ste 200", 92, True), ("Fl 3 Ste 200", 92, False)],
    ]
    for entries in cases:
        raw_rows = []
        for idx, (second_line, score, is_vis) in enumerate(entries):
            canonical = canon.canonicalize_batch([("100 Oak Road", second_line, "Austin", "TX", "78701", "US")])[0]
            raw_rows.append(
                _site_row(
                    1003000001,
                    canonical["address_key"],
                    canonical["premise_key"],
                    f"lk-{idx}",
                    "100 Oak Road",
                    second_line=second_line,
                    score=score,
                    is_visible_eligible=is_vis,
                )
            )
        vis_by_site, amb_by_site = group_rows_by_site(raw_rows)
        planned = plan_geo_office_keys(vis_by_site, amb_by_site)
        assert planned.merged_cluster_count == 0, f"{backend} falsely merged {entries}"


def test_calibrated_score_equality_is_not_overridden_by_effective_loo_score():
    """Bare 96 and Suite 100 85 must remain separate even when both have max LOO effective_score 85."""
    pk = _uuid(501)
    rows = [
        _site_row(2001, pk, pk, "lk-bare", "500 Oak St", score=96, effective_score=85),
        _site_row(2001, _uuid(502), pk, "lk-ste", "500 Oak St", second_line="Suite 100", score=85, effective_score=85),
    ]
    vis_by_site, amb_by_site = group_rows_by_site(rows)
    planned = plan_geo_office_keys(vis_by_site, amb_by_site)
    assert planned.merged_cluster_count == 0


def test_conflicting_premise_key_excluded_from_collapse_and_keeps_ambiguity():
    """An address_key appearing under two distinct premises never collapses and still blocks bare folds."""
    pk_p, pk_q = _uuid(601), _uuid(602)
    ak_shared_conflict = _uuid(603)
    ak_suite_100 = _uuid(604)
    rows = [
        _site_row(2002, pk_p, pk_p, "lk-p-bare", "600 Main St", score=92),
        _site_row(2002, ak_suite_100, pk_p, "lk-p-s100", "600 Main St", second_line="Suite 100", score=92),
        _site_row(2002, ak_shared_conflict, pk_p, "lk-p-s200", "600 Main St", second_line="Suite 200", score=92),
        _site_row(2002, ak_shared_conflict, pk_q, "lk-q-s200", "602 Main St", second_line="Suite 200", score=92),
    ]
    vis_by_site, amb_by_site = group_rows_by_site(rows)
    assert all(row["address_key"] != ak_shared_conflict for row in vis_by_site[(2002, pk_p)])
    assert any(row["address_key"] == ak_shared_conflict for row in amb_by_site[(2002, pk_p)])
    assert plan_geo_office_keys(vis_by_site, amb_by_site).merged_cluster_count == 0


def test_score_floor_capability_gate_blocks_unscored_legacy_projection(monkeypatch):
    """office.v1 never activates without enforced score columns and never advertises without scores."""
    monkeypatch.setenv(geo_office.GEO_OFFICE_COLLAPSE_ENV, "true")
    legacy_nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql='"cand"."network_geo_search"',
        search_has_office_key=True,
        search_has_address_score=False,
        search_has_network_scores=False,
    )
    assert geo_office.apply_geo_office_identity(legacy_nearby, min_score=45).use_office_identity is False

    manifest = address_manifest()
    unscored_layout = CompactNetworkLayout(
        CompactAddressRelation(manifest.schema_name, "network_slice_ref"),
        manifest.address_relation,
        (CompactEdgeArtifact(manifest.candidate_id, manifest.schema_name),),
    )
    object.__setattr__(
        unscored_layout, "_geo_search", CompactAddressRelation(manifest.schema_name, "network_geo_search")
    )
    object.__setattr__(unscored_layout, "_geo_search_has_address_scores", False)
    object.__setattr__(unscored_layout, "_geo_search_has_office_key", True)
    assert unscored_layout.has_geo_search_office_key is True
    object.__setattr__(manifest, "_compact_layout", unscored_layout)
    with network_address_read_scope(manifest, (7,), access_scope_sha256="a" * 64):
        assert "search_has_office_key" not in scoped_geo_search_capabilities()


def test_custom_import_anchor_validates_for_noncanonical_member():
    """Custom-import anchor uses displayed address_key so _geo_payload and _anchor_ctes agree."""
    shown_ak, office_ak = _uuid(701), _uuid(702)
    provider_results = [
        {
            "npi": 1000000001,
            "address_key": shown_ak,
            "_cursor_distance_meters": 25.0,
            "_cursor_npi": 1000000001,
            "_cursor_address_key": shown_ak,
            "_cursor_office_key": office_ak,
        }
    ]
    next_cursor, anchor = geo_office.build_near_next_cursor(
        provider_results,
        has_more=True,
        use_office_identity=True,
        is_imported=True,
        cursor_state=(None, True, 2, ()),
        encode_cursor=lambda *a: "unused",
    )
    assert next_cursor is None
    assert anchor == ["1000000001", shown_ak]
    body = json.dumps(
        {
            "items": [{"npi": 1000000001, "address_key": shown_ak}],
            "total_count": 2,
            "next_cursor": None,
            "has_more": True,
            "result_identity": ["npi", "address_key"],
            "_custom_import_next_anchor": anchor,
        }
    ).encode("utf-8")
    validated = custom_geo._geo_payload(body, limit=5, include_total=True)
    assert validated["_custom_import_next_anchor"] == ["1000000001", shown_ak]
    assert "AND address_key = CAST(:__custom_import_geo_cursor_address_key AS uuid)" in _anchor_ctes()


async def _seed_custom_import_office_fixture(conn) -> tuple[str, str, str]:
    """Seed a PGS fixture with a filtered-out canonical suite and a second office for page 2."""
    lineage = str(uuid4())
    await conn.execute(_PG_SCHEMA_SQL)
    await conn.execute("INSERT INTO mrf.npi VALUES (1000000001, 1, 'Alpha'), (1000000002, 1, 'Beta')")
    await conn.execute("INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage)
    await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
    pk1, ak1_ste, pk2 = _uuid(981), _uuid(982), _uuid(983)
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi',$5,$6,'IL','practice',$7,$8,92,$9,ARRAY[1],'60601','street')""",
        [
            ("ci-bare", 1000000001, pk1, pk1, 41.8781, -87.6298, "100 Main St", "", 9),
            ("ci-ste", 1000000001, ak1_ste, pk1, 41.8781, -87.6298, "100 Main St", "Suite 100", 4),
            ("ci-next", 1000000002, pk2, pk2, 41.8820, -87.6298, "200 Oak St", "Suite 200", 9),
        ],
    )
    await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", uses_service_locations=True)
    return pk1, ak1_ste, pk2


async def _build_custom_import_context(adapter: _SaAdapter):
    """Build the imported provider query and office-enabled nearby descriptor for pagination tests."""
    from sqlalchemy import literal, select

    from api.custom_import_provider_sql import ProviderImportQuery, compile_npi_entity_relation
    from api.provider_geo_search import current_provider_geo_search, nearby_search_fields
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
        extra_clause="\n          AND a.confidence_score >= 45\n          AND a.source_count >= 8",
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


async def _assert_custom_import_two_pages(adapter: _SaAdapter, pk1: str, ak1_ste: str, pk2: str) -> None:
    """Verify page 1 anchor serialization, _geo_payload validation, and page 2 advancement on PostgreSQL."""
    from api.provider_geo_sql import ImportedGeoQuery, build_imported_geo_statements

    imp_ctx, nearby = await _build_custom_import_context(adapter)
    native_params_by_name = {**_CHICAGO, "radius": 10.0}
    stmts1 = build_imported_geo_statements(imp_ctx, ImportedGeoQuery(nearby, native_params_by_name, 1, None))
    rows1 = await adapter.all(stmts1.page, **stmts1.parameters)
    assert len(rows1) == 2
    first_map = rows1[0]._mapping
    assert str(first_map["address_key"]) == pk1 and str(first_map["_geo_office_key"]) == ak1_ste
    _, anchor1 = geo_office.build_near_next_cursor(
        [
            {
                "npi": 1000000001,
                "address_key": pk1,
                "_cursor_distance_meters": first_map["cursor_distance_meters"],
                "_cursor_npi": 1000000001,
                "_cursor_address_key": pk1,
                "_cursor_office_key": ak1_ste,
            }
        ],
        has_more=True,
        use_office_identity=True,
        is_imported=True,
        cursor_state=(None, True, 2, ()),
        encode_cursor=lambda *a: "unused",
    )
    payload1 = json.dumps(
        {
            "items": [{"npi": 1000000001, "address_key": pk1}],
            "total_count": 2,
            "next_cursor": None,
            "has_more": True,
            "result_identity": ["npi", "address_key"],
            "_custom_import_next_anchor": anchor1,
        }
    ).encode("utf-8")
    assert custom_geo._geo_payload(payload1, limit=1, include_total=True)["_custom_import_next_anchor"] == [
        "1000000001",
        pk1,
    ]
    stmts2 = build_imported_geo_statements(
        imp_ctx, ImportedGeoQuery(nearby, native_params_by_name, 1, (anchor1[0], anchor1[1]))
    )
    assert int((await adapter.all(stmts2.anchor, **stmts2.parameters))[0][0]) == 1
    rows2 = await adapter.all(stmts2.page, **stmts2.parameters)
    assert len(rows2) == 1 and int(rows2[0]._mapping["npi_code"]) == 1000000002
    assert str(rows2[0]._mapping["address_key"]) == pk2


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_custom_import_office_pagination_end_to_end_postgres():
    """Custom-import page 1 -> _geo_payload -> page 2 succeeds on PostgreSQL when shown address != office_key."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            pk1, ak1_ste, pk2 = await _seed_custom_import_office_fixture(conn)
        finally:
            await conn.close()
        async with engine.connect() as sa_conn:
            await _assert_custom_import_two_pages(_SaAdapter(sa_conn), pk1, ak1_ste, pk2)
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)


def _render_scoped_office_queries(nearby: NearbySqlQuery) -> tuple[str, ...]:
    unscoped = ("", "", True)
    return (
        scope_sql.projected_probed_name_page_sql(
            nearby,
            unscoped,
            taxonomy_where="",
            search_geo_predicates=_search_geo_predicates,
            hydrated_geo_cte=_hydrated_geo_cte,
        ),
        scope_sql.projected_unscoped_name_page_sql(
            nearby,
            unscoped,
            taxonomy_where="",
            search_geo_predicates=_search_geo_predicates,
            hydrated_geo_cte=_hydrated_geo_cte,
        ),
        scope_sql.projected_unscoped_name_eligible_cte(
            nearby,
            unscoped,
            relation_name="native_eligible_geo",
            filters="\n          AND a.address_score >= 45",
            lookup_filters="\n          AND a.address_score >= 45",
            radius=":radius * 1609.34",
            row_keys=("location_key",),
            tiebreaker="a.location_key ASC",
        ),
        scope_sql.projected_full_join_page_sql(
            nearby,
            ("plan_scope AS (SELECT 1 AS npi)", "plan_scope", "\n          AND a.address_score >= 45", ""),
            taxonomy_where="",
            search_geo_predicates=_search_geo_predicates,
            hydrated_geo_cte=_hydrated_geo_cte,
        ),
        scope_sql.projected_full_join_eligible_cte(
            nearby,
            ("plan_scope AS (SELECT 1 AS npi)", "plan_scope", ""),
            relation_name="native_eligible_geo",
            geo_source='"mrf"."provider_geo_search_g9" AS a',
            filters="\n          AND a.address_score >= 45",
            radius=":radius * 1609.34",
            row_keys=("location_key",),
            tiebreaker="a.location_key ASC",
        ),
    )


def test_name_and_plan_office_queries_keep_index_only_scans():
    """No office.v1 name or plan-scoped inner scan references uncovered office_location_keys."""
    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.address_score >= 45",
        ilike_clause=" AND d.provider_last_name ILIKE :name_like_0",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql='"mrf"."provider_geo_search_g9"',
        search_provider_facts=True,
        search_has_address_score=True,
        search_has_npi_index=True,
        search_has_office_key=True,
        use_office_identity=True,
        name_has_trigram=True,
    )
    rendered_queries = _render_scoped_office_queries(nearby)
    sql_probed = rendered_queries[0]
    for rendered in rendered_queries:
        assert "office_location_keys" not in rendered
    assert "SELECT *" not in sql_probed.split("page_geo AS MATERIALIZED")[1].split("hydrated_geo")[0]
    assert "a.office_key" in sql_probed and "a.shares_office" in sql_probed


@pytest.mark.asyncio
async def test_location_scoped_membership_hydration_restricts_physical_copies():
    """Collapsed nearby offices bind exact eligible location_keys into _READ_SQL and _FACTORED_READ_SQL."""
    ak_shown = "22222222-2222-4222-8222-222222222222"
    provider_rows = [{"npi": 1000000491, "address_key": ak_shown, "location_key": "lk-eligible-x"}]
    manifest = address_manifest()
    session = _session([{**_fact(address_key=ak_shown, network_id=7), "location_key": "lk-eligible-x"}])
    with (
        network_address_read_scope(manifest, (7, 42), access_scope_sha256="d" * 64),
        bind_merged_office_location_keys(),
    ):
        record_merged_office_location_keys({(1000000491, ak_shown): ("lk-eligible-x",)})
        await metadata.project_managed_collection_metadata(
            session, manifest, provider_rows, include_sources=False, include_evidence=False
        )
    executed_sql = str(session.execute.call_args[0][0])
    executed_params = session.execute.call_args[0][1]
    assert "CAST(:metadata_location_keys AS text[])" in executed_sql
    assert "address.location_key=requested.location_key" in executed_sql
    assert executed_params["metadata_location_keys"] == ["lk-eligible-x"]


class _UnmanagedHydrateConn:
    """Fake async connection returning eligible PGS siblings and full unified address rows."""

    def __init__(self, ak_bare: str, ak_suite: str) -> None:
        self._ak_bare = ak_bare
        self._ak_suite = ak_suite
        self.executed_queries: list[str] = []

    def _sibling_rows(self) -> list[SimpleNamespace]:
        return [
            SimpleNamespace(
                _mapping={
                    "npi": 3001,
                    "office_key": self._ak_suite,
                    "address_key": self._ak_bare,
                    "location_key": "lk-bare",
                    "type": "practice",
                    "member_distance_meters": 100.0,
                    "_effective_score": 52,
                }
            ),
            SimpleNamespace(
                _mapping={
                    "npi": 3001,
                    "office_key": self._ak_suite,
                    "address_key": self._ak_suite,
                    "location_key": "lk-suite",
                    "type": "practice",
                    "member_distance_meters": 101.5,
                    "_effective_score": 96,
                }
            ),
        ]

    async def all(self, statement, **_params):
        """Return synthetic sibling or unified address rows depending on query target."""
        sql = str(statement)
        self.executed_queries.append(sql)
        if "provider_geo_search_g1" in sql:
            return self._sibling_rows()
        return [
            SimpleNamespace(
                _mapping={
                    "npi": 3001,
                    "location_key": "lk-suite",
                    "address_key": self._ak_suite,
                    "second_line": "Suite 321",
                    "confidence_score": 96,
                    "source_count": 12,
                    "plans_network_array": [202],
                    "taxonomy_array": [11],
                    "procedures_array": [12],
                    "medications_array": [13],
                    "telephone_number": "555-0199",
                    "phone_number": "5550199",
                    "phone_extension": None,
                }
            ),
            SimpleNamespace(
                _mapping={
                    "npi": 3001,
                    "location_key": "lk-bare",
                    "address_key": self._ak_bare,
                    "second_line": "",
                    "confidence_score": 52,
                    "source_count": 3,
                    "plans_network_array": [101],
                    "aca_network_array": [303],
                    "taxonomy_array": [21],
                    "procedures_array": [22],
                    "medications_array": [23],
                }
            ),
        ]


def _populate_test_near_row(target_row, row_map, npi_val, ak_val, _table):
    target_row["npi"] = npi_val
    target_row["address_key"] = ak_val
    target_row["location_key"] = row_map["location_key"]
    target_row["second_line"] = row_map["second_line"]
    target_row["confidence_score"] = row_map["confidence_score"]
    target_row["source_count"] = row_map["source_count"]
    target_row["plans_network_array"] = list(row_map.get("plans_network_array") or [])
    target_row["taxonomy_array"] = list(row_map.get("taxonomy_array") or [])
    target_row["procedures_array"] = list(row_map.get("procedures_array") or [])
    target_row["medications_array"] = list(row_map.get("medications_array") or [])
    target_row["telephone_number"] = row_map.get("telephone_number")


def _unmanaged_upgrade_query() -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.npi IN (SELECT npi FROM plan_members)\n          AND a.address_score >= 45",
        ilike_clause=" AND d.provider_last_name ILIKE :q",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        search_table_sql='"mrf"."provider_geo_search_g1"',
        search_provider_facts=True,
        search_has_address_score=True,
        search_has_office_key=True,
        use_office_identity=True,
        plan_member_sql="SELECT npi FROM plan_members",
    )


@pytest.mark.asyncio
async def test_unmanaged_office_hydration_upgrades_score_and_unions_sibling_arrays():
    """Closer lower-score bare KNN hit upgrades to higher-score canonical suite and unions unmanaged arrays."""
    ak_bare, ak_suite = _uuid(801), _uuid(802)
    fake_conn = _UnmanagedHydrateConn(ak_bare, ak_suite)

    @asynccontextmanager
    async def _conn_factory():
        yield fake_conn

    provider_results = [
        {
            "npi": 3001,
            "address_key": ak_bare,
            "location_key": "lk-bare",
            "second_line": "",
            "confidence_score": 52,
            "source_count": 3,
            "distance": 0.06,
            "_cursor_distance_meters": 100.0,
            "_cursor_npi": 3001,
            "_cursor_address_key": ak_bare,
            "_geo_office_key": ak_suite,
            "_cursor_office_key": ak_suite,
            "_geo_shares_office": True,
            "_geo_location_key": "lk-bare",
            "plans_network_array": [101],
        }
    ]
    await geo_office.prepare_near_office_page_hydration(
        provider_results,
        nearby=_unmanaged_upgrade_query(),
        query_parameters_by_name={"in_lat": 41.8781, "in_long": -87.6298, "radius": 10.0},
        connection_factory=_conn_factory,
        populate_row=_populate_test_near_row,
        view_mode="",
    )
    upgraded = provider_results[0]
    assert upgraded["address_key"] == ak_suite and upgraded["_cursor_address_key"] == ak_suite
    assert upgraded["confidence_score"] == 96 and upgraded["source_count"] == 12
    assert upgraded["distance"] == 0.06 and upgraded["_cursor_distance_meters"] == 100.0
    assert upgraded["plans_network_array"] == [202, 101] and upgraded["aca_network_array"] == [303]
    assert upgraded["taxonomy_array"] == [11, 21]
    assert upgraded["procedures_array"] == [12, 22]
    assert upgraded["medications_array"] == [13, 23]
    assert "plan_members" not in fake_conn.executed_queries[0]
    assert "ILIKE" not in fake_conn.executed_queries[0]


@pytest.mark.asyncio
async def test_stream_plan_raises_on_malformed_candidate_row():
    """Malformed candidate rows missing required 'npi' raise ValueError instead of silent break."""

    class _BadConn:
        async def fetch(self, _sql, *_args):
            return [{"unexpected_column": 1}]

    with pytest.raises(ValueError, match="missing required column 'npi'"):
        await stream_plan_office_map_from_candidates(
            _BadConn(),
            schema_name="mrf",
            office_map_table_name="office_map",
            candidates_relation='"mrf"."office_candidates"',
            projection_name="test",
        )


def test_ngs_source_sql_aligns_partial_index_and_custom_null_premise_fallback():
    """NGS candidate source SQL uses service-type predicate and base premise fallback for custom rows."""
    cand_id = uuid4()
    cand_schema = f"network_candidate_{cand_id.hex}"
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact(str(cand_id), cand_schema),),
        custom=CompactAddressRelation(cand_schema, "custom_addresses"),
    )
    cols = frozenset(
        {"premise_key", "inferred_npi", "confidence_score", "first_line", "second_line", "source_record_ids"}
    )
    sql = _effective_address_source_sql(layout, cols, cols)
    assert "a.type IN ('primary', 'secondary', 'practice', 'site')" in sql
    assert "COALESCE(a.premise_key, sb.premise_key)" in sql
    assert "COALESCE(cardinality(a.source_record_ids), 0)::integer AS srid_count" in sql
    assert "COALESCE(a.npi, a.inferred_npi)" in sql
    assert "(a.npi IS NULL) AS is_inferred_npi" in sql


def _install_repin_stubs(monkeypatch, cand_schema: str, repinned_base: CompactAddressRelation, events: list) -> None:
    from process import network_geo_search_loo as loo_mod
    from process import network_geo_search_office as ngs_office
    from process import network_phase_transactions as phases

    async def _fake_extra(_conn, _target):
        return ("entity_type_code", "office_key", "shares_office", "office_location_keys"), True

    async def _fake_context(_conn, _staged, cur_layout, **_kw):
        events.append(("resolve_loo", cur_layout.base.table_name))
        return ("location_key",), True, True, None, '"cand"."loo_scores"'

    async def _fake_repin(_conn, base_rel):
        events.append(("repin", base_rel.table_name))
        return repinned_base

    async def _fake_enrichment(_conn, base_rel):
        events.append(("enrichment", base_rel.table_name))
        return SimpleNamespace(has_provider_facts=False, zcta_table=None)

    async def _fake_office_map(_conn, _schema, _staged, cur_layout, **_kw):
        events.append(("office_map", cur_layout.base.table_name))
        return f'"{cand_schema}"."network_geo_search_office_map"'

    async def _fake_materialize(_conn, copy_spec):
        events.append(("materialize", copy_spec.layout.base.table_name))
        return "INSERT 0 1"

    monkeypatch.setattr(loo_mod, "_resolve_target_extra_columns", _fake_extra)
    monkeypatch.setattr(loo_mod, "_resolve_staged_loo_context", _fake_context)
    monkeypatch.setattr(phases, "phase_address_heap", _fake_repin)
    monkeypatch.setattr(loo_mod, "_resolve_enrichment_inputs", _fake_enrichment)
    monkeypatch.setattr(ngs_office, "build_network_geo_office_map", _fake_office_map)
    monkeypatch.setattr(loo_mod, "_materialize_geo_search_target", _fake_materialize)


@pytest.mark.asyncio
async def test_copy_geo_search_repins_base_heap_after_parallel_loo(monkeypatch):
    """copy_geo_search_with_loo_scores repins layout.base after parallel LOO commits phases."""
    from process import network_geo_search_loo as loo_mod

    cand_id = uuid4()
    cand_schema = f"network_candidate_{cand_id.hex}"
    old_base = CompactAddressRelation("mrf", "entity_address_unified")
    repinned_base = CompactAddressRelation("mrf", "entity_address_unified_retained_99")
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        old_base,
        (CompactEdgeArtifact(str(cand_id), cand_schema),),
    )
    events: list[tuple[str, object]] = []
    _install_repin_stubs(monkeypatch, cand_schema, repinned_base, events)

    class _Conn:
        async def execute(self, _sql, *_args):
            return "DROP TABLE"

    status, meta = await loo_mod.copy_geo_search_with_loo_scores(
        _Conn(), f'"{cand_schema}"."network_geo_search"', f'"{cand_schema}"."staged"', layout
    )
    assert status == "INSERT 0 1" and meta["office_key_populated"] is True
    assert events == [
        ("resolve_loo", "entity_address_unified"),
        ("repin", "entity_address_unified"),
        ("enrichment", "entity_address_unified_retained_99"),
        ("office_map", "entity_address_unified_retained_99"),
        ("materialize", "entity_address_unified_retained_99"),
    ]


@pytest.mark.asyncio
async def test_unresolved_code_filter_rejects_deferred_invalid_cursor(monkeypatch):
    """Deferred office.v1 cursor still returns 400 InvalidUsage when procedure_codes resolve to nothing."""
    import sanic.exceptions
    from sanic.request.parameters import RequestParameters

    from api.endpoint import npi as npi_ep
    from api.provider_geo_cursor import encode_nearby_cursor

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
    mismatched_cursor = encode_nearby_cursor("different-filter-scope", 10.0, 1001, _uuid(1))
    for bad_cursor in ("not-a-valid-cursor", mismatched_cursor):
        fake_request = SimpleNamespace(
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
            await npi_ep.get_near_npi.__wrapped__(fake_request)


async def _seed_pgs_facility_and_inferred_fixture(conn) -> tuple[str, str]:
    lineage = str(uuid4())
    await conn.execute(_PG_SCHEMA_SQL + "ALTER TABLE mrf.entity_address_unified ADD COLUMN inferred_npi bigint;")
    await conn.execute("INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage)
    await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
    pk_fac, pk_inf = _uuid(901), _uuid(902)
    fixture_rows = [
        ("fac-bare", 1001, None, pk_fac, pk_fac, "npi", 41.8781, -87.6298, "primary", "900 Main St", ""),
        ("fac-s100", 1001, None, _uuid(911), pk_fac, "npi", 41.8781, -87.6298, "primary", "900 Main St", "Suite 100"),
        ("fac-s200", 1001, None, _uuid(912), pk_fac, "facility_anchor", None, None, "site", "900 Main St", "Suite 200"),
        ("inf-bare", 1002, None, pk_inf, pk_inf, "npi", 41.8791, -87.6298, "primary", "901 Oak St", ""),
        ("inf-s100", 1002, None, _uuid(921), pk_inf, "npi", 41.8791, -87.6298, "primary", "901 Oak St", "Suite 100"),
        ("inf-s200", None, 1002, _uuid(922), pk_inf, "npi", 41.8791, -87.6298, "primary", "901 Oak St", "Suite 200"),
    ]
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, inferred_npi, address_key, premise_key, entity_type, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3,$4::uuid,$5::uuid,$6,$7,$8,'IL',$9,$10,$11,92,5,ARRAY[1],'60601','street')""",
        fixture_rows,
    )
    return pk_fac, pk_inf


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_pgs_facility_anchor_and_inferred_npi_block_folds():
    """PGS stages facility_anchor site rows and inferred_npi rows as ambiguity without emitting them."""
    admin_conn, db_name, test_dsn, _sa_url = await _connect_test_db()
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            pk_fac, pk_inf = await _seed_pgs_facility_and_inferred_fixture(conn)
            await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", uses_service_locations=False)
            projected_rows = await conn.fetch(
                "SELECT location_key, office_key::text FROM mrf.provider_geo_search_g1 ORDER BY location_key"
            )
            by_lk = {entry["location_key"]: entry["office_key"] for entry in projected_rows}
            assert set(by_lk) == {"fac-bare", "fac-s100", "inf-bare", "inf-s100"}
            assert by_lk["fac-bare"] == pk_fac and by_lk["inf-bare"] == pk_inf
        finally:
            await conn.close()
    finally:
        await _drop_test_db(admin_conn, db_name)


async def _seed_ngs_precision_and_custom_fixture(conn) -> tuple[str, str, str]:
    """Seed an NGS candidate with an unknown-precision physical copy and custom NULL premise_key shadow."""
    from process import network_geo_search as ngs
    from process.network_membership_copy import MembershipCopyTarget

    cand_id = uuid4()
    cand_schema = f"network_candidate_{cand_id.hex}"
    await conn.execute(
        _PG_SCHEMA_SQL
        + _NGS_EXTENSION_SQL
        + f"""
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
    pk1, ak_s100, pk2 = _uuid(951), _uuid(952), _uuid(961)
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, row_origin, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi','base',$5,$6,'IL','practice',$7,$8,$9,5,ARRAY[1],'60601',$10)""",
        [
            ("loc-a", 1001, pk1, pk1, 41.8781, -87.6298, "700 Main St", "", 92, "street"),
            ("loc-b", 1001, ak_s100, pk1, 41.8782, -87.6298, "700 Main St", "Suite 100", 92, "street"),
            ("loc-c", 1001, ak_s100, pk1, 41.8783, -87.6298, "700 Main St", "Suite 100", 92, "unknown"),
            ("loc-d", 1002, pk2, pk2, 41.8800, -87.6298, "800 Oak St", "", 92, "street"),
            ("loc-e", 1002, _uuid(962), pk2, 41.8800, -87.6298, "800 Oak St", "Suite 100", 92, "street"),
            ("loc-f", 1002, _uuid(963), pk2, 41.8800, -87.6298, "800 Oak St", "Suite 200", 34, "street"),
        ],
    )
    await conn.execute(
        f"INSERT INTO \"{cand_schema}\".custom_addresses SELECT * FROM mrf.entity_address_unified WHERE location_key = 'loc-f'"
    )
    await conn.execute(f"UPDATE \"{cand_schema}\".custom_addresses SET premise_key = NULL WHERE location_key = 'loc-f'")
    slice_x, slice_y, slice_z = uuid4(), uuid4(), uuid4()
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_slice_ref VALUES ($1,$2,$3,$4)',
        [(cand_id, 10, 0, slice_x), (cand_id, 20, 0, slice_y), (cand_id, 30, 0, slice_z)],
    )
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_office_edge VALUES ($1,$2)',
        [(slice_x, "loc-a"), (slice_z, "loc-b"), (slice_y, "loc-c"), (slice_x, "loc-d"), (slice_x, "loc-e")],
    )
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact(str(cand_id), cand_schema),),
        custom=CompactAddressRelation(cand_schema, "custom_addresses"),
    )
    copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), cand_schema)
    async with conn.transaction():
        assert await ngs.prepare_network_geo_search(conn, copy_target, layout) is not None
    return cand_schema, ak_s100, pk2


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_ngs_unknown_precision_and_custom_null_premise():
    """NGS expands office_location_keys across non-street copies and resolves custom NULL premise_key fallbacks."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            cand_schema, ak_s100, pk2 = await _seed_ngs_precision_and_custom_fixture(conn)
            projected_rows = await conn.fetch(
                f'SELECT location_key, office_key::text, office_location_keys FROM "{cand_schema}".network_geo_search '
                "ORDER BY location_key"
            )
            by_lk = {entry["location_key"]: entry for entry in projected_rows}
            assert by_lk["loc-a"]["office_key"] == ak_s100 and by_lk["loc-c"]["office_key"] == ak_s100
            assert by_lk["loc-a"]["office_location_keys"] == ["loc-a", "loc-b", "loc-c"]
            assert by_lk["loc-d"]["office_key"] == pk2
        finally:
            await conn.close()

        async with engine.connect() as sa_conn:
            adapter = _SaAdapter(sa_conn)
            scoped_sql = (
                f'(SELECT * FROM ONLY "{cand_schema}"."network_geo_search" '
                "WHERE canonical_network_ids && CAST(:_canonical_network_ids AS INTEGER[]))"
            )
            nearby = NearbySqlQuery(
                taxonomy_conditions="1=1",
                extra_clause="\n          AND a.max_network_score >= 45",
                ilike_clause="",
                use_taxonomy_filter=False,
                primary_only=False,
                address_table_sql="mrf.entity_address_unified",
                geo_precision_clause=_PRECISION_CLAUSE,
                geo_type_clause=_TYPE_CLAUSE,
                search_table_sql=scoped_sql,
                search_has_network_scores=True,
                search_has_office_key=True,
                use_office_identity=True,
            )
            params_xy_by_name = {**_CHICAGO, "radius": 10.0, "_canonical_network_ids": [10, 20]}
            page_xy = await adapter.all(
                text(build_native_nearby_sql(nearby, use_search_page=True)), **params_xy_by_name, limit=5
            )
            first_1001 = next(
                dict(page_row._mapping, npi=1001) for page_row in page_xy if int(page_row._mapping["npi_code"]) == 1001
            )
            resolution = await geo_office.resolve_page_office_siblings(
                adapter, [first_1001], nearby=nearby, query_parameters_by_name=params_xy_by_name
            )
            assert resolution.eligible_lks_by_office[(1001, ak_s100)] == ("loc-a", "loc-c")
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)
