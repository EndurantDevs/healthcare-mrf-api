# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL integration tests for office.v1 nearby geo-search deduplication."""

from __future__ import annotations

import json
import os
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from api import provider_geo_office as geo_office
from api.endpoint import npi as npi_endpoint
from api.provider_geo_cursor import decode_nearby_cursor, encode_nearby_cursor
from api.provider_geo_search import current_provider_geo_search, nearby_search_fields
from api.provider_geo_sql import (
    NearbySqlQuery,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
    nearby_batch_identities,
)
from process import provider_geo_search as pgs_builder
from process.geo_search_office_key import group_rows_by_site, plan_geo_office_keys
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_geo_search_candidate,
    replace_compact_layout_base,
)
from process.network_published_api_pin import _bind_layout_extensions

_CHICAGO = {"in_long": -87.6298, "in_lat": 41.8781}
_TYPE_CLAUSE = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
_PRECISION_CLAUSE = "AND COALESCE(a.address_precision, '') <> 'city_zip'"


def _uuid(seed: int) -> str:
    return str(UUID(int=0x10000000000000000000000000000000 + seed))


def _site_row(
    npi: int,
    ak: str,
    pk: str,
    lk: str,
    first_line: str,
    **overrides: object,
) -> dict[str, object]:
    score = int(overrides.get("score", 92))
    second_line = str(overrides.get("second_line", ""))
    row_by_field: dict[str, object] = {
        "npi": npi,
        "address_key": ak,
        "premise_key": pk,
        "location_key": lk,
        "entity_type": str(overrides.get("entity_type", "npi")),
        "type": str(overrides.get("row_type", "practice")),
        "address_precision": str(overrides.get("address_precision", "street")),
        "first_line": first_line,
        "second_line": second_line,
        "formatted_address": f"{first_line} {second_line}".strip(),
        "address_score": score,
        "confidence_score": score,
        "source_count": int(overrides.get("source_count", 5)),
        "distinct_payer_count": int(overrides.get("distinct_payer_count", 3)),
        "distinct_fhir_payer_count": int(overrides.get("distinct_fhir_payer_count", 2)),
        "is_visible_eligible": bool(overrides.get("is_visible_eligible", True)),
    }
    if "effective_score" in overrides:
        row_by_field["effective_score"] = overrides["effective_score"]
    if "is_inferred_npi" in overrides:
        row_by_field["is_inferred_npi"] = bool(overrides["is_inferred_npi"])
    return row_by_field


def test_plan_geo_office_keys_mixed_score_duplicate():
    """Mixed-score copies K(92)+K(34) merge cleanly with Ste100(92) without self-ambiguity."""
    pk = _uuid(1)
    ak_bare = pk
    ak_suite = _uuid(12)
    rows = [
        _site_row(1001, ak_bare, pk, "lk-bare-92", "100 Main St", score=92),
        _site_row(1001, ak_bare, pk, "lk-bare-34", "100 Main St", score=34, is_visible_eligible=False),
        _site_row(1001, ak_suite, pk, "lk-ste-92", "100 Main St", second_line="Suite 100", score=92),
    ]
    vis_by_site, amb_by_site = group_rows_by_site(rows)
    planned = plan_geo_office_keys(vis_by_site, amb_by_site)
    assert planned.merged_cluster_count == 1
    mapping_by_ak = {str(ak): (str(ok), lks) for _npi, ak, ok, lks in planned.records}
    assert set(mapping_by_ak) == {ak_bare, ak_suite}
    assert mapping_by_ak[ak_bare] == (ak_suite, ["lk-bare-92", "lk-ste-92"])
    assert mapping_by_ak[ak_suite] == (ak_suite, ["lk-bare-92", "lk-ste-92"])


def test_plan_geo_office_keys_low_score_ambiguity():
    """A <45 sibling suite blocks Pass-2 bare folding while equivalent spellings still fold."""
    pk_blocked = _uuid(2)
    blocked_rows = [
        _site_row(1002, pk_blocked, pk_blocked, "lk-b1", "200 Oak Ave", score=92),
        _site_row(1002, _uuid(22), pk_blocked, "lk-s100", "200 Oak Ave", second_line="Ste 100", score=92),
        _site_row(
            1002,
            _uuid(23),
            pk_blocked,
            "lk-s200",
            "200 Oak Ave",
            second_line="Ste 200",
            score=34,
            is_visible_eligible=False,
        ),
    ]
    vis_by_site, amb_by_site = group_rows_by_site(blocked_rows)
    blocked = plan_geo_office_keys(vis_by_site, amb_by_site)
    assert blocked.merged_cluster_count == 0
    assert blocked.records == []

    pk_equiv = _uuid(3)
    ak_s = _uuid(32)
    equiv_rows = [
        _site_row(1003, pk_equiv, pk_equiv, "lk-eb", "300 Pine Rd", score=92),
        _site_row(1003, ak_s, pk_equiv, "lk-es", "300 Pine Rd", second_line="Ste 100", score=92),
        _site_row(
            1003,
            _uuid(33),
            pk_equiv,
            "lk-eu",
            "300 Pine Rd",
            second_line="Unit 100",
            score=34,
            is_visible_eligible=False,
        ),
    ]
    vis_eq_by_site, amb_eq_by_site = group_rows_by_site(equiv_rows)
    equiv = plan_geo_office_keys(vis_eq_by_site, amb_eq_by_site)
    assert equiv.merged_cluster_count == 1
    assert {str(ok) for _npi, _ak, ok, _lks in equiv.records} == {ak_s}


def test_plan_geo_office_keys_facility_anchor_blocks():
    """facility_anchor rows never merge into visible NPI offices and still block ambiguous Pass-2 folds."""
    pk = _uuid(4)
    rows = [
        _site_row(1004, pk, pk, "lk-fb", "400 Elm St", score=92),
        _site_row(1004, _uuid(42), pk, "lk-fs1", "400 Elm St", second_line="Suite 100", score=92),
        _site_row(
            1004,
            _uuid(43),
            pk,
            "lk-fa",
            "400 Elm St",
            second_line="Suite 200",
            score=95,
            entity_type="facility_anchor",
        ),
    ]
    vis_by_site, amb_by_site = group_rows_by_site(rows)
    assert len(vis_by_site[(1004, pk)]) == 2
    assert len(amb_by_site[(1004, pk)]) == 1
    assert plan_geo_office_keys(vis_by_site, amb_by_site).merged_cluster_count == 0


def _build_compact_office_descriptor(cand_uuid: UUID, schema: str) -> tuple[dict[str, object], dict[str, object]]:
    from process import network_geo_search as ngs

    scope_by_field = {
        "dataset_id": str(uuid4()),
        "schema_id": str(uuid4()),
        "producer_id": str(uuid4()),
        "candidate_id": str(cand_uuid),
        "schema_name": schema,
    }
    descriptor_by_field: dict[str, object] = {
        "contract": ngs.CONTRACT,
        "scope": scope_by_field,
        "table_name": ngs.TABLE,
        "row_count": 1,
        "sources": {
            "ref_map": {"schema_name": schema, "table_name": "network_slice_ref"},
            "base": {"schema_name": "mrf", "table_name": "entity_address_unified"},
            "custom": None,
            "artifacts": [{"candidate_id": str(cand_uuid), "schema_name": schema}],
        },
        "indexes": [
            {
                "name": f"{ngs.TABLE}_pkey",
                "definition": f"CREATE UNIQUE INDEX {ngs.TABLE}_pkey ON {schema}.{ngs.TABLE} USING btree (location_key)",
            },
            {
                "name": f"{ngs.TABLE}_gn",
                "definition": f"CREATE INDEX {ngs.TABLE}_gn ON {schema}.{ngs.TABLE} USING gist (geo, canonical_network_ids gist__intbig_ops) INCLUDE (max_network_score) WHERE (type = ANY (ARRAY['primary','secondary','practice','site']))",
            },
        ],
    }
    descriptor_by_field["sha256"] = ngs._digest(descriptor_by_field)
    assert ngs._descriptor(descriptor_by_field)["contract"] == ngs.CONTRACT
    return scope_by_field, descriptor_by_field


def test_compact_layout_office_flag_survives_rotation():
    """Outer serving_readiness geo_search_office_key flag binds on both paths and survives base rotation."""
    cand_uuid = uuid4()
    schema = f"network_candidate_{cand_uuid.hex}"
    base = CompactAddressRelation("mrf", "entity_address_unified")
    rotated_base = CompactAddressRelation("mrf", "entity_address_unified_retained_1")
    layout = CompactNetworkLayout(
        CompactAddressRelation(schema, "network_slice_ref"),
        base,
        (CompactEdgeArtifact(str(cand_uuid), schema),),
    )
    scope_by_field, descriptor_by_field = _build_compact_office_descriptor(cand_uuid, schema)
    serving_by_field = {
        "geo_search": descriptor_by_field,
        "city_search": True,
        "network_search": True,
        "geo_search_office_key": True,
        "edge_artifacts": [{"candidate_id": str(cand_uuid), "schema_name": schema}],
    }
    candidate_by_field = {**scope_by_field, "validation_json": json.dumps({"serving_readiness": serving_by_field})}

    bound = bind_compact_geo_search_candidate(layout, candidate_by_field)
    assert bound.has_geo_search_office_key is True
    assert replace_compact_layout_base(bound, rotated_base).has_geo_search_office_key is True

    pinned = _bind_layout_extensions(layout, schema, serving_by_field, descriptor_by_field)
    assert pinned.has_geo_search_office_key is True
    assert replace_compact_layout_base(pinned, rotated_base).has_geo_search_office_key is True


def test_office_mode_gate_and_cursor_isolation(monkeypatch):
    """office.v1 activates only under exact gates and rejects native and custom-import cursors across modes."""
    monkeypatch.delenv(geo_office.GEO_OFFICE_COLLAPSE_ENV, raising=False)
    assert not geo_office.should_use_geo_office_identity(
        min_score=45, has_office_key=True, has_search_projection=True, is_combined_po=False
    )
    monkeypatch.setenv(geo_office.GEO_OFFICE_COLLAPSE_ENV, "true")
    assert geo_office.should_use_geo_office_identity(
        min_score=45, has_office_key=True, has_search_projection=True, is_combined_po=False
    )
    assert not geo_office.should_use_geo_office_identity(
        min_score=44, has_office_key=True, has_search_projection=True, is_combined_po=False
    )
    assert not geo_office.should_use_geo_office_identity(
        min_score=45, has_office_key=False, has_search_projection=True, is_combined_po=False
    )
    assert not geo_office.should_use_geo_office_identity(
        min_score=45, has_office_key=True, has_search_projection=True, is_combined_po=True
    )

    args_by_name = {"lat": "41.8781", "long": "-87.6298", "radius": "10", "min_address_score": "45"}
    scope_addr = npi_endpoint._nearby_cursor_scope(args_by_name)
    scope_off = npi_endpoint._nearby_cursor_scope(
        args_by_name, use_office_identity=True, office_geo_source='"mrf"."provider_geo_search_g5"'
    )
    scope_off_g6 = npi_endpoint._nearby_cursor_scope(
        args_by_name, use_office_identity=True, office_geo_source='"mrf"."provider_geo_search_g6"'
    )
    assert scope_addr != scope_off != scope_off_g6

    from sanic.exceptions import InvalidUsage

    token_off = encode_nearby_cursor(scope_off, 12.5, 1001, _uuid(99))
    assert decode_nearby_cursor(token_off, scope_off) == (12.5, 1001, _uuid(99))
    with pytest.raises(InvalidUsage):
        decode_nearby_cursor(token_off, scope_addr)
    with pytest.raises(InvalidUsage):
        decode_nearby_cursor(token_off, scope_off_g6)


@pytest.mark.asyncio
async def test_custom_import_cursor_rejects_mode_switch():
    """Custom-import geo cursors embed office.v1 mode and projection source in query_fingerprint."""
    from sanic.request.parameters import RequestParameters

    from api.custom_import_provider_geo import _GeoCursorBinding
    from process.custom_import.read_contracts import CustomImportReadCursorError, PinnedReadTarget

    pinned_target = PinnedReadTarget(
        dataset_id=1,
        generation_id=1,
        definition_revision_id=1,
        schema_revision_id=1,
        profile_id="default_profile",
    )
    prepared = SimpleNamespace(query_fingerprint="qfp", authorization_scope_sha256="c" * 64)
    import_ctx = SimpleNamespace(prepared=prepared, require_match=True)
    secret = b"0" * 32
    session = object()

    binding_off = _GeoCursorBinding(
        session, pinned_target, import_ctx, RequestParameters({"limit": ["5"]}), secret, 1_700_000_000
    )
    await binding_off.prepare(
        session=session,
        address_table_sql="mrf.entity_address_unified",
        nearby_identity_mode=geo_office.OFFICE_IDENTITY_MODE,
        nearby_office_source='"mrf"."provider_geo_search_g5"',
    )
    token_off = binding_off.next_cursor(["1000000001", _uuid(77)])
    assert token_off is not None

    binding_addr = _GeoCursorBinding(
        session,
        pinned_target,
        import_ctx,
        RequestParameters({"limit": ["5"], "cursor": [token_off]}),
        secret,
        1_700_000_001,
    )
    with pytest.raises(CustomImportReadCursorError):
        await binding_addr.prepare(session=session, address_table_sql="mrf.entity_address_unified")


def _fake_sibling_row(npi: int, office_key: str, address_key: str, location_key: str, dist: float) -> SimpleNamespace:
    return SimpleNamespace(
        _mapping={
            "npi": npi,
            "office_key": office_key,
            "address_key": address_key,
            "location_key": location_key,
            "type": "practice",
            "member_distance_meters": dist,
            "_effective_score": 92,
        }
    )


@pytest.mark.asyncio
async def test_resolve_eligible_merged_office_excludes_out_of_scope():
    """Only siblings passing exact request predicates are bound; out-of-scope siblings are excluded."""
    shown_ak, eligible_sibling_ak, ineligible_sibling_ak = _uuid(51), _uuid(52), _uuid(53)
    office_key = shown_ak
    captured_queries: list[tuple[str, dict[str, object]]] = []

    class _FakeConn:
        async def all(self, statement, **params):
            captured_queries.append((str(statement), params))
            return [
                _fake_sibling_row(1005, office_key, shown_ak, "lk-1", 10.0),
                _fake_sibling_row(1005, office_key, eligible_sibling_ak, "lk-2", 12.0),
            ]

    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.address_score >= 45",
        ilike_clause="",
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
    )
    provider_results = [
        {
            "npi": 1005,
            "address_key": shown_ak,
            "_geo_office_key": office_key,
            "_geo_shares_office": True,
            "_geo_location_key": "lk-1",
        }
    ]
    merged_by_office = await geo_office.resolve_eligible_merged_office_keys(
        _FakeConn(),
        provider_results,
        nearby=nearby,
        query_parameters_by_name={"in_lat": 41.8781, "in_long": -87.6298, "radius": 10.0},
    )
    assert merged_by_office == {(1005, shown_ak): (shown_ak, eligible_sibling_ak)}
    assert ineligible_sibling_ak not in merged_by_office[(1005, shown_ak)]
    assert "a.npi = ANY(CAST(:_office_sibling_npis AS bigint[]))" in captured_queries[0][0]
    assert "a.office_key = ANY(CAST(:_office_sibling_office_keys AS uuid[]))" in captured_queries[0][0]
    assert captured_queries[0][1]["_office_sibling_npis"] == [1005]
    assert captured_queries[0][1]["_office_sibling_office_keys"] == [office_key]


async def _connect_test_db():
    admin_dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not admin_dsn:
        pytest.skip("Set NETWORK_REGISTRY_TEST_DSN to run PostgreSQL office.v1 integration tests")
    db_name = f"geo_office_{uuid4().hex[:10]}"
    admin_conn = await asyncpg.connect(admin_dsn)
    await admin_conn.execute(f'CREATE DATABASE "{db_name}"')
    base_url = make_url(admin_dsn)
    test_dsn = base_url.set(database=db_name).render_as_string(hide_password=False)
    sa_url = base_url.set(drivername="postgresql+asyncpg", database=db_name).render_as_string(hide_password=False)
    return admin_conn, db_name, test_dsn, sa_url


async def _drop_test_db(admin_conn, db_name: str) -> None:
    await admin_conn.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
        db_name,
    )
    await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
    await admin_conn.close()


_PG_SCHEMA_SQL = """
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS intarray;
CREATE SCHEMA mrf;
CREATE TABLE mrf.entity_address_unified (
    location_key varchar(64) PRIMARY KEY,
    npi bigint,
    address_key uuid,
    premise_key uuid,
    entity_type varchar(32) DEFAULT 'npi',
    row_origin varchar(32) DEFAULT 'base',
    lat numeric(11,8),
    long numeric(11,8),
    state_name varchar,
    state_code varchar,
    type varchar(32),
    address_precision varchar(32),
    first_line text,
    second_line text,
    formatted_address text,
    taxonomy_array integer[],
    zip5 varchar(5),
    postal_code varchar(20),
    confidence_score smallint DEFAULT 60,
    source_count integer NOT NULL DEFAULT 1,
    distinct_payer_count integer DEFAULT 2,
    distinct_fhir_payer_count integer DEFAULT 1,
    source_record_ids text[],
    is_pmb boolean DEFAULT false
);
CREATE TABLE mrf.npi (
    npi bigint PRIMARY KEY,
    entity_type_code integer,
    provider_last_name varchar
);
CREATE TABLE mrf.npi_taxonomy (
    npi bigint,
    healthcare_provider_taxonomy_code varchar,
    healthcare_provider_primary_taxonomy_switch varchar
);
CREATE TABLE mrf.nucc_taxonomy (
    code varchar PRIMARY KEY,
    int_code integer,
    classification varchar,
    display_name varchar
);
CREATE TABLE mrf.entity_address_result_generation (
    local_lineage_id uuid,
    local_generation bigint,
    origin_lineage_id uuid,
    origin_generation bigint
);
CREATE TABLE mrf.npi_result_generation (
    local_lineage_id uuid,
    local_generation bigint,
    origin_lineage_id uuid,
    origin_generation bigint,
    published_at timestamptz DEFAULT now()
);
INSERT INTO mrf.nucc_taxonomy VALUES ('207Q00000X', 1, 'Family Medicine', 'Family');
INSERT INTO mrf.npi VALUES (1001, 1, 'Alpha'), (1002, 1, 'Beta'), (1003, 1, 'Gamma');
INSERT INTO mrf.npi_taxonomy VALUES (1001, '207Q00000X', 'Y'), (1002, '207Q00000X', 'Y'), (1003, '207Q00000X', 'Y');
"""


class _SaAdapter:
    def __init__(self, conn):
        self._conn = conn

    async def all(self, stmt, **params):
        result = await self._conn.execute(stmt, params)
        return result.fetchall()


async def _seed_pgs_office_fixture(conn) -> dict[str, str]:
    """Create a PGS test fixture covering mixed-score duplicates, ambiguity, and distance ties."""
    lineage = str(uuid4())
    await conn.execute(_PG_SCHEMA_SQL)
    await conn.execute("INSERT INTO mrf.entity_address_result_generation VALUES ($1::uuid, 1, $1::uuid, 1)", lineage)
    await conn.execute("INSERT INTO mrf.npi_result_generation VALUES ($1::uuid, 1, $1::uuid, 1, now())", lineage)
    pk1, pk2, pk3, pk4 = _uuid(101), _uuid(102), _uuid(103), _uuid(104)
    keys_by_name = {
        "ak1_bare": pk1,
        "ak1_ste": _uuid(202),
        "ak2_bare": pk2,
        "ak2_ste1": _uuid(204),
        "ak2_ste2": _uuid(205),
        "ak3_dup": _uuid(206),
        "ak4_bare": pk4,
        "ak4_ste": _uuid(208),
    }
    seed_rows = [
        ("lk-1-bare-92", 1001, keys_by_name["ak1_bare"], pk1, 41.8781, -87.6298, "100 Main St", "", 92, 5),
        ("lk-1-bare-34", 1001, keys_by_name["ak1_bare"], pk1, 41.8781, -87.6298, "100 Main St", "", 34, 1),
        ("lk-1-ste-92", 1001, keys_by_name["ak1_ste"], pk1, 41.8781, -87.6298, "100 Main St", "Suite 100", 92, 6),
        ("lk-2-bare-92", 1001, keys_by_name["ak2_bare"], pk2, 41.8790, -87.6298, "200 Oak Ave", "", 92, 5),
        ("lk-2-ste1-92", 1001, keys_by_name["ak2_ste1"], pk2, 41.8790, -87.6298, "200 Oak Ave", "Ste 100", 92, 5),
        ("lk-2-ste2-34", 1001, keys_by_name["ak2_ste2"], pk2, 41.8790, -87.6298, "200 Oak Ave", "Ste 200", 34, 2),
        ("lk-3-dup-a", 1002, keys_by_name["ak3_dup"], pk3, 41.8800, -87.6298, "300 Pine St", "Ste 1", 80, 3),
        ("lk-3-dup-b", 1002, keys_by_name["ak3_dup"], pk3, 41.8800, -87.6298, "300 Pine St", "Ste 1", 80, 7),
        ("lk-4-bare-90", 1003, keys_by_name["ak4_bare"], pk4, 41.8810, -87.6298, "400 Lake St", "", 90, 9),
        ("lk-4-ste-90", 1003, keys_by_name["ak4_ste"], pk4, 41.8830, -87.6298, "400 Lake St", "Suite 400", 90, 4),
    ]
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi',$5,$6,'IL','practice',$7,$8,$9,$10,ARRAY[1],'60601','street')""",
        seed_rows,
    )
    await pgs_builder.rebuild_provider_geo_search(conn, schema="mrf", uses_service_locations=True)
    return keys_by_name


async def _paginate_all_single_steps(
    adapter: _SaAdapter,
    nearby: NearbySqlQuery,
    *,
    max_steps: int,
) -> list[tuple[int, str, str]]:
    seen_items: list[tuple[int, str, str]] = []
    cursor = None
    key_col = geo_office.nearby_cursor_key_column(nearby.use_office_identity)
    for _step in range(max_steps):
        c_clause, c_params = npi_endpoint._nearby_cursor_filter(cursor, key_column=key_col)
        sql = build_native_nearby_sql(nearby, cursor_clause=c_clause, use_search_page=True)
        page = await adapter.all(text(sql), **_CHICAGO, radius=10.0, limit=1, **c_params)
        if not page:
            break
        row_map = page[0]._mapping
        ids, last_cur = nearby_batch_identities(page, use_office_identity=nearby.use_office_identity)
        assert len(ids) == 1 and last_cur is not None
        seen_items.append((int(row_map["npi_code"]), str(row_map["address_key"]), str(last_cur[2])))
        cursor = last_cur
    return seen_items


async def _assert_pgs_projection_rows(conn, keys_by_name: dict[str, str]) -> None:
    proj_rows = await conn.fetch(
        "SELECT location_key, npi, address_key::text, office_key::text, shares_office, office_location_keys "
        "FROM mrf.provider_geo_search_g1 ORDER BY location_key"
    )
    row_by_lk = {entry["location_key"]: entry for entry in proj_rows}
    assert len(row_by_lk) == 10
    assert row_by_lk["lk-1-bare-92"]["office_key"] == keys_by_name["ak1_ste"]
    assert row_by_lk["lk-1-bare-34"]["office_key"] == keys_by_name["ak1_ste"]
    assert row_by_lk["lk-1-bare-92"]["office_location_keys"] == ["lk-1-bare-34", "lk-1-bare-92", "lk-1-ste-92"]
    assert row_by_lk["lk-2-bare-92"]["office_key"] == keys_by_name["ak2_bare"]
    assert row_by_lk["lk-2-bare-92"]["shares_office"] is False
    assert row_by_lk["lk-3-dup-a"]["shares_office"] is True
    assert row_by_lk["lk-3-dup-a"]["office_location_keys"] is None
    assert row_by_lk["lk-4-bare-90"]["office_key"] == keys_by_name["ak4_ste"]


async def _assert_pgs_floors_and_filters(
    adapter: _SaAdapter, fields_by_name: dict[str, object], keys_by_name: dict[str, str]
) -> None:
    for floor, expected_total in {0: 8, 20: 8, 45: 5, 85: 4}.items():
        use_off = geo_office.should_use_geo_office_identity(
            min_score=floor, has_office_key=True, has_search_projection=True, is_combined_po=False
        )
        extra = f"\n          AND a.confidence_score >= {floor}" if floor > 0 else ""
        nearby = NearbySqlQuery(
            taxonomy_conditions="1=1",
            extra_clause=extra,
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql="mrf.entity_address_unified",
            geo_precision_clause=_PRECISION_CLAUSE,
            geo_type_clause=_TYPE_CLAUSE,
            use_office_identity=use_off,
            **fields_by_name,
        )
        count_rows = await adapter.all(text(build_native_nearby_count_sql(nearby)), **_CHICAGO, radius=10.0)
        assert int(count_rows[0][0]) == expected_total
        seen_items = await _paginate_all_single_steps(adapter, nearby, max_steps=expected_total + 2)
        assert len(seen_items) == expected_total
        assert len({(npi_id, cur_key) for npi_id, _ak, cur_key in seen_items}) == expected_total
        if floor == 45:
            assert seen_items[0][1] == keys_by_name["ak1_ste"]
            site4_items = [entry for entry in seen_items if entry[0] == 1003]
            assert site4_items == [(1003, keys_by_name["ak4_ste"], keys_by_name["ak4_ste"])]

    nearby_src = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.confidence_score >= 45\n          AND a.source_count >= 8",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=_PRECISION_CLAUSE,
        geo_type_clause=_TYPE_CLAUSE,
        use_office_identity=True,
        **fields_by_name,
    )
    src_count = await adapter.all(text(build_native_nearby_count_sql(nearby_src)), **_CHICAGO, radius=10.0)
    assert int(src_count[0][0]) == 1
    src_page = await adapter.all(
        text(build_native_nearby_sql(nearby_src, use_search_page=True)), **_CHICAGO, radius=10.0, limit=5
    )
    assert str(src_page[0]._mapping["address_key"]) == keys_by_name["ak4_bare"]
    assert str(src_page[0]._mapping["_geo_office_key"]) == keys_by_name["ak4_ste"]


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_pgs_office_collapse_builds_and_paginates(monkeypatch):
    """End-to-end PostgreSQL proof for PGS build, office.v1 counting, tied distance, page boundary, and floors."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            keys_by_name = await _seed_pgs_office_fixture(conn)
            await _assert_pgs_projection_rows(conn, keys_by_name)
        finally:
            await conn.close()
        monkeypatch.setenv(geo_office.GEO_OFFICE_COLLAPSE_ENV, "true")
        async with engine.connect() as sa_conn:
            adapter = _SaAdapter(sa_conn)
            projection = await current_provider_geo_search(adapter, schema="mrf", include_service_locations=True)
            assert projection is not None and projection.has_office_key is True
            await _assert_pgs_floors_and_filters(adapter, nearby_search_fields(None, projection), keys_by_name)
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)


_NGS_EXTENSION_SQL = """
ALTER TABLE mrf.entity_address_unified
    ADD COLUMN city_name text,
    ADD COLUMN inferred_npi bigint,
    ADD COLUMN county_fips text,
    ADD COLUMN procedures_array integer[] DEFAULT ARRAY[0],
    ADD COLUMN medications_array integer[] DEFAULT ARRAY[0],
    ADD COLUMN plans_network_array integer[] DEFAULT ARRAY[0],
    ADD COLUMN aca_plan_array integer[] DEFAULT ARRAY[]::integer[],
    ADD COLUMN aca_network_array integer[] DEFAULT ARRAY[]::integer[],
    ADD COLUMN ptg_plan_array integer[] DEFAULT ARRAY[]::integer[],
    ADD COLUMN ptg_source_array integer[] DEFAULT ARRAY[]::integer[],
    ADD COLUMN group_plan_array integer[] DEFAULT ARRAY[]::integer[];
"""


async def _seed_ngs_office_fixture(conn) -> tuple[str, str, str]:
    """Build a compact network_geo_search candidate containing a collapsed two-network office."""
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
        CREATE TABLE "{cand_schema}".network_office_edge (
            slice_id uuid NOT NULL,
            location_key text NOT NULL
        );
        """
    )
    pk_shared = _uuid(301)
    ak_bare, ak_ste = pk_shared, _uuid(402)
    await conn.executemany(
        """INSERT INTO mrf.entity_address_unified (
            location_key, npi, address_key, premise_key, entity_type, row_origin, lat, long, state_name,
            type, first_line, second_line, confidence_score, source_count, taxonomy_array, zip5, address_precision
        ) VALUES ($1,$2,$3::uuid,$4::uuid,'npi','base',$5,$6,'IL','practice',$7,$8,$9,5,ARRAY[1],'60601','street')""",
        [
            ("ngs-bare", 1001, ak_bare, pk_shared, 41.8781, -87.6298, "500 State St", "", 92),
            ("ngs-ste", 1001, ak_ste, pk_shared, 41.8781, -87.6298, "500 State St", "Suite 100", 92),
        ],
    )
    slice_7, slice_42 = uuid4(), uuid4()
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_slice_ref VALUES ($1,$2,$3,$4)',
        [(cand_id, 7, 0, slice_7), (cand_id, 42, 0, slice_42)],
    )
    await conn.executemany(
        f'INSERT INTO "{cand_schema}".network_office_edge VALUES ($1,$2)',
        [(slice_7, "ngs-bare"), (slice_7, "ngs-ste"), (slice_42, "ngs-ste")],
    )
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact(str(cand_id), cand_schema),),
    )
    copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), cand_schema)
    async with conn.transaction():
        descriptor = await ngs.prepare_network_geo_search(conn, copy_target, layout)
    assert descriptor is not None and descriptor["row_count"] == 2
    return cand_schema, ak_bare, ak_ste


async def _assert_ngs_network_isolation(adapter: _SaAdapter, cand_schema: str, ak_bare: str, ak_ste: str) -> None:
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
    params_net7_by_name = {**_CHICAGO, "radius": 10.0, "_canonical_network_ids": [7]}
    assert int((await adapter.all(text(build_native_nearby_count_sql(nearby)), **params_net7_by_name))[0][0]) == 1
    page7 = await adapter.all(
        text(build_native_nearby_sql(nearby, use_search_page=True)), **params_net7_by_name, limit=5
    )
    assert str(page7[0]._mapping["address_key"]) == ak_ste
    merged7 = await geo_office.resolve_eligible_merged_office_keys(
        adapter,
        [dict(page7[0]._mapping, npi=1001)],
        nearby=nearby,
        query_parameters_by_name=params_net7_by_name,
    )
    assert merged7 == {(1001, ak_ste): (ak_ste, ak_bare)}

    params_net42_by_name = {**_CHICAGO, "radius": 10.0, "_canonical_network_ids": [42]}
    assert int((await adapter.all(text(build_native_nearby_count_sql(nearby)), **params_net42_by_name))[0][0]) == 1
    page42 = await adapter.all(
        text(build_native_nearby_sql(nearby, use_search_page=True)), **params_net42_by_name, limit=5
    )
    assert len(page42) == 1 and str(page42[0]._mapping["address_key"]) == ak_ste
    merged42 = await geo_office.resolve_eligible_merged_office_keys(
        adapter,
        [dict(page42[0]._mapping, npi=1001)],
        nearby=nearby,
        query_parameters_by_name=params_net42_by_name,
    )
    assert merged42 == {}


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_ngs_office_collapse_isolates_networks():
    """End-to-end PostgreSQL proof for NGS office_key build, lossless rows, and single-network sibling filtering."""
    admin_conn, db_name, test_dsn, sa_url = await _connect_test_db()
    engine = create_async_engine(sa_url)
    try:
        conn = await asyncpg.connect(test_dsn)
        try:
            cand_schema, ak_bare, ak_ste = await _seed_ngs_office_fixture(conn)
            ngs_rows = await conn.fetch(
                "SELECT location_key, address_key::text, office_key::text, shares_office, "
                f'office_location_keys, canonical_network_ids FROM "{cand_schema}".network_geo_search '
                "ORDER BY location_key"
            )
            row_by_lk = {entry["location_key"]: entry for entry in ngs_rows}
            assert len(row_by_lk) == 2
            assert row_by_lk["ngs-bare"]["office_key"] == ak_ste
            assert row_by_lk["ngs-ste"]["office_key"] == ak_ste
            assert row_by_lk["ngs-bare"]["shares_office"] is True
            assert row_by_lk["ngs-bare"]["office_location_keys"] == ["ngs-bare", "ngs-ste"]
            assert row_by_lk["ngs-bare"]["canonical_network_ids"] == [7]
            assert row_by_lk["ngs-ste"]["canonical_network_ids"] == [7, 42]
        finally:
            await conn.close()
        async with engine.connect() as sa_conn:
            await _assert_ngs_network_isolation(_SaAdapter(sa_conn), cand_schema, ak_bare, ak_ste)
    finally:
        await engine.dispose()
        await _drop_test_db(admin_conn, db_name)


def _geo_office_hydration_fixture() -> tuple[
    str,
    str,
    str,
    geo_office.EligibleOfficeSibling,
    geo_office.EligibleOfficeSibling,
    geo_office.OfficeSiblingResolution,
]:
    ak_winner = _uuid(101)
    ak_bare = _uuid(102)
    ak_single = _uuid(103)
    best_collapsed = geo_office.EligibleOfficeSibling(
        npi=1001,
        office_key=ak_winner,
        address_key=ak_winner,
        location_key="loc-suite",
        row_type="practice",
        distance_meters=12.0,
        effective_score=100,
        calibrated_score=100,
    )
    best_single = geo_office.EligibleOfficeSibling(
        npi=1002,
        office_key=ak_single,
        address_key=ak_single,
        location_key="loc-single",
        row_type="practice",
        distance_meters=20.0,
        effective_score=95,
        calibrated_score=95,
    )
    resolution = geo_office.OfficeSiblingResolution(
        best_by_office={(1001, ak_winner): best_collapsed, (1002, ak_single): best_single},
        eligible_aks_by_office={(1001, ak_winner): (ak_winner, ak_bare), (1002, ak_single): (ak_single,)},
        eligible_lks_by_office={(1001, ak_winner): ("loc-suite", "loc-bare"), (1002, ak_single): ("loc-single",)},
        eligible_lks_by_office_ak={
            (1001, ak_winner): ("loc-suite",),
            (1001, ak_bare): ("loc-bare",),
            (1002, ak_single): ("loc-single",),
        },
    )
    return ak_winner, ak_bare, ak_single, best_collapsed, best_single, resolution


def test_office_hydration_exposes_merged_keys_and_max_counts():
    """Expose merged_address_keys on collapsed office.v1 geo rows and retain highest sibling counts."""
    ak_winner, ak_bare, ak_single, best_collapsed, best_single, resolution = _geo_office_hydration_fixture()
    collapsed_by_field = {
        "npi": 1001,
        "address_key": ak_winner,
        "source_count": 1,
        "independent_source_count": 1,
        "multi_source_confirmed": False,
        "address_sources": ["payer_fhir"],
    }
    singleton_by_field = {
        "npi": 1002,
        "address_key": ak_single,
        "source_count": 2,
        "independent_source_count": 2,
        "multi_source_confirmed": True,
    }
    bare_sibling_by_field = {
        "npi": 1001,
        "address_key": ak_bare,
        "source_count": 5,
        "independent_source_count": 5,
        "multi_source_confirmed": True,
        "address_sources": ["nppes", "pecos", "payer_fhir"],
    }
    plan = geo_office._apply_page_office_hydration(
        [
            (collapsed_by_field, (1001, ak_winner), best_collapsed, "loc-suite"),
            (singleton_by_field, (1002, ak_single), best_single, "loc-single"),
        ],
        resolution,
        {(1001, "loc-bare"): bare_sibling_by_field},
        address_table_sql="mrf.entity_address_unified",
        populate_row=lambda *args: None,
        is_managed_scope=False,
        is_unmanaged_full=True,
    )
    assert plan.merged_keys_by_office == {}
    assert collapsed_by_field["merged_address_keys"] == [ak_winner, ak_bare]
    assert (
        collapsed_by_field["source_count"],
        collapsed_by_field["independent_source_count"],
        collapsed_by_field["multi_source_confirmed"],
    ) == (5, 5, True)
    assert "merged_address_keys" not in singleton_by_field


def test_managed_office_hydration_exposes_merged_keys():
    """Attach merged_address_keys alongside managed office rollup bounds."""
    ak_winner, ak_bare, _ak_single, best_collapsed, _best_single, resolution = _geo_office_hydration_fixture()
    managed_by_field = {"npi": 1001, "address_key": ak_winner}
    managed_plan = geo_office._apply_page_office_hydration(
        [(managed_by_field, (1001, ak_winner), best_collapsed, "loc-suite")],
        resolution,
        {},
        address_table_sql="mrf.entity_address_unified",
        populate_row=lambda *args: None,
        is_managed_scope=True,
        is_unmanaged_full=False,
    )
    assert managed_by_field["merged_address_keys"] == [ak_winner, ak_bare]
    assert managed_plan.merged_keys_by_office == {(1001, ak_winner): (ak_winner, ak_bare)}
