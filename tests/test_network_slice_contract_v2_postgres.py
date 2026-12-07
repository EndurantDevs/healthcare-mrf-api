# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL verification for compact slice contract v2, parallel geo index builds, and lock-free stats."""

from __future__ import annotations

import os
from uuid import UUID

import asyncpg
import pytest

from api.network_compact_address import (
    compact_address_native_sql,
    compact_address_parameters,
    compact_address_read_relations,
    compact_address_relation_sql,
    compact_address_selectable,
)
from process import network_compact_validation as compact_validation
from process import network_geo_search as geo_search
from process import network_stats as stats_builder
from process.network_compact_layout import (
    INDEPENDENT_STORAGE,
    INDEPENDENT_STORAGE_KEY,
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_compact_readiness import NetworkCompactReadinessError, compact_index_digest, compact_serving_heaps
from process.network_compact_slice_validation import verify_compact_slice_contents
from process.network_phase_transactions import phased_transaction
from process.network_stats_contract import STATE_TABLE, STATS_TABLES, SUMMARY_TABLE
from process.registry_compact_target_addresses import required_target_addresses
from tests.network_compact_address_postgres_support import _manifest
from tests.test_network_compact_address_postgres import compact_db as compact_db
from tests.test_network_geo_search_postgres import search_db as search_db
from tests.test_network_membership_slices_postgres import _candidate, _prepare, _refs
from tests.test_network_membership_slices_postgres import slice_db as slice_db


def _test_dsn():
    return os.environ["NETWORK_REGISTRY_TEST_DSN"].replace("postgresql+asyncpg://", "postgresql://")


async def _mark_independent(connection, source_schema, copy_target, unified_generation):
    await connection.execute(
        f'UPDATE "{source_schema}".network_membership_candidate '
        "SET source_generations = jsonb_build_object('unified_address',$2::text,$3::text,$4::text) "
        "WHERE candidate_id=$1",
        UUID(copy_target.candidate_id),
        unified_generation,
        INDEPENDENT_STORAGE_KEY,
        INDEPENDENT_STORAGE,
    )


def _v2_layout(copy_target, base_relation, custom_relation=None):
    return bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(copy_target.schema_name, "network_slice_ref"),
            base_relation,
            (CompactEdgeArtifact(copy_target.candidate_id, copy_target.schema_name),),
            custom_relation,
        ),
        2,
    )


async def _assert_autovacuum_disabled(connection, schema_name, table_names):
    reloption_rows = await connection.fetch(
        """SELECT c.relname,c.reloptions FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=$1 AND c.relname=ANY($2::text[])
        ORDER BY c.relname""",
        schema_name,
        list(table_names),
    )
    assert [entry["relname"] for entry in reloption_rows] == sorted(table_names)
    for entry in reloption_rows:
        assert entry["reloptions"] is not None and "autovacuum_enabled=false" in entry["reloptions"]


async def _create_v2_dict_table(connection, namespace, edge_union):
    await connection.execute(
        f"""CREATE TABLE {namespace}.network_office_dict(
            office_id integer PRIMARY KEY,
            location_key varchar(64) NOT NULL,
            network_ids integer[] NOT NULL CHECK (cardinality(network_ids) > 0 AND array_position(network_ids, NULL) IS NULL)
        ) WITH (autovacuum_enabled = false)"""
    )
    await connection.execute(
        f"""INSERT INTO {namespace}.network_office_dict(office_id,location_key,network_ids)
        SELECT row_number() OVER (ORDER BY location_key COLLATE "C")::integer, location_key, network_ids
        FROM (
          SELECT location_key, array_agg(DISTINCT network_id ORDER BY network_id) AS network_ids
          FROM ({edge_union}) all_edges GROUP BY location_key
        ) keys"""
    )
    await connection.execute(
        f"CREATE UNIQUE INDEX network_office_dict_location_idx ON {namespace}.network_office_dict(location_key)"
    )


async def _convert_layout_to_v2(connection, source_layout, target_schema, target_candidate_id):
    """Build an equivalent self-contained slice contract v2 schema alongside an existing v1 layout."""
    namespace = '"' + target_schema + '"'
    await connection.execute(f"DROP SCHEMA IF EXISTS {namespace} CASCADE")
    await connection.execute(f"CREATE SCHEMA {namespace}")
    edge_union = " UNION ALL ".join(
        f"SELECT r.network_id,r.office_bucket,r.slice_id,r.row_count,r.content_sha256,e.location_key "
        f'FROM "{source_layout.ref_map.schema_name}".network_slice_ref r '
        f'JOIN "{artifact.schema_name}".network_office_edge e ON e.slice_id=r.slice_id '
        f"WHERE r.artifact_candidate_id='{artifact.candidate_id}'::uuid"
        for artifact in source_layout.artifacts
    )
    await _create_v2_dict_table(connection, namespace, edge_union)
    await connection.execute(
        f"""CREATE TABLE {namespace}.network_slice_ref(
            network_id integer NOT NULL,
            office_bucket integer NOT NULL,
            artifact_candidate_id uuid NOT NULL,
            slice_id uuid NOT NULL,
            row_count integer NOT NULL,
            content_sha256 text NOT NULL,
            office_ids integer[] NOT NULL,
            PRIMARY KEY(network_id,office_bucket)
        ) WITH (autovacuum_enabled = false)"""
    )
    await connection.execute(
        f"""INSERT INTO {namespace}.network_slice_ref(
            network_id,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256,office_ids
        )
        SELECT e.network_id,e.office_bucket,$1::uuid,e.slice_id,e.row_count,e.content_sha256,
          array_agg(d.office_id ORDER BY d.office_id)
        FROM ({edge_union}) e
        JOIN {namespace}.network_office_dict d ON d.location_key=e.location_key
        GROUP BY e.network_id,e.office_bucket,e.slice_id,e.row_count,e.content_sha256""",
        UUID(target_candidate_id),
    )
    return bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(target_schema, "network_slice_ref"),
            source_layout.base,
            (CompactEdgeArtifact(target_candidate_id, target_schema),),
            source_layout.custom,
        ),
        2,
        has_dict_network_ids=True,
    )


def _same_bucket_keys(prefix_count=2):
    import hashlib

    by_bucket = {}
    ordinal = 0
    while True:
        key = f"bucket-office-{ordinal:04d}"
        bucket = hashlib.sha256(key.encode()).digest()[0] & 63
        bucket_keys = by_bucket.setdefault(bucket, [])
        bucket_keys.append(key)
        if len(bucket_keys) == prefix_count:
            return bucket_keys
        ordinal += 1


async def _seed_extra_same_bucket_memberships(db, copy_targets, same_bucket):
    extra_ids = [UUID(int=1001), UUID(int=1002)]
    for key in same_bucket:
        await db.connection.execute(
            f'INSERT INTO "{db.source_schema}".retained_addresses VALUES($1,$2,$3,$4)',
            key,
            "npi",
            "provider-same",
            "synthetic address",
        )
    for copy_target in copy_targets:
        ns = '"' + copy_target.schema_name + '"'
        for key, loc_id in zip(same_bucket, extra_ids, strict=True):
            await db.connection.execute(
                f"INSERT INTO {ns}.provider_location_binding VALUES($1,$2,$3,$4,$5,$6)",
                "npi",
                "provider-same",
                loc_id,
                key,
                "npi",
                "provider-same",
            )
            await db.connection.execute(
                f"INSERT INTO {ns}.network_membership VALUES($1,$2,$3,$4,$5)",
                42,
                "npi",
                "provider-same",
                loc_id,
                "evidence-" + key,
            )
        await db.connection.execute(
            f'UPDATE "{db.source_schema}".network_membership_candidate '
            "SET expected_rows=expected_rows+2, accepted_rows=accepted_rows+2 WHERE candidate_id=$1",
            UUID(copy_target.candidate_id),
        )


async def _assert_v2_slice_corruption_rejected(connection, v2_target, v2_layout):
    v2_ns = '"' + v2_target.schema_name + '"'
    async with connection.transaction():
        await verify_compact_slice_contents(connection, v2_target, v2_layout)
        assert await compact_validation._membership_sets_differ(connection, v2_ns, v2_layout) is False
    async with connection.transaction():
        updated = await connection.execute(
            f"""UPDATE {v2_ns}.network_slice_ref
            SET office_ids=ARRAY[office_ids[2], office_ids[1]]
            WHERE network_id=42 AND cardinality(office_ids)>=2"""
        )
        assert updated == "UPDATE 1"
        with pytest.raises(NetworkCompactReadinessError):
            await verify_compact_slice_contents(connection, v2_target, v2_layout)
        await connection.execute("ROLLBACK")
    async with connection.transaction():
        updated_dict = await connection.execute(
            f"UPDATE {v2_ns}.network_office_dict SET location_key='zzz-'||location_key WHERE office_id=1"
        )
        assert updated_dict == "UPDATE 1"
        with pytest.raises(NetworkCompactReadinessError):
            await verify_compact_slice_contents(connection, v2_target, v2_layout)
        await connection.execute("ROLLBACK")


@pytest.mark.asyncio
async def test_independent_v2_slices_match_v1_digests_and_reject_corruption(slice_db):
    """Independent candidates materialize slice contract v2 with exact v1 digest parity and corruption guards."""
    db = slice_db
    same_bucket = _same_bucket_keys(2)
    pairs = [(42, 0), (42, 1), (88, 1), (88, 3)]
    v1_target = await _candidate(db, pairs)
    v2_target = await _candidate(db, pairs)
    await _seed_extra_same_bucket_memberships(db, (v1_target, v2_target), same_bucket)
    await _mark_independent(db.connection, db.source_schema, v2_target, db.source.generation_id)

    async with db.connection.transaction():
        v1_receipt = await _prepare(db, v1_target)
        v2_receipt = await _prepare(db, v2_target)

    assert v1_receipt.slice_contract_version == 1 and v2_receipt.slice_contract_version == 2
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", v2_target.schema_name + ".network_office_edge") is None
    )
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", v2_target.schema_name + ".network_office_dict")
        is not None
    )
    await _assert_autovacuum_disabled(
        db.connection, v2_target.schema_name, ("network_slice_ref", "network_office_dict")
    )

    v1_refs, v2_refs = await _refs(db, v1_target), await _refs(db, v2_target)
    assert set(v1_refs) == set(v2_refs)
    for key in v1_refs:
        assert v2_refs[key]["row_count"] == v1_refs[key]["row_count"]
        assert v2_refs[key]["content_sha256"] == v1_refs[key]["content_sha256"]

    v2_layout = _v2_layout(v2_target, CompactAddressRelation(db.source_schema, "retained_addresses"))
    await _assert_v2_slice_corruption_rejected(db.connection, v2_target, v2_layout)


@pytest.mark.asyncio
async def test_v2_serving_reads_match_v1_and_coexist_across_versions(search_db):
    """Slice v2 SQL reads return identical rows to v1 across selected, lookup, unselected, and target-address paths."""
    db = search_db
    v1_layout = db.second_layout
    v2_cid = str(UUID(int=901))
    v2_schema = "network_candidate_" + UUID(v2_cid).hex
    db.schemas.append(v2_schema)
    v2_layout = await _convert_layout_to_v2(db.connection, v1_layout, v2_schema, v2_cid)

    assert compact_address_read_relations(v2_layout)[-1].table_name == "network_office_dict"
    assert compact_address_read_relations(v1_layout)[-1].table_name == "network_office_edge"

    for selected_networks, lookup in (((42,), False), ((42,), True), ((7, 42), False), (None, False)):
        v1_rel, v1_args = compact_address_native_sql(
            v1_layout,
            network_ids=selected_networks,
            location_lookup=lookup,
            first_parameter=1,
            visible_membership_sql="TRUE",
        )
        v2_rel, v2_args = compact_address_native_sql(
            v2_layout,
            network_ids=selected_networks,
            location_lookup=lookup,
            first_parameter=1,
            visible_membership_sql="TRUE",
        )
        v1_rows = await db.connection.fetch(
            f"SELECT location_key,canonical_network_ids FROM {v1_rel} a ORDER BY location_key", *v1_args
        )
        v2_rows = await db.connection.fetch(
            f"SELECT location_key,canonical_network_ids FROM {v2_rel} a ORDER BY location_key", *v2_args
        )
        assert v2_rows == v1_rows and len(v2_rows) > 0

    v1_target_rel, v1_target_args = required_target_addresses(_manifest(v1_layout), first_parameter=2)
    v2_target_rel, v2_target_args = required_target_addresses(_manifest(v2_layout), first_parameter=2)
    v1_targets = await db.connection.fetch(
        f"WITH networks AS (SELECT unnest($1::integer[]) AS network_id) "
        f"SELECT location_key,canonical_network_ids FROM {v1_target_rel} t ORDER BY location_key",
        [42],
        *v1_target_args,
    )
    v2_targets = await db.connection.fetch(
        f"WITH networks AS (SELECT unnest($1::integer[]) AS network_id) "
        f"SELECT location_key,canonical_network_ids FROM {v2_target_rel} t ORDER BY location_key",
        [42],
        *v2_target_args,
    )
    assert v2_targets == v1_targets and len(v2_targets) > 0

    candidate_by_field = {
        "schema_name": v2_layout.artifacts[0].schema_name,
        "validation_json": {"serving_readiness": {"slice_contract_version": 2}},
    }
    assert "network_office_dict" in compact_serving_heaps(candidate_by_field)
    assert "network_office_edge" not in compact_serving_heaps(candidate_by_field)
    assert await compact_index_digest(
        db.connection, candidate_by_field["schema_name"], slice_version=2
    ) != await compact_index_digest(db.connection, v1_layout.artifacts[0].schema_name, slice_version=1)


async def _prepare_v2_stats_fixture(db):
    from process.network_membership_copy import MembershipCopyTarget

    v2_cid = str(UUID(int=902))
    v2_schema = "network_candidate_" + UUID(v2_cid).hex
    db.schemas.append(v2_schema)
    v2_layout = await _convert_layout_to_v2(db.connection, db.second_layout, v2_schema, v2_cid)
    entry = await db.connection.fetchrow(
        f'SELECT * FROM "{db.source_schema}".network_membership_candidate WHERE schema_name=$1',
        db.second_layout.ref_map.schema_name,
    )
    v2_target = MembershipCopyTarget(
        dataset_id=str(entry["dataset_id"]),
        schema_id=str(entry["schema_id"]),
        producer_id=str(entry["producer_id"]),
        candidate_id=v2_cid,
        schema_name=v2_schema,
    )
    for relation in (v2_layout.base, v2_layout.custom):
        await db.connection.execute(
            f"UPDATE {geo_search._qualified(relation)} "
            "SET lat=0,long=0,address_key='00000000-0000-0000-0000-000000000001',"
            "taxonomy_array=ARRAY[1],state_name='AA',county_fips='06037'"
        )
    await db.connection.execute(
        f"UPDATE {geo_search._qualified(v2_layout.custom)} "
        "SET lat=70,address_precision='city_zip',state_name='BB',county_fips='36061' WHERE location_key=$1",
        db.keys[0],
    )
    return v2_target, v2_layout


async def _run_stats_under_base_lock(connection, blocker, base_qualified, v2_target, v2_layout):
    async with blocker.transaction():
        await blocker.execute(f"LOCK TABLE ONLY {base_qualified} IN ACCESS EXCLUSIVE MODE")
        async with connection.transaction():
            receipt = await stats_builder.prepare_network_stats(connection, v2_target, v2_layout)
    summary_rows = await connection.fetch(
        f'SELECT * FROM "{v2_target.schema_name}".{SUMMARY_TABLE} ORDER BY network_id'
    )
    state_rows = await connection.fetch(
        f'SELECT * FROM "{v2_target.schema_name}".{STATE_TABLE} ORDER BY network_id,state_code'
    )
    return receipt, summary_rows, state_rows


@pytest.mark.asyncio
async def test_geo_search_and_lock_free_v2_stats(compact_db, monkeypatch):
    """Geo search materializes county_fips with 4-way parallel indexes, and v2 stats never lock base addresses."""
    from process import network_phase_transactions as phases

    db = compact_db
    v2_target, v2_layout = await _prepare_v2_stats_fixture(db)
    base_qualified = geo_search._qualified(v2_layout.base)

    monkeypatch.setattr(phases, "is_phase_pinned", lambda _connection: True)
    index_pool = await asyncpg.create_pool(_test_dsn(), min_size=4, max_size=4)
    try:
        async with phased_transaction(db.connection, isolation="read_committed"):
            geo_receipt = await geo_search.prepare_network_geo_search(
                db.connection, v2_target, v2_layout, index_pool=index_pool
            )
            assert geo_receipt is not None and geo_receipt["row_count"] == 2
    finally:
        await index_pool.close()

    await geo_search.verify_geo_search_indexes(db.connection, geo_receipt)
    await _assert_autovacuum_disabled(db.connection, v2_target.schema_name, (geo_search.TABLE,))
    fips_by_key = {
        entry["location_key"]: entry["county_fips"]
        for entry in await db.connection.fetch(
            f'SELECT location_key,county_fips FROM "{v2_target.schema_name}".{geo_search.TABLE}'
        )
    }
    assert fips_by_key[db.keys[0]] == "36061"

    blocker = await asyncpg.connect(_test_dsn())
    try:
        native_receipt, native_rows, native_states = await _run_stats_under_base_lock(
            db.connection, blocker, base_qualified, v2_target, v2_layout
        )
        await _assert_autovacuum_disabled(db.connection, v2_target.schema_name, STATS_TABLES)
        monkeypatch.setattr(stats_builder, "_native_stats_aggregator_cls", lambda: None)
        sql_receipt, sql_rows, sql_states = await _run_stats_under_base_lock(
            db.connection, blocker, base_qualified, v2_target, v2_layout
        )
    finally:
        await blocker.close()

    assert native_receipt["counts"] == sql_receipt["counts"]
    assert len(native_rows) > 0 and native_rows == sql_rows and native_states == sql_states
    assert any(entry["county_count"] > 0 for entry in native_states)


def _plan_nodes(plan_root):
    nodes, pending = [], [plan_root]
    while pending:
        node = pending.pop()
        nodes.append(node)
        pending.extend(node.get("Plans", ()))
    return nodes


async def _prepare_v2_network_search_layout(db):
    from process.network_compact_layout import bind_compact_geo_search
    from process.network_membership_copy import MembershipCopyTarget

    v2_cid = str(UUID(int=903))
    v2_schema = "network_candidate_" + UUID(v2_cid).hex
    db.schemas.append(v2_schema)
    v2_layout = await _convert_layout_to_v2(db.connection, db.second_layout, v2_schema, v2_cid)
    entry = await db.connection.fetchrow(
        f'SELECT * FROM "{db.source_schema}".network_membership_candidate WHERE schema_name=$1',
        db.second_layout.ref_map.schema_name,
    )
    v2_target = MembershipCopyTarget(
        dataset_id=str(entry["dataset_id"]),
        schema_id=str(entry["schema_id"]),
        producer_id=str(entry["producer_id"]),
        candidate_id=v2_cid,
        schema_name=v2_schema,
    )
    geo_receipt = await geo_search.prepare_network_geo_search(db.connection, v2_target, v2_layout)
    assert geo_receipt is not None
    projected = bind_compact_geo_search(v2_layout, CompactAddressRelation(v2_schema, geo_search.TABLE))
    object.__setattr__(projected, "_network_search", True)
    return v2_layout, projected


async def _assert_v2_network_search_plans(db, projected, dialect):
    import json

    from sqlalchemy import text

    bounded_sql, bounded_args = compact_address_native_sql(
        projected, first_parameter=2, network_ids=(42,), columns=("location_key",)
    )
    bounded_plan = await db.connection.fetchval(
        f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT location_key FROM {bounded_sql} a WHERE a.location_key=$1",
        db.keys[0],
        *bounded_args,
    )
    bounded_nodes = _plan_nodes(json.loads(bounded_plan)[0]["Plan"])
    assert not any(node.get("Node Type") == "Function Scan" for node in bounded_nodes)
    assert any(node.get("Relation Name") == geo_search.TABLE for node in bounded_nodes)

    empty_rel = compact_address_relation_sql(projected, network_ids=(88,))
    empty_compiled = text(
        f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT npi FROM {empty_rel} offices ORDER BY npi LIMIT 3"
    ).compile(dialect=dialect)
    empty_params = compact_address_parameters(projected) | {"_canonical_network_ids": [88]}
    empty_plan = await db.connection.fetchval(
        str(empty_compiled), *(empty_params[name] for name in empty_compiled.positiontup)
    )
    empty_nodes = _plan_nodes(json.loads(empty_plan)[0]["Plan"])
    assert any("One-Time Filter" in node for node in empty_nodes)
    assert any(node.get("Relation Name") == "network_slice_ref" and node["Actual Loops"] > 0 for node in empty_nodes)
    for rel_name in (projected.base.table_name, geo_search.TABLE):
        matched_nodes = [node for node in empty_nodes if node.get("Relation Name") == rel_name]
        assert matched_nodes and all(node["Actual Loops"] == 0 for node in matched_nodes)


@pytest.mark.asyncio
async def test_v2_network_search_predicate_avoids_slice_unnest_and_keeps_parity(search_db):
    """v2 selected reads with network_search probe geo_search directly and short-circuit empty networks via slice_ref."""
    from sqlalchemy import select
    from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

    db = search_db
    v2_layout, projected = await _prepare_v2_network_search_layout(db)
    dialect = PGDialect_asyncpg()

    for network_ids in ((42,), (7, 42), (99,), (88,)):
        raw_ref, ref_args = compact_address_native_sql(v2_layout, first_parameter=1, network_ids=network_ids)
        raw_opt, opt_args = compact_address_native_sql(projected, first_parameter=1, network_ids=network_ids)
        assert "unnest(ref.office_ids)" not in raw_opt and "network_geo_search" in raw_opt
        expected_rows = await db.connection.fetch(
            f"SELECT location_key,canonical_network_ids FROM {raw_ref} a ORDER BY location_key", *ref_args
        )
        actual_rows = await db.connection.fetch(
            f"SELECT location_key,canonical_network_ids FROM {raw_opt} a ORDER BY location_key", *opt_args
        )
        assert actual_rows == expected_rows
        typed = compact_address_selectable(projected, network_ids=network_ids)
        compiled = (
            select(typed.c.location_key, typed.c.canonical_network_ids)
            .order_by(typed.c.location_key)
            .compile(dialect=dialect)
        )
        sa_rows = await db.connection.fetch(str(compiled), *(compiled.params[name] for name in compiled.positiontup))
        assert sa_rows == expected_rows

    await _assert_v2_network_search_plans(db, projected, dialect)


def _assert_base_indexed_without_subquery(plan_root, base_relation):
    nodes = _plan_nodes(plan_root)
    assert not any(node.get("Node Type") == "Subquery Scan" for node in nodes), nodes
    base_nodes = [
        node
        for node in nodes
        if node.get("Schema") == base_relation.schema_name and node.get("Relation Name") == base_relation.table_name
    ]
    assert base_nodes, nodes
    assert all(node.get("Node Type") in {"Index Scan", "Index Only Scan"} for node in base_nodes), base_nodes


async def _seed_pushdown_base_rows(connection, base_rel, custom_rel):
    base_qualified = f'"{base_rel.schema_name}"."{base_rel.table_name}"'
    await connection.execute(
        f"INSERT INTO {base_qualified}(location_key,entity_type,entity_id,npi,entity_name,row_origin,checksum,type) "
        "SELECT 'pushdown-'||lpad(seq::text,5,'0'),'npi','synth-'||seq::text,2000000000+seq,'synth','base',"
        "seq,'practice' FROM generate_series(1,6000) seq"
    )
    await connection.execute(
        f"INSERT INTO {base_qualified}(location_key,entity_type,entity_id,npi,entity_name,row_origin,checksum,type) "
        "VALUES ('suppressed-base-custom','npi','synth-sup',2000099999,'hidden','network_custom',99999,'practice')"
    )
    await connection.execute(f"CREATE INDEX IF NOT EXISTS base_npi_idx ON {base_qualified}(npi)")
    await connection.execute(
        f"CREATE INDEX IF NOT EXISTS base_eff_npi_idx ON {base_qualified}(COALESCE(npi,inferred_npi))"
    )
    await connection.execute(f"ANALYZE {base_qualified}")
    await connection.execute(f'ANALYZE "{custom_rel.schema_name}"."{custom_rel.table_name}"')


def _pushdown_plan_cases(v2_layout, projected):
    join_lk = (
        "WITH page_geo AS MATERIALIZED (SELECT 1111111111::bigint AS npi_code, CAST(:lk AS varchar(64)) AS lk) "
        "SELECT page_geo.npi_code, a.location_key FROM page_geo "
        "JOIN {rel} a ON a.npi=page_geo.npi_code AND a.location_key=page_geo.lk"
    )
    return (
        (compact_address_relation_sql(projected, network_ids=(42,), location_lookup=True), join_lk, False),
        (compact_address_relation_sql(projected, network_ids=(42,), location_lookup=False), join_lk, False),
        (
            compact_address_relation_sql(v2_layout, network_ids=None),
            join_lk.replace("1111111111", "2000000042"),
            True,
        ),
        (
            compact_address_relation_sql(projected, network_ids=(42,), location_lookup=True),
            "WITH page_geo AS MATERIALIZED (SELECT CAST(:lk AS varchar(64)) AS lk) "
            "SELECT lk FROM page_geo WHERE EXISTS (SELECT 1 FROM {rel} a WHERE a.location_key=page_geo.lk)",
            False,
        ),
        (
            compact_address_relation_sql(projected, network_ids=(42,), location_lookup=True),
            "WITH fn AS MATERIALIZED (SELECT 1111111111::bigint AS npi) "
            "SELECT COUNT(DISTINCT COALESCE(a.npi,a.inferred_npi)) FROM fn "
            "JOIN {rel} a ON COALESCE(a.npi,a.inferred_npi)=fn.npi",
            False,
        ),
    )


@pytest.mark.asyncio
async def test_compact_office_union_pushes_join_and_exists_predicates_into_base_heap(search_db):
    """Filter-free UNION ALL arms let PostgreSQL push JOIN and EXISTS predicates into base indexes."""
    import json

    from sqlalchemy import text
    from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

    database = search_db
    v2_layout, projected = await _prepare_v2_network_search_layout(database)
    await _seed_pushdown_base_rows(database.connection, projected.base, projected.custom)
    dialect = PGDialect_asyncpg()
    parameters_by_name = compact_address_parameters(projected) | {"_canonical_network_ids": [42]}
    for rel_sql, template, use_base_key in _pushdown_plan_cases(v2_layout, projected):
        compiled = text("EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) " + template.format(rel=rel_sql)).compile(
            dialect=dialect
        )
        bound_by_name = {**parameters_by_name, "lk": "pushdown-00042" if use_base_key else database.keys[0]}
        explained = await database.connection.fetchval(
            str(compiled), *(bound_by_name[name] for name in compiled.positiontup)
        )
        _assert_base_indexed_without_subquery(json.loads(explained)[0]["Plan"], projected.base)

    visible_sql = compact_address_relation_sql(v2_layout, network_ids=None, visible_membership_sql="TRUE")
    compiled = text(
        f"SELECT * FROM {visible_sql} a WHERE a.location_key=ANY(CAST(:keys AS text[])) ORDER BY a.location_key"
    ).compile(dialect=dialect)
    parity_parameters_by_name = compact_address_parameters(v2_layout) | {
        "keys": [database.keys[0], database.keys[2], "pushdown-00042", "suppressed-base-custom"]
    }
    matched_rows = await database.connection.fetch(
        str(compiled), *(parity_parameters_by_name[name] for name in compiled.positiontup)
    )
    assert [(entry["location_key"], entry["entity_name"]) for entry in matched_rows] == sorted(
        [(database.keys[0], "manual override"), (database.keys[2], "manual custom"), ("pushdown-00042", "synth")]
    )
    assert all("_compact_is_base" not in dict(entry) for entry in matched_rows)
