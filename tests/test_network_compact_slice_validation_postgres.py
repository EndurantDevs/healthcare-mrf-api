# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Independent slice checks reject stale hashes, misbound reuse and missing indexes."""

import asyncio
import contextlib
import logging
import os
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects.postgresql import dialect
from sqlalchemy.schema import CreateTable

from db.models import EntityAddressUnified
from process import network_compact_offices as compact_offices
from process import network_compact_validation as compact_validation
from process import network_factored_accounting_parallel as factored_parallel
from process import network_factored_membership as factored_membership
from process import network_phase_transactions as phases
from process.network_address_projection import NetworkAddressProjectionError, PinnedAddressSource
from process.network_compact_dependencies import compact_slice_ref_digest
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_compact_readiness import NetworkCompactReadinessError, compact_index_digest
from process.network_compact_slice_validation import verify_compact_slice_contents
from process.network_compact_validation import _actual_memberships, _membership_sets_differ, _typed_memberships_match
from process.network_membership_copy import MembershipCopyTarget
from process.network_typed_slice_native import _MATCH_ROWS, build_matched_facts, verify_work_refs
from process.registry_typed_membership_parity import ORDER
from tests.test_network_membership_slices_postgres import _candidate, _pin, _prepare, slice_db


async def _layout(db, target, receipt, artifacts=None):
    oid = await db.connection.fetchval("SELECT to_regclass($1)::oid", db.source_schema + ".retained_addresses")
    own = CompactEdgeArtifact(target.candidate_id, target.schema_name)
    return CompactNetworkLayout(
        CompactAddressRelation(target.schema_name, "network_slice_ref"),
        CompactAddressRelation(db.source_schema, "retained_addresses"),
        (own,) if artifacts is None else tuple(sorted(artifacts, key=lambda artifact: artifact.candidate_id)),
    )


@pytest.mark.parametrize("damage", ["extra", "missing", "duplicate-owner"])
async def test_new_slice_validation_rejects_unowned_or_missing_edges(slice_db, damage):
    db = slice_db
    target = await _candidate(db, [(42, 0), (7, 0)])
    async with db.connection.transaction():
        receipt = await _prepare(db, target)
        layout = await _layout(db, target, receipt)
        await verify_compact_slice_contents(db.connection, target, layout)
    ns = '"' + target.schema_name + '"'
    if damage == "extra":
        await db.connection.execute(f"INSERT INTO {ns}.network_office_edge VALUES($1,'extra-office')", uuid4())
    elif damage == "missing":
        await db.connection.execute(
            f"DELETE FROM {ns}.network_office_edge WHERE ctid=(SELECT min(ctid) FROM {ns}.network_office_edge)"
        )
    else:
        await db.connection.execute(f"""INSERT INTO {ns}.network_slice_ref
            SELECT 45,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256
            FROM {ns}.network_slice_ref WHERE network_id=42""")
    async with db.connection.transaction():
        with pytest.raises(NetworkCompactReadinessError):
            await verify_compact_slice_contents(db.connection, target, layout)


async def test_reused_slice_metadata_must_match_its_sealed_origin(slice_db):
    db = slice_db
    first = await _candidate(db, [(42, 0)])
    async with db.connection.transaction():
        first_receipt = await _prepare(db, first)
    second = await _candidate(db, [(42, 0), (7, 1)])
    async with db.connection.transaction():
        receipt = await _prepare(db, second, previous=_pin(first, first_receipt))
        layout = await _layout(
            db,
            second,
            receipt,
            (
                CompactEdgeArtifact(first.candidate_id, first.schema_name),
                CompactEdgeArtifact(second.candidate_id, second.schema_name),
            ),
        )
        await verify_compact_slice_contents(db.connection, second, layout)
    await db.connection.execute(
        f"UPDATE \"{second.schema_name}\".network_slice_ref SET content_sha256=repeat('a',64) WHERE artifact_candidate_id=$1",
        UUID(first.candidate_id),
    )
    async with db.connection.transaction():
        with pytest.raises(NetworkCompactReadinessError):
            await verify_compact_slice_contents(db.connection, second, layout)


async def test_exact_slice_reuse_metadata_detects_digest_change(slice_db):
    db = slice_db
    target = await _candidate(db, [(42, 0), (7, 1)])
    async with db.connection.transaction():
        await _prepare(db, target)
    namespace = '"' + target.schema_name + '"'
    counts = await compact_slice_ref_digest(db.connection, target.schema_name)
    exact = await compact_slice_ref_digest(db.connection, target.schema_name, include_reuse_keys=True)
    await db.connection.execute(
        f"UPDATE {namespace}.network_slice_ref SET content_sha256=repeat('a',64) WHERE network_id=42"
    )
    assert await compact_slice_ref_digest(db.connection, target.schema_name) == counts
    assert await compact_slice_ref_digest(db.connection, target.schema_name, include_reuse_keys=True) != exact


async def test_compact_index_identity_requires_native_inverse_lookup(slice_db):
    db = slice_db
    target = await _candidate(db, [])
    async with db.connection.transaction():
        await _prepare(db, target)
    first = await compact_index_digest(db.connection, target.schema_name)
    assert len(first) == 64
    await db.connection.execute(f'DROP INDEX "{target.schema_name}".network_office_edge_location_idx')
    with pytest.raises(NetworkCompactReadinessError):
        await compact_index_digest(db.connection, target.schema_name)


async def _set_candidate(db, pairs):
    target = await _candidate(db, pairs)
    namespace = '"' + target.schema_name + '"'
    await db.connection.execute(
        f"UPDATE {namespace}.provider_location_binding SET location_key=$1 WHERE location_id=$2",
        db.keys[0],
        db.location_ids[1],
    )
    await db.connection.execute(f"CREATE INDEX ON {namespace}.provider_location_binding USING hash(location_key)")
    await db.connection.execute(
        f"CREATE INDEX ON {namespace}.network_membership(provider_system,provider_id,location_id,network_id)"
    )
    return target


async def _reference_set_difference(connection, namespace, layout):
    return await connection.fetchval(
        f"""WITH expected AS (
          SELECT DISTINCT m.network_id,b.location_key FROM {namespace}.network_membership m
          JOIN {namespace}.provider_location_binding b USING(provider_system,provider_id,location_id)
        ), actual AS ({_actual_memberships(layout)})
        SELECT EXISTS((SELECT * FROM expected EXCEPT SELECT * FROM actual)
          UNION ALL (SELECT * FROM actual EXCEPT SELECT * FROM expected))""",
        *(UUID(artifact.candidate_id) for artifact in layout.artifacts),
    )


@pytest.mark.parametrize("reuse", [False, True], ids=["generic", "retained-and-new"])
@pytest.mark.parametrize("corruption", [None, "missing", "extra", "network", "same-count"])
async def test_indexed_compact_set_parity_keeps_aliases_evidence_and_selected_reuse(slice_db, reuse, corruption):
    db = slice_db
    pairs = [(42, 0), (42, 0), (42, 1), (7, 1), (88, 2)]
    prior, artifacts = None, []
    if reuse:
        first = await _set_candidate(db, [*pairs, (99, 3)])
        async with db.connection.transaction():
            first_receipt = await _prepare(db, first)
        prior = _pin(first, first_receipt)
        artifacts.append(CompactEdgeArtifact(first.candidate_id, first.schema_name))
    copy_target = await _set_candidate(db, pairs + ([(21, 3)] if reuse else []))
    async with db.connection.transaction():
        receipt = await _prepare(db, copy_target, previous=prior)
        artifacts.append(CompactEdgeArtifact(copy_target.candidate_id, copy_target.schema_name))
        layout = await _layout(db, copy_target, receipt, artifacts)
        await verify_compact_slice_contents(db.connection, copy_target, layout)
    namespace = '"' + copy_target.schema_name + '"'
    selected = await db.connection.fetchrow(
        f"SELECT artifact_candidate_id,slice_id FROM {namespace}.network_slice_ref WHERE network_id=42"
    )
    edge = '"network_candidate_' + selected["artifact_candidate_id"].hex + '".network_office_edge'
    if corruption == "missing":
        await db.connection.execute(f"DELETE FROM {edge} WHERE slice_id=$1", selected["slice_id"])
    elif corruption == "extra":
        await db.connection.execute(f"INSERT INTO {edge} VALUES($1,'extra-office')", selected["slice_id"])
    elif corruption == "network":
        await db.connection.execute(f"UPDATE {namespace}.network_slice_ref SET network_id=43 WHERE network_id=42")
    elif corruption == "same-count":
        await db.connection.execute(
            f"UPDATE {edge} SET location_key='wrong-office' WHERE slice_id=$1", selected["slice_id"]
        )
    async with db.connection.transaction(isolation="repeatable_read", readonly=True):
        is_different = corruption is not None
        assert await _reference_set_difference(db.connection, namespace, layout) is is_different
        assert await _membership_sets_differ(db.connection, namespace, layout) is is_different
        assert (
            await _typed_memberships_match(db.connection, namespace, layout, len(pairs) + int(reuse))
            is not is_different
        )


async def test_typed_compact_validation_rejects_unbound_alias_with_same_serving_set(slice_db):
    db = slice_db
    target = await _set_candidate(db, [(42, 0), (42, 1)])
    async with db.connection.transaction():
        receipt = await _prepare(db, target)
        layout = await _layout(db, target, receipt)
    namespace = '"' + target.schema_name + '"'
    await db.connection.execute(
        f"DELETE FROM {namespace}.provider_location_binding WHERE location_id=$1", db.location_ids[1]
    )
    async with db.connection.transaction(isolation="repeatable_read", readonly=True):
        assert await _membership_sets_differ(db.connection, namespace, layout) is False
        assert await _typed_memberships_match(db.connection, namespace, layout, 2) is False


async def test_indexed_compact_set_parity_accepts_empty_artifacts(slice_db):
    db = slice_db
    target = await _set_candidate(db, [])
    async with db.connection.transaction():
        receipt = await _prepare(db, target)
        layout = await _layout(db, target, receipt, ())
        await verify_compact_slice_contents(db.connection, target, layout)
    namespace = '"' + target.schema_name + '"'
    async with db.connection.transaction(isolation="repeatable_read", readonly=True):
        assert await _reference_set_difference(db.connection, namespace, layout) is False
        assert await _membership_sets_differ(db.connection, namespace, layout) is False
        assert await _typed_memberships_match(db.connection, namespace, layout, 0) is True
        assert await _typed_memberships_match(db.connection, namespace, layout, 1) is False


async def test_compact_set_parity_preserves_readonly_without_reverse_index(slice_db):
    db = slice_db
    target = await _candidate(db, [(42, 0), (42, 0), (7, 1)])
    async with db.connection.transaction():
        receipt = await _prepare(db, target)
        layout = await _layout(db, target, receipt)
    namespace = '"' + target.schema_name + '"'
    for has_extra in (False, True):
        if has_extra:
            await db.connection.execute(f"""INSERT INTO {namespace}.network_office_edge
                SELECT slice_id,'extra-office' FROM {namespace}.network_slice_ref WHERE network_id=42""")
        async with db.connection.transaction(isolation="repeatable_read", readonly=True):
            assert await _reference_set_difference(db.connection, namespace, layout) is has_extra
            queries = []
            db.connection.add_query_logger(queries.append)
            try:
                assert await _membership_sets_differ(db.connection, namespace, layout) is has_extra
                await asyncio.sleep(0)
            finally:
                db.connection.remove_query_logger(queries.append)
            assert any(" EXCEPT " in query.query for query in queries)


async def _independent_native_work(db, target):
    """Preserve genuine native facts for the subsequent read-only comparison."""
    namespace = '"' + target.schema_name + '"'
    async with db.connection.transaction():
        await db.connection.execute(f"CREATE INDEX ON {namespace}.network_membership({ORDER})")
        counts = await build_matched_facts(
            db.connection, namespace, '"' + db.source_schema + '".retained_addresses', '"source_facts"', None
        )
        assert counts["invalid_memberships"] == counts["invalid_location_keys"] == 0
        await db.connection.execute('CREATE TEMP TABLE independent_facts AS SELECT * FROM "source_facts"')
        await db.connection.execute(
            "ALTER TABLE independent_facts ADD PRIMARY KEY(network_id,office_bucket,location_key)"
        )
    return '"independent_facts"'


@pytest.mark.parametrize(("select_bucket", "bindings_verified"), [(False, False), (True, False), (False, True)])
async def test_native_facts_keep_all_evidence_at_page_boundary(slice_db, select_bucket, bindings_verified):
    db = slice_db
    copy_target = await _candidate(db, [(7, 0), (42, 1), (99, 2)])
    namespace = '"' + copy_target.schema_name + '"'
    async with db.connection.transaction():
        await db.connection.execute(f"CREATE INDEX ON {namespace}.network_membership({ORDER})")
        await db.connection.execute(f"""INSERT INTO {namespace}.network_membership
            SELECT network_id,provider_system,provider_id,location_id,evidence_id
            FROM {namespace}.network_membership CROSS JOIN generate_series(1,{_MATCH_ROWS}) WHERE network_id=42""")
        await db.connection.execute(f"DELETE FROM {namespace}.provider_location_binding WHERE location_key='office-a'")
        affected = None
        if select_bucket:
            await db.connection.execute("""CREATE TEMP TABLE changed_buckets ON COMMIT DROP AS
                SELECT 42 AS network_id,get_byte(sha256(convert_to('office-b','UTF8')),0)&63 AS office_bucket""")
            affected = '"changed_buckets"'
        # A verified full pass groups everything in one statement and must count exactly what the pages count.
        counts = await build_matched_facts(
            db.connection,
            namespace,
            '"' + db.source_schema + '".retained_addresses',
            '"source_facts"',
            affected,
            bindings_verified=bindings_verified,
        )
        assert counts["invalid_memberships"] == (0 if select_bucket else 1)
        assert counts["invalid_location_keys"] == 0
        assert counts["membership_rows"] == _MATCH_ROWS + (1 if select_bucket else 3)
        actual = await db.connection.fetch("SELECT network_id,membership_rows FROM source_facts ORDER BY network_id")
        expected_rows = [(42, _MATCH_ROWS + 1)]
        assert list(map(tuple, actual)) == (expected_rows if select_bucket else [(7, 1), *expected_rows, (99, 1)])


def _reference_mutations(namespace):
    refs = namespace + ".network_slice_ref"
    tail = f"(SELECT network_id,office_bucket FROM {refs} ORDER BY network_id DESC,office_bucket DESC LIMIT 1)"
    return (
        f"DELETE FROM {refs} WHERE (network_id,office_bucket)={tail}",
        f"INSERT INTO {refs} SELECT 2147483647,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256 FROM {refs} ORDER BY network_id,office_bucket LIMIT 1",
        f"UPDATE {refs} SET network_id=2147483646 WHERE (network_id,office_bucket)={tail}",
        f"UPDATE {refs} SET row_count=row_count+1 WHERE (network_id,office_bucket)={tail}",
        f"UPDATE {refs} SET content_sha256=repeat('a',64) WHERE (network_id,office_bucket)={tail}",
        "DELETE FROM independent_facts WHERE network_id=(SELECT max(network_id) FROM independent_facts)",
    )


@pytest.mark.parametrize("reuse", [False, True], ids=["new", "retained-and-new"])
async def test_independent_work_requires_exact_reference_tails(slice_db, reuse):
    db = slice_db
    prior, artifacts = None, []
    if reuse:
        first = await _set_candidate(db, [(network, 0) for network in range(1, 258)])
        async with db.connection.transaction():
            first_receipt = await _prepare(db, first)
        prior = _pin(first, first_receipt)
        artifacts.append(CompactEdgeArtifact(first.candidate_id, first.schema_name))
    copy_target = await _set_candidate(db, [(network, 0) for network in range(1, 302)] + [(42, 0), (42, 1)])
    async with db.connection.transaction():
        receipt = await _prepare(db, copy_target, previous=prior)
        artifacts.append(CompactEdgeArtifact(copy_target.candidate_id, copy_target.schema_name))
        layout = await _layout(db, copy_target, receipt, artifacts)
        await verify_compact_slice_contents(db.connection, copy_target, layout)
    assert receipt.distinct_memberships == 301 and receipt.membership_rows == 303
    assert receipt.reused_slices == (257 if reuse else 0)
    work = await _independent_native_work(db, copy_target)
    async with db.connection.transaction(isolation="repeatable_read", readonly=True):
        await verify_work_refs(db.connection, copy_target, work)
    for statement in _reference_mutations('"' + copy_target.schema_name + '"'):
        savepoint = db.connection.transaction()
        await savepoint.start()
        try:
            await db.connection.execute(statement)
            with pytest.raises(NetworkCompactReadinessError):
                await verify_work_refs(db.connection, copy_target, work)
        finally:
            await savepoint.rollback()
    await verify_work_refs(db.connection, copy_target, work)


async def test_independent_work_checks_empty_reference_domain(slice_db):
    db = slice_db
    target = await _candidate(db, [])
    async with db.connection.transaction():
        await _prepare(db, target)
    work = await _independent_native_work(db, target)
    async with db.connection.transaction(isolation="repeatable_read", readonly=True):
        await verify_work_refs(db.connection, target, work)
    await db.connection.execute(
        f"INSERT INTO \"{target.schema_name}\".network_slice_ref VALUES(1,0,$1,$2,1,repeat('a',64))",
        UUID(target.candidate_id),
        uuid4(),
    )
    with pytest.raises(NetworkCompactReadinessError):
        await verify_work_refs(db.connection, target, work)


def test_validation_chunks_partition_entire_network_domain(monkeypatch):
    """Network ranges cover every ID once and a network over the row budget is checked alone."""
    monkeypatch.setattr(compact_validation, "_VALIDATION_CHUNK_ROWS", 10)
    assert compact_validation._validation_chunks([]) == [(None, None)]
    chunks = compact_validation._validation_chunks([(1, 6), (2, 6), (5, 40), (6, 25), (10, 4)])
    assert chunks == [(None, 1), (1, 2), (2, 5), (5, 6), (6, None)]


async def _apply_chunked_corruption(db, namespace, selected, corruption, expected_rows):
    """Apply one compact-slice or membership mutation for chunked validation tests."""
    edge_table = namespace + ".network_office_edge"
    ref_table = namespace + ".network_slice_ref"
    statement_by_corruption = {
        "missing": (f"DELETE FROM {edge_table} WHERE slice_id=$1", (selected["slice_id"],)),
        "extra": (f"INSERT INTO {edge_table} VALUES($1,'extra-office')", (selected["slice_id"],)),
        "wrong-network": (f"UPDATE {ref_table} SET network_id=43 WHERE network_id=88", ()),
        "same-count": (
            f"UPDATE {edge_table} SET location_key='wrong-office' WHERE slice_id=$1",
            (selected["slice_id"],),
        ),
        "unbound-alias": (
            f"DELETE FROM {namespace}.provider_location_binding WHERE location_id=$1",
            (db.location_ids[1],),
        ),
    }
    if corruption in statement_by_corruption:
        statement, arguments = statement_by_corruption[corruption]
        await db.connection.execute(statement, *arguments)
        return expected_rows
    if corruption == "wrong-bucket":
        wrong_bucket = (selected["office_bucket"] + 1) % 64
        await db.connection.execute(f"DELETE FROM {ref_table} WHERE network_id=42 AND office_bucket=$1", wrong_bucket)
        await db.connection.execute(
            f"UPDATE {ref_table} SET office_bucket=$1 WHERE network_id=42 AND office_bucket=$2",
            wrong_bucket,
            selected["office_bucket"],
        )
        return expected_rows
    membership_by_corruption = {"extra-high-network": (500, "extra-ev"), "nonpositive-network": (0, "zero-ev")}
    if corruption in membership_by_corruption:
        network_id, evidence_id = membership_by_corruption[corruption]
        await db.connection.execute(
            f"INSERT INTO {namespace}.network_membership VALUES($1,'npi','1000000004',$2,$3)",
            network_id,
            db.location_ids[0],
            evidence_id,
        )
        return expected_rows + 1
    return expected_rows + int(corruption == "wrong-expected-rows")


@pytest.mark.parametrize(
    "corruption",
    [
        None,
        "missing",
        "extra",
        "wrong-bucket",
        "wrong-network",
        "same-count",
        "unbound-alias",
        "wrong-expected-rows",
        "extra-high-network",
        "nonpositive-network",
    ],
)
async def test_chunked_typed_compact_validation_handles_mega_networks_and_corruptions(
    slice_db, monkeypatch, corruption
):
    """Chunked order-indexed validation accepts valid mega-networks and rejects every corruption."""
    db = slice_db
    monkeypatch.setattr(compact_validation, "_VALIDATION_CHUNK_ROWS", 2)
    pairs = [(7, 0), (42, 0), (42, 1), (42, 2), (42, 3), (88, 2), (99, 3)]
    copy_target = await _candidate(db, pairs)
    namespace = '"' + copy_target.schema_name + '"'
    await db.connection.execute(
        f"CREATE INDEX typed_effective_membership_order_idx ON {namespace}.network_membership({ORDER})"
    )
    async with db.connection.transaction():
        receipt = await _prepare(db, copy_target)
        layout = await _layout(db, copy_target, receipt)
        await verify_compact_slice_contents(db.connection, copy_target, layout)
    selected = await db.connection.fetchrow(
        f"SELECT slice_id,office_bucket FROM {namespace}.network_slice_ref WHERE network_id=42 ORDER BY office_bucket LIMIT 1"
    )
    expected_rows = await _apply_chunked_corruption(db, namespace, selected, corruption, len(pairs))
    async with db.connection.transaction(isolation="repeatable_read", readonly=True):
        assert await _typed_memberships_match(db.connection, namespace, layout, expected_rows) is (corruption is None)


def _registry_test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


def _factored_pool_factory(dsn: str, *, max_cap: int = 6):
    """Build a bounded asyncpg worker pool factory for parallel factored streaming tests."""

    @asynccontextmanager
    async def _open_pool(max_workers: int = 4):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, min(int(max_workers), max_cap)))
        try:
            yield pool
        finally:
            await pool.close()

    return _open_pool


@dataclass(frozen=True)
class _FactoredStreamFixture:
    base_schema: str
    cand_schema: str
    cand_id: str
    office_sources: compact_offices.CompactOfficeSources


async def _seed_factored_stream_tables(conn: asyncpg.Connection, base_schema: str, cand_schema: str) -> None:
    """Create >=64-page factored membership, set dict, bindings, and address tables across 4 systems."""
    for schema_name in (base_schema, cand_schema):
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    model_table = EntityAddressUnified.__table__.to_metadata(MetaData(), schema=base_schema)
    await conn.execute(str(CreateTable(model_table).compile(dialect=dialect())))
    await conn.execute(
        f"""INSERT INTO "{base_schema}".entity_address_unified (
            location_key, entity_type, entity_id, npi, entity_name, row_origin, checksum,
            type, address_precision, address_key, lat, long, state_name, city_name, zip5,
            postal_code, first_line, second_line, country_code, taxonomy_array, confidence_score
        )
        SELECT
            CASE WHEN i = 1 THEN 'café-shared-loc' ELSE md5('floc:' || i::text) END,
            'npi', (1000000000 + (i % 600))::text, 1000000000 + (i % 600),
            'Factored Clinic ' || repeat('Y', 120) || i::text, 'base', i,
            'practice', 'street',
            (substr(md5('fa:' || i::text),1,8)||'-'||substr(md5('fa:' || i::text),9,4)||'-'||
             substr(md5('fa:' || i::text),13,4)||'-'||substr(md5('fa:' || i::text),17,4)||'-'||
             substr(md5('fa:' || i::text),21,12))::uuid,
            34.0, -118.0, 'CA', 'Metro', '90001', '90001', i::text || ' Main St', NULL, 'US', ARRAY[101], 80
        FROM generate_series(1, 2000) i"""
    )
    ns = f'"{cand_schema}"'
    await factored_membership.create_factored_membership_tables(conn, ns)
    await conn.execute(
        f"""CREATE TABLE {ns}.provider_location_binding (
            provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
            location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id)
        );
        CREATE TABLE {ns}.network_office_dict (
            office_id integer PRIMARY KEY, location_key text NOT NULL, network_ids integer[] NOT NULL
        );
        CREATE TABLE {ns}.network_slice_ref (
            network_id integer NOT NULL, office_bucket integer NOT NULL,
            artifact_candidate_id uuid NOT NULL, slice_id uuid NOT NULL,
            row_count bigint NOT NULL, content_sha256 text NOT NULL, office_ids integer[] NOT NULL
        );"""
    )


async def _populate_factored_stream_rows(conn: asyncpg.Connection, base_schema: str, cand_schema: str) -> None:
    """Populate >=64-page network_office_membership spanning npi, tin, manual, and non-ASCII systems."""
    ns = f'"{cand_schema}"'
    await conn.execute(
        f"""INSERT INTO {ns}.{factored_membership.FACTORED_SET_DICT_TABLE} (network_set_id, network_ids)
        VALUES (1, ARRAY[10, 20]), (2, ARRAY[20, 30]), (3, ARRAY[40]), (4, ARRAY[10, 50]);
        ALTER TABLE {ns}.{factored_membership.FACTORED_SET_DICT_TABLE} ADD PRIMARY KEY (network_set_id);"""
    )
    await conn.execute(
        f"""INSERT INTO {ns}.provider_location_binding
        SELECT
            CASE
                WHEN i <= 7200 THEN 'npi'
                WHEN i <= 7700 THEN 'provider_directory'
                ELSE 'manual'
            END AS provider_system,
            CASE
                WHEN i = 1 THEN '!edge-min-id'
                WHEN i = 2 THEN 'café-prov-1'
                WHEN i <= 60 THEN 'skewed-hot-provider'
                ELSE (1000000000 + i)::text
            END AS provider_id,
            (substr(md5('fl:' || i::text),1,8)||'-'||substr(md5('fl:' || i::text),9,4)||'-'||
             substr(md5('fl:' || i::text),13,4)||'-'||substr(md5('fl:' || i::text),17,4)||'-'||
             substr(md5('fl:' || i::text),21,12))::uuid AS location_id,
            a.location_key, a.entity_type, a.entity_id
        FROM generate_series(1, 8000) i
        JOIN "{base_schema}".entity_address_unified a ON a.checksum = 1 + ((i - 1) % 2000)"""
    )
    await conn.execute(
        f"""INSERT INTO {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}
            (provider_system, provider_id, location_id, network_set_id, membership_rows)
        SELECT b.provider_system, b.provider_id, b.location_id,
               1 + (abs(hashtext(b.location_id::text)) % 4),
               2::bigint
        FROM {ns}.provider_location_binding b"""
    )
    await conn.execute(
        f"""ALTER TABLE {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}
            ADD PRIMARY KEY (provider_system, provider_id, location_id, network_set_id);
        CREATE INDEX typed_office_location_idx ON {ns}.provider_location_binding
            (location_key, provider_system, provider_id);
        ANALYZE "{base_schema}".entity_address_unified;
        ANALYZE {ns}.provider_location_binding;
        ANALYZE {ns}.{factored_membership.FACTORED_SET_DICT_TABLE};
        ANALYZE {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE};"""
    )


@asynccontextmanager
async def _factored_stream_fixture(dsn: str):
    """Yield a connection and >=64-page factored membership streaming fixture."""
    tag = uuid4().hex[:10]
    base_schema = f"test_fstr_base_{tag}"
    cand_uuid = uuid4()
    cand_schema = f"network_candidate_{cand_uuid.hex}"
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_factored_stream_tables(conn, base_schema, cand_schema)
        await _populate_factored_stream_rows(conn, base_schema, cand_schema)
        office_sources = compact_offices.CompactOfficeSources(
            PinnedAddressSource(base_schema, "entity_address_unified", "ed-1")
        )
        yield conn, _FactoredStreamFixture(base_schema, cand_schema, str(cand_uuid), office_sources)
    finally:
        for schema_name in (base_schema, cand_schema):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _compile_factored_snapshot(
    conn: asyncpg.Connection, fx: _FactoredStreamFixture, *, pool_factory=None
) -> tuple[dict, list[tuple], list[tuple]]:
    """Run Stage 6B accounting + v2 slice compilation and return exact receipt, dict, and ref rows."""
    ns = f'"{fx.cand_schema}"'
    await conn.execute(f"TRUNCATE {ns}.network_office_dict, {ns}.network_slice_ref")
    copy_target = MembershipCopyTarget(str(UUID(int=1)), str(UUID(int=2)), str(UUID(int=3)), fx.cand_id, fx.cand_schema)
    ctx_mgr = phases.network_worker_pool_factory(pool_factory) if pool_factory is not None else contextlib.nullcontext()
    with ctx_mgr:
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            prepared, receipt = await factored_membership.prepare_factored_accounting_work(
                conn, ns, fx.office_sources, for_preparation=True
            )
            await factored_membership.prepare_v2_slices_factored(conn, copy_target, prepared_slices=prepared)
    dict_rows = [
        tuple(entry)
        for entry in await conn.fetch(
            f"SELECT office_id, location_key, network_ids FROM {ns}.network_office_dict ORDER BY office_id"
        )
    ]
    ref_rows = [
        tuple(entry)
        for entry in await conn.fetch(
            f"SELECT network_id, office_bucket, slice_id, row_count, content_sha256, office_ids "
            f"FROM {ns}.network_slice_ref ORDER BY network_id, office_bucket"
        )
    ]
    return receipt, dict_rows, ref_rows


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_matches_serial_bit_for_bit(caplog):
    """Parallel sharded checked streaming produces bit-for-bit identical dicts, slices, and receipts."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        serial_receipt, serial_dict, serial_refs = await _compile_factored_snapshot(conn, fx, pool_factory=None)
        with caplog.at_level(logging.INFO):
            parallel_receipt, parallel_dict, parallel_refs = await _compile_factored_snapshot(
                conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6)
            )
        assert any("label='factored_checked_stream_parallel'" in msg and "workers=6" in msg for msg in caplog.messages)
        assert parallel_receipt == serial_receipt
        assert parallel_dict == serial_dict
        assert parallel_refs == serial_refs


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_shuffled_order_and_invalid_rows(monkeypatch, caplog):
    """Reversed shard completion order stays bit-for-bit identical and invalid bindings raise identically."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        serial_receipt, serial_dict, serial_refs = await _compile_factored_snapshot(conn, fx, pool_factory=None)

        orig_plan = factored_parallel._plan_factored_shards

        async def _reversed_plan(c, schema, schema_name):
            planned = await orig_plan(c, schema, schema_name)
            return list(reversed(planned)) if planned is not None else None

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _reversed_plan)
            rev_receipt, rev_dict, rev_refs = await _compile_factored_snapshot(
                conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=4)
            )
        assert (rev_receipt, rev_dict, rev_refs) == (serial_receipt, serial_dict, serial_refs)

        # Missing binding and blank location_key must fail identically in parallel mode.
        ns = f'"{fx.cand_schema}"'
        await conn.execute(
            f"INSERT INTO {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} VALUES ('npi', '9999999999', $1, 1, 3)",
            uuid4(),
        )
        with pytest.raises(NetworkAddressProjectionError) as serial_err:
            await _compile_factored_snapshot(conn, fx, pool_factory=None)
        caplog.clear()
        with caplog.at_level(logging.INFO), pytest.raises(NetworkAddressProjectionError) as par_err:
            await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
        assert str(par_err.value) == str(serial_err.value)
        assert any("label='factored_checked_stream_parallel'" in msg for msg in caplog.messages)

        await conn.execute(
            f"DELETE FROM {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} WHERE provider_id = '9999999999'"
        )
        blank_loc = uuid4()
        await conn.execute(
            f"INSERT INTO {ns}.provider_location_binding VALUES ('npi', '9999999998', $1, '', 'npi', '9999999998')",
            blank_loc,
        )
        await conn.execute(
            f"INSERT INTO {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} VALUES ('npi', '9999999998', $1, 1, 2)",
            blank_loc,
        )
        hasher_cls = factored_membership._native_slice_hasher_cls()
        caplog.clear()
        with (
            caplog.at_level(logging.INFO),
            phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)),
            pytest.raises(NetworkAddressProjectionError) as blank_err,
        ):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await factored_membership._prepare_factored_checked_single_pass(
                    conn, ns, hasher_cls, can_use_parallel=True
                )
        assert str(blank_err.value) == str(serial_err.value)
        assert any("label='factored_checked_stream_parallel'" in msg for msg in caplog.messages)


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_pool_clamping_and_legacy_wheel(monkeypatch, caplog):
    """Small pools clamp cleanly and older native wheels fall back seamlessly to serial streaming."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        serial_out = await _compile_factored_snapshot(conn, fx, pool_factory=None)

        with caplog.at_level(logging.INFO):
            cap2_out = await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=2))
        assert cap2_out == serial_out
        assert any("label='factored_checked_stream_parallel'" in msg and "workers=2" in msg for msg in caplog.messages)

        caplog.clear()
        with caplog.at_level(logging.INFO):
            cap1_out = await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=1))
        assert cap1_out == serial_out
        assert not any("label='factored_checked_stream_parallel'" in msg for msg in caplog.messages)

        real_cls = factored_membership._native_slice_hasher_cls()

        class _LegacyWheelHasher:
            def __init__(self) -> None:
                self._inner = real_cls()

            def feed_network_set_dict_copy_bytes(self, chunk):
                return self._inner.feed_network_set_dict_copy_bytes(chunk)

            def feed_factored_office_checked_copy_bytes(self, chunk):
                return self._inner.feed_factored_office_checked_copy_bytes(chunk)

            def factored_binding_check_totals(self):
                return self._inner.factored_binding_check_totals()

            def prepare_v2_factored(self):
                return self._inner.prepare_v2_factored()

            def compile_v2_bucket(self, *args):
                return self._inner.compile_v2_bucket(*args)

            def release_v2_factored(self):
                return self._inner.release_v2_factored()

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(factored_membership, "_native_slice_hasher_cls", lambda: _LegacyWheelHasher)
            legacy_out = await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
        assert legacy_out == serial_out


@pytest.mark.asyncio
async def test_factored_parallel_lockfree_and_synchronized_fallback_parity(monkeypatch, caplog):
    """Lock-free wheels bypass Python locking while older sharded wheels keep synchronized fallback."""
    real_cls = factored_membership._native_slice_hasher_cls()
    if not factored_parallel.can_stream_factored_checked_parallel(real_cls):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        serial_out = await _compile_factored_snapshot(conn, fx, pool_factory=None)

        observed_locks: list[object] = []
        orig_sync = factored_parallel._make_synchronized_shard_consumer

        def _spied_sync(hasher, hasher_lock, shard_idx: int):
            observed_locks.append(hasher_lock)
            return orig_sync(hasher, hasher_lock, shard_idx)

        with monkeypatch.context() as patch_ctx, caplog.at_level(logging.INFO):
            patch_ctx.setattr(factored_parallel, "_make_synchronized_shard_consumer", _spied_sync)
            patch_ctx.setattr(factored_parallel, "_supports_lockfree_factored_shards", lambda _cls: False)
            sync_out = await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
        assert sync_out == serial_out
        assert (
            len(observed_locks) > 0
            and all(lock is not None for lock in observed_locks)
            and len({id(lock) for lock in observed_locks}) == 1
        )
        assert any("label='factored_checked_stream_parallel'" in msg and "lockfree=0" in msg for msg in caplog.messages)

        if factored_parallel._supports_lockfree_factored_shards(real_cls):
            observed_locks.clear()
            caplog.clear()
            with monkeypatch.context() as patch_ctx, caplog.at_level(logging.INFO):
                patch_ctx.setattr(factored_parallel, "_make_synchronized_shard_consumer", _spied_sync)
                lf_out = await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
            assert lf_out == serial_out
            assert len(observed_locks) > 0 and all(lock is None for lock in observed_locks)
            assert any(
                "label='factored_checked_stream_parallel'" in msg and "lockfree=1" in msg for msg in caplog.messages
            )


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_uncommitted_caller_stays_serial():
    """Uncommitted rows inside a non-preparation single transaction stay serial and remain visible."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        serial_receipt, _, _ = await _compile_factored_snapshot(conn, fx, pool_factory=None)
        ns = f'"{fx.cand_schema}"'
        with (
            phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)),
            pytest.raises(RuntimeError, match="rollback_uncommitted"),
        ):
            async with conn.transaction():
                extra_loc = uuid4()
                base_entry = await conn.fetchrow(
                    f'SELECT * FROM "{fx.base_schema}".entity_address_unified WHERE checksum = 1'
                )
                await conn.execute(
                    f"INSERT INTO {ns}.provider_location_binding VALUES ('npi', '8888888888', $1, $2, $3, $4)",
                    extra_loc,
                    base_entry["location_key"],
                    base_entry["entity_type"],
                    base_entry["entity_id"],
                )
                await conn.execute(
                    f"INSERT INTO {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                    "VALUES ('npi', '8888888888', $1, 1, 5)",
                    extra_loc,
                )
                _, uncomm_receipt = await factored_membership.prepare_factored_accounting_work(
                    conn, ns, fx.office_sources, for_preparation=False
                )
                assert uncomm_receipt["membership_rows"] == serial_receipt["membership_rows"] + 5
                raise RuntimeError("rollback_uncommitted")


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_mid_shard_error(monkeypatch):
    """Mid-shard SQL failures cancel sibling workers cleanly and propagate the original error."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        orig_plan = factored_parallel._plan_factored_shards

        async def _failing_plan(c, schema, schema_name):
            planned = await orig_plan(c, schema, schema_name)
            assert planned is not None and len(planned) >= 3
            planned[1] = factored_parallel._FactoredRangeShard(sql="SELECT 1 / 0", args=())
            return planned

        with monkeypatch.context() as patch_ctx, pytest.raises(asyncpg.DivisionByZeroError):
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _failing_plan)
            await _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_cancellation(monkeypatch):
    """Repeated parent cancellation and independent worker cancellation abort sleeping shards cleanly."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        orig_plan = factored_parallel._plan_factored_shards
        orig_copy = factored_parallel._stream_shard_copy
        sleep_started = asyncio.Event()

        async def _sleeping_plan(c, schema, schema_name):
            planned = await orig_plan(c, schema, schema_name)
            assert planned is not None and len(planned) >= 2
            planned[0] = factored_parallel._FactoredRangeShard(
                sql="SELECT 'x'::text, 1::integer, 1::bigint FROM pg_sleep(30)", args=()
            )
            return planned

        async def _sleeping_copy(c, query, *args, consume):
            if "pg_sleep" in query:
                sleep_started.set()
            return await orig_copy(c, query, *args, consume=consume)

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _sleeping_plan)
            patch_ctx.setattr(factored_parallel, "_stream_shard_copy", _sleeping_copy)
            task = asyncio.create_task(
                _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
            )
            await asyncio.wait_for(sleep_started.wait(), timeout=5.0)
            await asyncio.sleep(0.05)
            task.cancel()
            await asyncio.sleep(0.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=10.0)

        shard_sleep_started = asyncio.Event()

        async def _independent_cancel_copy(c, query, *args, consume):
            if "network_set_dict" in query:
                return await orig_copy(c, query, *args, consume=consume)
            if "pg_sleep" in query:
                shard_sleep_started.set()
                return await orig_copy(c, query, *args, consume=consume)
            await asyncio.wait_for(shard_sleep_started.wait(), timeout=5.0)
            raise asyncio.CancelledError()

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _sleeping_plan)
            patch_ctx.setattr(factored_parallel, "_stream_shard_copy", _independent_cancel_copy)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(
                    _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6)),
                    timeout=10.0,
                )
        assert shard_sleep_started.is_set()


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_held_phase_and_missing_stats(caplog):
    """Held phases and single-system unanalyzed tables decline parallel streaming without mutating hasher."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        serial_out = await _compile_factored_snapshot(conn, fx, pool_factory=None)

        caplog.clear()
        with (
            caplog.at_level(logging.INFO),
            phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)),
        ):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                with phases.held_phase(conn):
                    _, held_receipt = await factored_membership.prepare_factored_accounting_work(
                        conn, f'"{fx.cand_schema}"', fx.office_sources, for_preparation=True
                    )
        assert held_receipt == serial_out[0]
        assert not any("label='factored_checked_stream_parallel'" in msg for msg in caplog.messages)

        ns = f'"{fx.cand_schema}"'
        await conn.execute(
            f"DELETE FROM {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} WHERE provider_system <> 'npi'"
        )
        await conn.execute(f"DELETE FROM {ns}.provider_location_binding WHERE provider_system <> 'npi'")
        await conn.execute(
            f"CREATE TABLE {ns}._tmp_m (LIKE {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} INCLUDING ALL)"
        )
        await conn.execute(
            f"INSERT INTO {ns}._tmp_m SELECT * FROM {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}"
        )
        await conn.execute(f"DROP TABLE {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}")
        await conn.execute(f"ALTER TABLE {ns}._tmp_m RENAME TO {factored_membership.FACTORED_MEMBERSHIP_TABLE}")
        single_serial = await _compile_factored_snapshot(conn, fx, pool_factory=None)
        caplog.clear()
        with caplog.at_level(logging.INFO):
            single_fallback = await _compile_factored_snapshot(
                conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6)
            )
        assert single_fallback == single_serial
        assert not any("label='factored_checked_stream_parallel'" in msg for msg in caplog.messages)


async def _active_tagged_worker_count(dsn: str, tag: str) -> int:
    inspector = await asyncpg.connect(dsn)
    try:
        return int(
            await inspector.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE pid <> pg_backend_pid() AND state <> 'idle' AND query LIKE $1",
                f"%{tag}%",
            )
            or 0
        )
    finally:
        await inspector.close()


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_post_ready_for_query_cancel(monkeypatch):
    """Multi-batch (>512 KiB) COPY handles post-ReadyForQuery repeated cancel without hanging or leaking."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    tag = f"f2tb_{uuid4().hex[:8]}"
    async with _factored_stream_fixture(dsn) as (conn, fx):
        orig_plan = factored_parallel._plan_factored_shards
        orig_make_consumer = factored_parallel._make_synchronized_shard_consumer
        entered = threading.Event()
        release = threading.Event()
        callback_states: list[str] = []

        async def _heavy_plan(c, schema, schema_name):
            planned = await orig_plan(c, schema, schema_name)
            assert planned is not None and len(planned) >= 3
            planned[0] = factored_parallel._FactoredRangeShard(
                sql=f"SELECT /* {tag} */ repeat('k', 32)::text, 1::integer, 1::bigint FROM generate_series(1, 22000)",
                args=(),
            )
            planned[1] = factored_parallel._FactoredRangeShard(
                sql=f"SELECT /* {tag} */ 'x'::text, 1::integer, 1::bigint FROM pg_sleep(30)",
                args=(),
            )
            return planned

        def _holding_consumer(hasher, lock, shard_idx):
            inner = orig_make_consumer(hasher, lock, shard_idx)

            def _wrapped(chunk: bytes) -> None:
                if shard_idx == 0 and not entered.is_set():
                    entered.set()
                    release.wait(5.0)
                    callback_states.append("drained")
                inner(chunk)

            return _wrapped

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _heavy_plan)
            patch_ctx.setattr(factored_parallel, "_make_synchronized_shard_consumer", _holding_consumer)
            task = asyncio.create_task(
                _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
            )
            await asyncio.to_thread(entered.wait, 5.0)
            await asyncio.sleep(0.15)
            task.cancel()
            await asyncio.sleep(0.01)
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=10.0)
        assert callback_states == ["drained"]
        assert await conn.fetchval("SELECT 1") == 1
        assert await _active_tagged_worker_count(dsn, tag) == 0


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_late_sql_error(monkeypatch):
    """Mid-stream SQL errors after >512 KiB abort sleeping sibling shards and leave no active backends."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    tag = f"f2ts_{uuid4().hex[:8]}"
    async with _factored_stream_fixture(dsn) as (conn, fx):
        orig_plan = factored_parallel._plan_factored_shards
        orig_make_consumer = factored_parallel._make_synchronized_shard_consumer
        completed_batches: list[int] = []

        async def _late_sql_error_plan(connection, schema, schema_name):
            planned = await orig_plan(connection, schema, schema_name)
            assert planned is not None and len(planned) >= 3
            planned[0] = factored_parallel._FactoredRangeShard(
                sql=(
                    f"SELECT /* {tag} */ repeat('k', 32)::text, 1::integer, "
                    "CASE WHEN g = 14000 THEN (1 / (g - 14000))::bigint ELSE 1::bigint END "
                    "FROM generate_series(1, 15000) g"
                ),
                args=(),
            )
            planned[1] = factored_parallel._FactoredRangeShard(
                sql=f"SELECT /* {tag} */ 'x'::text, 1::integer, 1::bigint FROM pg_sleep(30)",
                args=(),
            )
            return planned

        def _counting_consumer(hasher, lock, shard_idx):
            inner = orig_make_consumer(hasher, lock, shard_idx)

            def _wrapped(chunk: bytes) -> None:
                if shard_idx == 0:
                    completed_batches.append(len(chunk))
                inner(chunk)

            return _wrapped

        with monkeypatch.context() as patch_ctx, pytest.raises(asyncpg.DivisionByZeroError):
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _late_sql_error_plan)
            patch_ctx.setattr(factored_parallel, "_make_synchronized_shard_consumer", _counting_consumer)
            await asyncio.wait_for(
                _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6)),
                timeout=10.0,
            )
        assert len(completed_batches) >= 1
        assert await _active_tagged_worker_count(dsn, tag) == 0


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_native_rust_error(monkeypatch):
    """Native consumer errors fail fast, abort sleeping sibling shards, and propagate the original error."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    tag = f"f2tn_{uuid4().hex[:8]}"
    async with _factored_stream_fixture(dsn) as (conn, fx):
        orig_plan = factored_parallel._plan_factored_shards

        async def _heavy_and_sleep_plan(c, schema, schema_name):
            planned = await orig_plan(c, schema, schema_name)
            assert planned is not None and len(planned) >= 3
            planned[0] = factored_parallel._FactoredRangeShard(
                sql=f"SELECT /* {tag} */ repeat('k', 32)::text, 1::integer, 1::bigint FROM generate_series(1, 15000)",
                args=(),
            )
            planned[1] = factored_parallel._FactoredRangeShard(
                sql=f"SELECT /* {tag} */ 'x'::text, 1::integer, 1::bigint FROM pg_sleep(30)",
                args=(),
            )
            return planned

        def _failing_native_consumer(hasher, lock, shard_idx):
            def _boom(_chunk: bytes) -> None:
                if shard_idx == 0:
                    raise ValueError("native_shard_fail")

            return _boom

        with monkeypatch.context() as patch_ctx, pytest.raises(ValueError, match="native_shard_fail"):
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _heavy_and_sleep_plan)
            patch_ctx.setattr(factored_parallel, "_make_synchronized_shard_consumer", _failing_native_consumer)
            await asyncio.wait_for(
                _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6)),
                timeout=10.0,
            )
        assert await _active_tagged_worker_count(dsn, tag) == 0


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_dict_copy_cancellation(monkeypatch):
    """Cancelling active network_set_dict COPY (including proxy terminate fallback) preserves CancelledError."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        entered = threading.Event()
        release = threading.Event()
        orig_run_tx = factored_parallel._run_worker_copy_tx

        async def _heavy_dict_tx(wc, qschema, snap, query, args, *, consume, apply_join_settings):
            if not apply_join_settings:
                query = "SELECT g::integer, ARRAY[1, 2, 3, 4]::integer[] FROM generate_series(1, 20000) g"
                orig_consume = consume

                def _holding_dict(chunk: bytes) -> None:
                    if not entered.is_set():
                        entered.set()
                        release.wait(5.0)
                    orig_consume(chunk)

                consume = _holding_dict
            return await orig_run_tx(
                wc, qschema, snap, query, args, consume=consume, apply_join_settings=apply_join_settings
            )

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(factored_parallel, "_COPY_CANCEL_GRACE_SECONDS", 0.05)
            patch_ctx.setattr(factored_parallel, "_run_worker_copy_tx", _heavy_dict_tx)
            task = asyncio.create_task(
                _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6))
            )
            await asyncio.to_thread(entered.wait, 5.0)
            await asyncio.sleep(0.05)
            task.cancel()
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=10.0)
        assert await conn.fetchval("SELECT 1") == 1


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_native_error_survives_proxy_terminate(monkeypatch):
    """Native Rust error during slow shard stays intact when PoolConnectionProxy.terminate() runs."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        orig_plan = factored_parallel._plan_factored_shards

        async def _slow_after_batch_plan(c, schema, schema_name):
            planned = await orig_plan(c, schema, schema_name)
            assert planned is not None and len(planned) >= 3
            planned[0] = factored_parallel._FactoredRangeShard(
                sql=(
                    "SELECT repeat('k', 32)::text, 1::integer, 1::bigint FROM generate_series(1, 15000) "
                    "UNION ALL SELECT 'z'::text, 1::integer, 1::bigint FROM pg_sleep(30)"
                ),
                args=(),
            )
            return planned

        def _failing_native(hasher, lock, shard_idx):
            def _boom(_chunk: bytes) -> None:
                if shard_idx == 0:
                    raise ValueError("native_terminate_fail")

            return _boom

        with monkeypatch.context() as patch_ctx, pytest.raises(ValueError, match="native_terminate_fail"):
            patch_ctx.setattr(factored_parallel, "_COPY_CANCEL_GRACE_SECONDS", 0.05)
            patch_ctx.setattr(factored_parallel, "_plan_factored_shards", _slow_after_batch_plan)
            patch_ctx.setattr(factored_parallel, "_make_synchronized_shard_consumer", _failing_native)
            await asyncio.wait_for(
                _compile_factored_snapshot(conn, fx, pool_factory=_factored_pool_factory(dsn, max_cap=6)),
                timeout=10.0,
            )


async def _seed_varchar_c_collation_schema(conn: asyncpg.Connection, qschema: str) -> None:
    await conn.execute(f"CREATE SCHEMA {qschema}")
    await conn.execute(
        f"""CREATE TABLE {qschema}.{factored_membership.FACTORED_SET_DICT_TABLE} (
            network_set_id integer PRIMARY KEY, network_ids integer[] NOT NULL
        );
        CREATE TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} (
            provider_system varchar(32) COLLATE "C" NOT NULL,
            provider_id varchar(64) COLLATE "C" NOT NULL,
            location_id uuid NOT NULL,
            network_set_id integer NOT NULL,
            membership_rows bigint NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id)
        );
        CREATE TABLE {qschema}.provider_location_binding (
            provider_system varchar(32) COLLATE "C" NOT NULL,
            provider_id varchar(64) COLLATE "C" NOT NULL,
            location_id uuid NOT NULL,
            location_key text NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id)
        )"""
    )
    await conn.execute(
        f"INSERT INTO {qschema}.{factored_membership.FACTORED_SET_DICT_TABLE} VALUES (1, ARRAY[10, 20]), (2, ARRAY[20, 30])"
    )
    await conn.execute(
        f"""INSERT INTO {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}
        SELECT
            CASE WHEN i % 10 < 8 THEN 'npi' ELSE 'provider_directory' END,
            CASE WHEN i % 3 = 0 THEN 'A_' || lpad(i::text, 6, '0')
                 WHEN i % 3 = 1 THEN 'a-' || lpad(i::text, 6, '0')
                 ELSE 'B.' || lpad(i::text, 6, '0') END,
            (substr(md5('vc:' || i::text),1,8)||'-'||substr(md5('vc:' || i::text),9,4)||'-'||
             substr(md5('vc:' || i::text),13,4)||'-'||substr(md5('vc:' || i::text),17,4)||'-'||
             substr(md5('vc:' || i::text),21,12))::uuid,
            1 + (i % 2), 1 + (i % 4)
        FROM generate_series(1, 8000) i"""
    )
    await conn.execute(
        f"""INSERT INTO {qschema}.provider_location_binding
        SELECT provider_system, provider_id, location_id, 'lk_' || (abs(hashtext(provider_id)) % 500)::text
        FROM {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}"""
    )
    await conn.execute(f"ANALYZE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}")
    await conn.execute(f"ANALYZE {qschema}.provider_location_binding")


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_varchar_and_c_collation_parity(caplog):
    """Matching varchar(N) and COLLATE C keys achieve bit-for-bit parallel parity; mismatched types decline."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"test_fcoll_{uuid4().hex[:10]}"
    qschema = f'"{schema}"'
    try:
        await _seed_varchar_c_collation_schema(conn, qschema)
        hasher_cls = factored_membership._native_slice_hasher_cls()
        serial_hasher = hasher_cls()
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            await factored_membership._stream_factored_checked_into_hasher(conn, qschema, serial_hasher)
        serial_totals = serial_hasher.factored_binding_check_totals()
        serial_prep = serial_hasher.prepare_v2_factored()

        parallel_hasher = hasher_cls()
        caplog.clear()
        with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                used = await factored_parallel.has_streamed_factored_checked_parallel(conn, qschema, parallel_hasher)
        assert used is True
        assert any("label='factored_checked_stream_parallel'" in msg for msg in caplog.messages)
        assert parallel_hasher.factored_binding_check_totals() == serial_totals
        assert parallel_hasher.prepare_v2_factored() == serial_prep

        await conn.execute(f"ALTER TABLE {qschema}.provider_location_binding ALTER COLUMN provider_id TYPE text")
        assert await factored_parallel._resolve_eligible_schema(conn, qschema) is None
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {qschema} CASCADE")
        await conn.close()


async def _create_valid_guard_schema(conn: asyncpg.Connection, qschema: str) -> None:
    await conn.execute(f"DROP SCHEMA IF EXISTS {qschema} CASCADE")
    await conn.execute(f"CREATE SCHEMA {qschema}")
    await conn.execute(
        f"""CREATE TABLE {qschema}.{factored_membership.FACTORED_SET_DICT_TABLE} (
            network_set_id integer PRIMARY KEY, network_ids integer[] NOT NULL
        );
        CREATE TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} (
            provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
            network_set_id integer NOT NULL, membership_rows bigint NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id)
        );
        CREATE TABLE {qschema}.provider_location_binding (
            provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
            location_key text NOT NULL, PRIMARY KEY (provider_system, provider_id, location_id)
        )"""
    )


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_index_and_relation_guards():
    """Positive control passes; inheritance children, pattern_ops, INCLUDE, and partitioned tables decline."""
    dsn = _registry_test_dsn()
    guard_conn = await asyncpg.connect(dsn)
    guard_schema = f"test_fguard_{uuid4().hex[:10]}"
    qschema = f'"{guard_schema}"'
    try:
        await _create_valid_guard_schema(guard_conn, qschema)
        assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) == guard_schema

        await guard_conn.execute(
            f"CREATE TABLE {qschema}.mem_child () INHERITS ({qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE})"
        )
        assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) is None

        await _create_valid_guard_schema(guard_conn, qschema)
        await guard_conn.execute(
            f"ALTER TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
            "DROP CONSTRAINT network_office_membership_pkey"
        )
        await guard_conn.execute(
            f"CREATE INDEX mem_pat_idx ON {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
            "(provider_system text_pattern_ops, provider_id text_pattern_ops, location_id)"
        )
        assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) is None
        await guard_conn.execute(f"DROP INDEX {qschema}.mem_pat_idx")
        await guard_conn.execute(
            f"CREATE INDEX mem_inc_idx ON {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
            "(provider_system, provider_id) INCLUDE (location_id)"
        )
        assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) is None

        await _create_valid_guard_schema(guard_conn, qschema)
        await guard_conn.execute(f"DROP TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}")
        await guard_conn.execute(
            f"CREATE TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} ("
            "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
            "network_set_id integer NOT NULL, membership_rows bigint NOT NULL, "
            "PRIMARY KEY (provider_system, provider_id, location_id)) PARTITION BY LIST (provider_system)"
        )
        assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) is None
    finally:
        await guard_conn.execute(f"DROP SCHEMA IF EXISTS {qschema} CASCADE")
        await guard_conn.close()


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_not_valid_and_icu_collation_guards():
    """PG18 NOT VALID NOT NULL constraints and non-deterministic ICU collations decline deterministically."""
    dsn = _registry_test_dsn()
    guard_conn = await asyncpg.connect(dsn)
    guard_schema = f"test_fguard2_{uuid4().hex[:10]}"
    qschema = f'"{guard_schema}"'
    try:
        if int(await guard_conn.fetchval("SHOW server_version_num")) >= 180000:
            await _create_valid_guard_schema(guard_conn, qschema)
            await guard_conn.execute(
                f"ALTER TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                "DROP CONSTRAINT network_office_membership_pkey"
            )
            await guard_conn.execute(
                f"ALTER TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                "ALTER COLUMN provider_id DROP NOT NULL"
            )
            await guard_conn.execute(
                f"ALTER TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                "ADD CONSTRAINT fguard_pid_nn NOT NULL provider_id NOT VALID"
            )
            await guard_conn.execute(
                f"CREATE INDEX ON {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                "(provider_system, provider_id, location_id)"
            )
            assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) is None

        if await guard_conn.fetchval("SELECT EXISTS(SELECT 1 FROM pg_collation WHERE collprovider = 'i')"):
            await _create_valid_guard_schema(guard_conn, qschema)
            await guard_conn.execute(
                f"CREATE COLLATION {qschema}.ci_coll (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"
            )
            await guard_conn.execute(
                f"ALTER TABLE {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                f"ALTER COLUMN provider_system TYPE text COLLATE {qschema}.ci_coll"
            )
            await guard_conn.execute(
                f"ALTER TABLE {qschema}.provider_location_binding "
                f"ALTER COLUMN provider_system TYPE text COLLATE {qschema}.ci_coll"
            )
            assert await factored_parallel._resolve_eligible_schema(guard_conn, qschema) is None
    finally:
        await guard_conn.execute(f"DROP SCHEMA IF EXISTS {qschema} CASCADE")
        await guard_conn.close()


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_isolation_cap_and_missing_stats_guards(monkeypatch):
    """READ COMMITTED, read-only, shard cap, and multi-system missing stats decline without mutating hasher."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    hasher_cls = factored_membership._native_slice_hasher_cls()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        ns = f'"{fx.cand_schema}"'
        with phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)):
            rc_hasher = hasher_cls()
            async with phases.phased_transaction(conn, isolation="read_committed"):
                assert await factored_parallel.has_streamed_factored_checked_parallel(conn, ns, rc_hasher) is False
            assert rc_hasher.factored_binding_check_totals() == (0, 0, 0)

            ro_hasher = hasher_cls()
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await conn.execute("SET TRANSACTION READ ONLY")
                assert await factored_parallel.has_streamed_factored_checked_parallel(conn, ns, ro_hasher) is False
            assert ro_hasher.factored_binding_check_totals() == (0, 0, 0)

            cap_hasher = hasher_cls()
            monkeypatch.setattr(factored_parallel, "_MAX_FACTORED_SHARDS", 2)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                assert await factored_parallel.has_streamed_factored_checked_parallel(conn, ns, cap_hasher) is False
            assert cap_hasher.factored_binding_check_totals() == (0, 0, 0)
            monkeypatch.undo()

            await conn.execute(
                f"CREATE TABLE {ns}._tmp_ms (LIKE {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} INCLUDING ALL)"
            )
            await conn.execute(
                f"INSERT INTO {ns}._tmp_ms SELECT * FROM {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}"
            )
            await conn.execute(f"DROP TABLE {ns}.{factored_membership.FACTORED_MEMBERSHIP_TABLE}")
            await conn.execute(f"ALTER TABLE {ns}._tmp_ms RENAME TO {factored_membership.FACTORED_MEMBERSHIP_TABLE}")
            nostats_hasher = hasher_cls()
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                assert await factored_parallel.has_streamed_factored_checked_parallel(conn, ns, nostats_hasher) is False
            assert nostats_hasher.factored_binding_check_totals() == (0, 0, 0)


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_pool_proxy_coordinator():
    """PoolConnectionProxy coordinator drives phased parallel factored streaming cleanly."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    hasher_cls = factored_membership._native_slice_hasher_cls()
    async with _factored_stream_fixture(dsn) as (_conn, fx):
        ns = f'"{fx.cand_schema}"'
        coord_pool = await asyncpg.create_pool(dsn, min_size=1, max_size=1)
        try:
            proxy_hasher = hasher_cls()
            with phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)):
                async with (
                    coord_pool.acquire() as proxy_conn,
                    phases.phased_transaction(proxy_conn, isolation="repeatable_read"),
                ):
                    used = await factored_parallel.has_streamed_factored_checked_parallel(proxy_conn, ns, proxy_hasher)
            assert used is True
            assert proxy_hasher.factored_binding_check_totals()[0] > 0
        finally:
            await coord_pool.close()


@pytest.mark.asyncio
async def test_factored_parallel_checked_stream_queued_ddl_nowait(monkeypatch):
    """Queued ACCESS EXCLUSIVE on a third connection fails workers promptly via NOWAIT without deadlocking."""
    if not factored_parallel.can_stream_factored_checked_parallel(factored_membership._native_slice_hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks sharded factored office methods")
    dsn = _registry_test_dsn()
    hasher_cls = factored_membership._native_slice_hasher_cls()
    async with _factored_stream_fixture(dsn) as (conn, fx):
        ns = f'"{fx.cand_schema}"'
        blocker = await asyncpg.connect(dsn)
        blocker_tasks: list[asyncio.Task[object]] = []
        orig_stream_dict = factored_parallel._stream_set_dict_via_pool

        async def _queue_exclusive_then_stream(pool, qschema, snap, hasher):
            await blocker.execute("BEGIN")
            blocker_tasks.append(
                asyncio.create_task(
                    blocker.execute(
                        f"LOCK TABLE ONLY {qschema}.{factored_membership.FACTORED_MEMBERSHIP_TABLE} "
                        "IN ACCESS EXCLUSIVE MODE"
                    )
                )
            )
            await asyncio.sleep(0.1)
            return await orig_stream_dict(pool, qschema, snap, hasher)

        try:
            monkeypatch.setattr(factored_parallel, "_stream_set_dict_via_pool", _queue_exclusive_then_stream)
            with (
                phases.network_worker_pool_factory(_factored_pool_factory(dsn, max_cap=6)),
                pytest.raises(asyncpg.LockNotAvailableError),
            ):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    await asyncio.wait_for(
                        factored_parallel.has_streamed_factored_checked_parallel(conn, ns, hasher_cls()),
                        timeout=5.0,
                    )
        finally:
            for blocker_task in blocker_tasks:
                if not blocker_task.done():
                    blocker_task.cancel()
                await asyncio.gather(blocker_task, return_exceptions=True)
            if not blocker.is_closed():
                await blocker.close()
