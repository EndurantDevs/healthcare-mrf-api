# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exact compact memberships, immutable reuse and bounded preparation."""

import asyncio
import hashlib
import os
import struct
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_membership_slices as slices
from process.network_address_projection import NetworkAddressProjectionError, PinnedAddressSource
from process.network_membership_copy import MembershipCopyTarget
from process.network_membership_slices import (
    AffectedMembershipBuckets,
    NetworkMembershipSliceError,
    PinnedMembershipSlices,
    prepare_network_membership_slices,
)


def _pure_slice_inputs():
    candidate = UUID(int=2)
    target = MembershipCopyTarget(
        str(UUID(int=10)), str(UUID(int=11)), str(UUID(int=12)), str(candidate), "network_candidate_" + candidate.hex
    )
    previous_id = UUID(int=1)
    previous = PinnedMembershipSlices(str(previous_id), "network_candidate_" + previous_id.hex)
    affected = AffectedMembershipBuckets(target.schema_name, "affected_buckets")
    source = PinnedAddressSource("retained_source", "addresses", "address-generation")
    return target, previous, affected, source


@pytest.mark.parametrize(
    "changes",
    [
        {"candidate_id": "invalid"},
        {"candidate_id": UUID(int=1)},
        {"candidate_id": str(UUID(int=0))},
        {"schema_name": "other_candidate"},
        {"slice_contract_version": True},
        {"slice_contract_version": 2},
    ],
)
def test_pure_slice_pin_requires_exact_candidate_relation_and_contract(changes):
    _, previous, _, _ = _pure_slice_inputs()
    with pytest.raises(NetworkMembershipSliceError, match="Pinned slice identity or contract"):
        replace(previous, **changes)


@pytest.mark.parametrize("changes", [{"schema_name": "bad.schema"}, {"table_name": "bad.table"}, {"table_name": 1}])
def test_pure_affected_pin_requires_qualified_identifiers(changes):
    with pytest.raises(ValueError):
        AffectedMembershipBuckets(**({"schema_name": "candidate", "table_name": "affected"} | changes))


@pytest.mark.parametrize("kind", ["previous", "affected"])
@pytest.mark.parametrize("invalid", [False, True])
async def test_pure_named_slice_inputs_validate_data_without_extra_locks(kind, invalid):
    target, previous, affected, _ = _pure_slice_inputs()
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=invalid), execute=AsyncMock())

    async def read():
        if kind == "previous":
            return await slices._pin_previous(connection, previous, target)
        return await slices._pin_affected(connection, affected, target, previous)

    if invalid:
        with pytest.raises(NetworkMembershipSliceError, match="invalid"):
            await read()
    else:
        relation = await read()
        assert relation == (
            '"' + previous.schema_name + '".network_slice_ref'
            if kind == "previous"
            else '"' + affected.schema_name + '"."' + affected.table_name + '"'
        )
    assert connection.fetchval.await_count == 1
    connection.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["self", "foreign_affected", "no_previous", "untyped_previous", "untyped_affected"])
async def test_pure_slice_reuse_requires_distinct_history_and_owned_change_set(fault):
    target, previous, affected, _ = _pure_slice_inputs()
    connection = SimpleNamespace(fetchval=AsyncMock(), execute=AsyncMock())
    with pytest.raises(NetworkMembershipSliceError, match="different immutable candidate|owned relation"):
        if fault in {"self", "untyped_previous"}:
            prior = PinnedMembershipSlices(target.candidate_id, target.schema_name) if fault == "self" else {}
            await slices._pin_previous(connection, prior, target)
        else:
            selected = replace(affected, schema_name=previous.schema_name) if fault == "foreign_affected" else affected
            await slices._pin_affected(
                connection,
                {} if fault == "untyped_affected" else selected,
                target,
                None if fault == "no_previous" else previous,
            )
    connection.fetchval.assert_not_awaited()
    connection.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["target", "source", "same_schema"])
async def test_pure_slice_preparation_refuses_untrusted_or_self_address_source(fault):
    target, _, _, source = _pure_slice_inputs()
    connection = SimpleNamespace(is_in_transaction=lambda: True, transaction=AsyncMock())
    if fault == "same_schema":
        source = replace(source, schema_name=target.schema_name)
    with pytest.raises(NetworkMembershipSliceError, match="Trusted candidate|outside the slice candidate"):
        await prepare_network_membership_slices(
            connection, {} if fault == "target" else target, {} if fault == "source" else source
        )
    connection.transaction.assert_not_called()


@pytest.mark.asyncio
async def test_pure_slice_addresses_require_indexed_exact_binding_before_materializing():
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=False), execute=AsyncMock())
    with pytest.raises(NetworkMembershipSliceError, match="native location primary key"):
        await slices._matched_facts(connection, '"candidate"', '"source".addresses', '"work"', {}, None)
    connection.execute.assert_not_awaited()
    with pytest.raises(NetworkMembershipSliceError, match="Compact office source differs"):
        target, _, _, source = _pure_slice_inputs()
        await slices._office_relation(connection, target, source, {})


def _bucket(key):
    return hashlib.sha256(key.encode()).digest()[0] & 63


def _digest(keys):
    digest = hashlib.sha256(b"network-office-slice-v1\0")
    for key in sorted(keys, key=lambda value: value.encode()):
        encoded = key.encode()
        digest.update(struct.pack("!i", len(encoded)) + encoded)
    return digest.hexdigest()


class _CopyObserver:
    def __init__(self, connection):
        self.connection = connection
        self.cursor_requests = []
        self.ref_page_rows = []
        self.edge_copy_queries = []

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def cursor(self, query, **kwargs):
        self.cursor_requests.append((query, kwargs))
        return self.connection.cursor(query, **kwargs)

    async def copy_records_to_table(self, table_name, **kwargs):
        self.ref_page_rows.append(len(kwargs["records"]))
        return await self.connection.copy_records_to_table(table_name, **kwargs)

    async def copy_from_query(self, query, *arguments, **kwargs):
        self.edge_copy_queries.append(query)
        return await self.connection.copy_from_query(query, *arguments, **kwargs)


@pytest.fixture
async def slice_db():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    source_schema = "network_slice_test_" + uuid4().hex
    schemas = [source_schema]
    db = SimpleNamespace(
        connection=connection,
        source_schema=source_schema,
        schemas=schemas,
        source=PinnedAddressSource(source_schema, "retained_addresses", "address-edition-a"),
        keys=["office-a", "office-b", "office-c", "office-d"],
        location_ids=[uuid4() for _ in range(4)],
    )
    try:
        await connection.execute(f'CREATE SCHEMA "{source_schema}"')
        await connection.execute(f"""CREATE TABLE "{source_schema}".network_membership_candidate(
            candidate_id uuid PRIMARY KEY,dataset_id uuid,schema_id uuid,producer_id uuid,schema_name text,
            state text,source_generations jsonb,expected_rows bigint,accepted_rows bigint)
        """)
        await connection.execute(f"""CREATE TABLE "{source_schema}".retained_addresses(
            location_key varchar(64) PRIMARY KEY,entity_type text NOT NULL,entity_id text NOT NULL,postal_address text)
        """)
        await connection.copy_records_to_table(
            "retained_addresses",
            schema_name=source_schema,
            records=[
                (key, "npi", provider, "synthetic address")
                for key, provider in zip(db.keys, ["provider-a", "provider-a", "provider-b", "provider-c"], strict=True)
            ],
        )
        yield db
    finally:
        try:
            for schema in reversed(schemas):
                await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                assert await connection.fetchval("SELECT to_regnamespace($1)", schema) is None
        finally:
            await connection.close()


async def _candidate(db, pairs):
    candidate_id = uuid4()
    copy_target = MembershipCopyTarget(
        *[str(uuid4()) for _ in range(3)], str(candidate_id), "network_candidate_" + candidate_id.hex
    )
    db.schemas.append(copy_target.schema_name)
    await db.connection.execute(f'CREATE SCHEMA "{copy_target.schema_name}"')
    await db.connection.execute(f"""CREATE TABLE "{copy_target.schema_name}".network_membership(
        network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,
        location_id uuid NOT NULL,evidence_id text NOT NULL)
    """)
    await db.connection.execute(f"""CREATE TABLE "{copy_target.schema_name}".provider_location_binding(
        provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,
        location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,
        UNIQUE(provider_system,provider_id,location_id))
    """)
    providers = ["provider-a", "provider-a", "provider-b", "provider-c"]
    await db.connection.copy_records_to_table(
        "provider_location_binding",
        schema_name=copy_target.schema_name,
        records=[
            ("npi", provider, location_id, key, "npi", provider)
            for key, location_id, provider in zip(db.keys, db.location_ids, providers, strict=True)
        ],
    )
    await db.connection.copy_records_to_table(
        "network_membership",
        schema_name=copy_target.schema_name,
        records=[
            (network_id, "npi", providers[office], db.location_ids[office], f"evidence-{index}")
            for index, (network_id, office) in enumerate(pairs)
        ],
    )
    await db.connection.execute(
        f"INSERT INTO \"{db.source_schema}\".network_membership_candidate VALUES($1,$2,$3,$4,$5,'sealed',"
        "jsonb_build_object('unified_address',$6::text),$7,$7)",
        candidate_id,
        *[UUID(getattr(copy_target, name)) for name in ("dataset_id", "schema_id", "producer_id")],
        copy_target.schema_name,
        db.source.generation_id,
        len(pairs),
    )
    return copy_target


async def _prepare(db, target, **kwargs):
    return await prepare_network_membership_slices(
        db.connection, target, db.source, control_schema=db.source_schema, **kwargs
    )


async def _refs(db, target):
    rows = await db.connection.fetch(
        f'SELECT * FROM "{target.schema_name}".network_slice_ref ORDER BY network_id,office_bucket'
    )
    return {(entry["network_id"], entry["office_bucket"]): dict(entry) for entry in rows}


def _pin(target, receipt):
    return PinnedMembershipSlices(target.candidate_id, target.schema_name)


@pytest.mark.asyncio
async def test_exact_sites_digest_indexes_and_no_address_clone(slice_db):
    db = slice_db
    copy_target = await _candidate(db, [(42, 0), (7, 0), (42, 0), (88, 2)])
    before = await db.connection.fetch(f'SELECT * FROM "{db.source_schema}".retained_addresses ORDER BY location_key')
    address_oid = await db.connection.fetchval("SELECT to_regclass($1)::oid", db.source_schema + ".retained_addresses")
    async with db.connection.transaction():
        receipt = await _prepare(db, copy_target)
    refs = await _refs(db, copy_target)
    assert (receipt.membership_rows, receipt.distinct_memberships, receipt.matched_locations) == (4, 3, 2)
    assert (receipt.total_slices, receipt.changed_slices, receipt.reused_slices, receipt.copied_edge_rows) == (
        3,
        3,
        0,
        3,
    )
    for network_id, office in [(42, 0), (7, 0), (88, 2)]:
        entry = refs[(network_id, _bucket(db.keys[office]))]
        assert entry["content_sha256"] == _digest([db.keys[office]])
        assert entry["artifact_candidate_id"] == UUID(copy_target.candidate_id) and entry["row_count"] == 1
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", copy_target.schema_name + ".entity_address_unified")
        is None
    )
    assert (
        await db.connection.fetch(f'SELECT * FROM "{db.source_schema}".retained_addresses ORDER BY location_key')
        == before
    )
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)::oid", db.source_schema + ".retained_addresses")
        == address_oid
    )
    indexes = await db.connection.fetch("SELECT indexdef FROM pg_indexes WHERE schemaname=$1", copy_target.schema_name)
    assert any("(location_key, slice_id)" in entry["indexdef"] for entry in indexes)
    assert any("(slice_id, artifact_candidate_id) INCLUDE (network_id)" in entry["indexdef"] for entry in indexes)


@pytest.mark.asyncio
async def test_reuse_add_remove_move_and_empty_bucket(slice_db):
    db = slice_db
    first = await _candidate(db, [(42, 0), (7, 0), (88, 2)])
    async with db.connection.transaction():
        first_receipt = await _prepare(db, first)
    original_refs = await _refs(db, first)
    original_edges = await db.connection.fetch(
        f'SELECT * FROM "{first.schema_name}".network_office_edge ORDER BY slice_id,location_key'
    )
    second = await _candidate(db, [(42, 0), (7, 1), (99, 3)])
    async with db.connection.transaction():
        second_receipt = await _prepare(db, second, previous=_pin(first, first_receipt))
    current_refs = await _refs(db, second)
    unchanged = (42, _bucket(db.keys[0]))
    assert current_refs[unchanged] == original_refs[unchanged]
    assert (88, _bucket(db.keys[2])) not in current_refs
    assert (second_receipt.reused_slices, second_receipt.changed_slices, second_receipt.copied_edge_rows) == (1, 2, 2)
    assert (
        await db.connection.fetch(
            f'SELECT * FROM "{first.schema_name}".network_office_edge ORDER BY slice_id,location_key'
        )
        == original_edges
    )
    assert first_receipt.edge_heap.schema_name == first.schema_name
    assert first_receipt.edge_heap.table_name == "network_office_edge"
    third = await _candidate(db, [(42, 0), (7, 1), (99, 3)])
    async with db.connection.transaction():
        third_receipt = await _prepare(db, third, previous=_pin(second, second_receipt))
    assert await _refs(db, third) == current_refs
    assert (third_receipt.changed_slices, third_receipt.copied_edge_rows, third_receipt.reused_slices) == (0, 0, 3)
    empty = await _candidate(db, [])
    async with db.connection.transaction():
        empty_receipt = await _prepare(db, empty, previous=_pin(third, third_receipt))
    assert (empty_receipt.total_slices, empty_receipt.removed_slices, empty_receipt.copied_edge_rows) == (0, 3, 0)


async def _assert_independent_edge_collation_and_indexes(db, schema_name):
    """Verify independent v2 office dict matches the address collation and expected indexes."""
    dict_collation = await db.connection.fetchval(
        "SELECT attcollation FROM pg_attribute "
        "WHERE attrelid=to_regclass($1) AND attname='location_key' AND NOT attisdropped",
        f'"{schema_name}".network_office_dict',
    )
    address_collation = await db.connection.fetchval(
        "SELECT attcollation FROM pg_attribute "
        "WHERE attrelid=to_regclass($1) AND attname='location_key' AND NOT attisdropped",
        f'"{db.source.schema_name}"."{db.source.table_name}"',
    )
    assert dict_collation == address_collation
    index_rows = await db.connection.fetch(
        "SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename='network_office_dict'",
        schema_name,
    )
    assert {index_row["indexname"] for index_row in index_rows} == {
        "network_office_dict_pkey",
        "network_office_dict_location_idx",
    }


@pytest.mark.asyncio
async def test_independent_copy_restarts_and_keeps_only_local_edges(slice_db):
    """Independent candidates reject prior slices, recover from interruption, and keep local edges."""
    from process.network_compact_preparation import _previous_slices

    db = slice_db
    pairs = [(42, 0), (42, 1), (88, 2)]
    first = await _candidate(db, pairs)
    async with db.connection.transaction():
        first_receipt = await _prepare(db, first)
    next_target = await _candidate(db, pairs)
    generation_by_source = {"unified_address": db.source.generation_id, "network_storage": "independent-v1"}
    await db.connection.execute(
        f'UPDATE "{db.source_schema}".network_membership_candidate '
        "SET source_generations = jsonb_build_object('unified_address',$2::text,'network_storage',$3::text) "
        "WHERE candidate_id=$1",
        UUID(next_target.candidate_id),
        generation_by_source["unified_address"],
        generation_by_source["network_storage"],
    )
    previous = await _previous_slices(
        db.connection, {"source_generations": generation_by_source, "expected_head": 1}, db.source_schema
    )
    assert previous is None
    with pytest.raises(NetworkMembershipSliceError, match="require all facts in the candidate"):
        async with db.connection.transaction():
            await _prepare(db, next_target, previous=_pin(first, first_receipt))
    with pytest.raises(RuntimeError, match="interrupted independent build"):
        async with db.connection.transaction():
            await _prepare(db, next_target, previous=previous)
            raise RuntimeError("interrupted independent build")
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", next_target.schema_name + ".network_office_dict") is None
    )
    async with db.connection.transaction():
        receipt = await _prepare(db, next_target, previous=previous)
    assert receipt.slice_contract_version == 2
    assert (receipt.reused_slices, receipt.copied_edge_rows) == (0, len(pairs))
    assert (
        await db.connection.fetchval("SELECT to_regclass($1)", next_target.schema_name + ".network_office_edge") is None
    )
    assert {ref["artifact_candidate_id"] for ref in (await _refs(db, next_target)).values()} == {
        UUID(next_target.candidate_id)
    }
    old_schema = slices._identifier(first.schema_name)
    await db.connection.execute(
        f"DROP TABLE {old_schema}.network_slice_ref,{old_schema}.network_office_edge,"
        f"{old_schema}.network_membership,{old_schema}.provider_location_binding"
    )
    await db.connection.execute(f"DROP SCHEMA {old_schema}")
    edge_rows = await db.connection.fetch(
        f'SELECT r.network_id,d.location_key FROM "{next_target.schema_name}".network_slice_ref r '
        "CROSS JOIN LATERAL unnest(r.office_ids) AS o(office_id) "
        f'JOIN "{next_target.schema_name}".network_office_dict d ON d.office_id=o.office_id'
    )
    assert {(edge["network_id"], edge["location_key"]) for edge in edge_rows} == {
        (network, db.keys[office]) for network, office in pairs
    }
    await _assert_independent_edge_collation_and_indexes(db, next_target.schema_name)


@pytest.mark.asyncio
async def test_selective_buckets_retain_exact_unexamined_refs(slice_db):
    db = slice_db
    first = await _candidate(db, [(42, 0), (88, 2)])
    async with db.connection.transaction():
        first_receipt = await _prepare(db, first)
    prior = await _refs(db, first)
    second = await _candidate(db, [(42, 0), (99, 3)])
    await db.connection.execute(
        f'CREATE TABLE "{second.schema_name}".changed(network_id integer,office_bucket integer)'
    )
    await db.connection.copy_records_to_table(
        "changed",
        schema_name=second.schema_name,
        records=[
            (88, _bucket(db.keys[2])),
            (99, _bucket(db.keys[3])),
        ],
    )
    affected = AffectedMembershipBuckets(
        second.schema_name,
        "changed",
    )
    async with db.connection.transaction():
        receipt = await _prepare(db, second, previous=_pin(first, first_receipt), affected_buckets=affected)
    refs = await _refs(db, second)
    assert refs[(42, _bucket(db.keys[0]))] == prior[(42, _bucket(db.keys[0]))]
    assert (receipt.reused_slices, receipt.changed_slices, receipt.removed_slices, receipt.copied_edge_rows) == (
        1,
        1,
        1,
        1,
    )
    assert (receipt.membership_rows, receipt.distinct_memberships, receipt.matched_locations) == (2, 2, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["wrong_entity", "missing_site", "invalid_network", "accounting"])
async def test_validation_failure_rolls_back_only_local_preparation(slice_db, damage):
    db = slice_db
    target = await _candidate(db, [(42, 0)])
    if damage in {"wrong_entity", "missing_site"}:
        value = (
            "entity_id='different-provider'"
            if damage == "wrong_entity"
            else "location_id='00000000-0000-0000-0000-000000000001'"
        )
        await db.connection.execute(
            f'UPDATE "{target.schema_name}".provider_location_binding SET {value} WHERE location_id=$1',
            db.location_ids[0],
        )
    elif damage == "invalid_network":
        await db.connection.execute(f'UPDATE "{target.schema_name}".network_membership SET network_id=0')
    else:
        await db.connection.execute(f'UPDATE "{db.source_schema}".network_membership_candidate SET accepted_rows=2')
    async with db.connection.transaction():
        with pytest.raises(NetworkMembershipSliceError):
            await _prepare(db, target)
        assert await db.connection.fetchval("SELECT to_regclass($1)", target.schema_name + ".network_slice_ref") is None
        assert await db.connection.fetchval("SELECT 1") == 1
    assert await db.connection.fetchval(f'SELECT count(*) FROM "{target.schema_name}".network_membership') == 1


async def test_requires_transaction_and_logical_generation(slice_db):
    db = slice_db
    first = await _candidate(db, [(42, 0)])
    with pytest.raises(NetworkMembershipSliceError, match="caller-owned"):
        await _prepare(db, first)
    async with db.connection.transaction():
        with pytest.raises(NetworkAddressProjectionError, match="generation mismatch"):
            await prepare_network_membership_slices(
                db.connection, first, replace(db.source, generation_id="different"), control_schema=db.source_schema
            )
        receipt = await _prepare(db, first)
    second = await _candidate(db, [(42, 0)])
    schema = '"' + first.schema_name + '"'
    await db.connection.execute(f"ALTER TABLE {schema}.network_slice_ref RENAME TO previous_slice_refs")
    await db.connection.execute(
        f"CREATE TABLE {schema}.network_slice_ref (LIKE {schema}.previous_slice_refs INCLUDING ALL)"
    )
    await db.connection.execute(f"INSERT INTO {schema}.network_slice_ref SELECT * FROM {schema}.previous_slice_refs")
    await db.connection.execute(f"DROP TABLE {schema}.previous_slice_refs")
    async with db.connection.transaction():
        successor = await _prepare(db, second, previous=_pin(first, receipt))
    assert successor.reused_slices == 1 and successor.copied_edge_rows == 0


@pytest.mark.asyncio
async def test_bounded_pages_and_statement_count_is_not_per_slice(slice_db, monkeypatch):
    import process.network_membership_slices as slices

    db = slice_db
    monkeypatch.setattr(slices, "_BATCH_ROWS", 7)
    monkeypatch.setattr(slices, "_METADATA_BATCH_ROWS", 11)
    pairs = [(network_id, office) for network_id in range(1, 37) for office in range(4)]
    copy_target = await _candidate(db, pairs)
    queries = []
    db.connection.add_query_logger(queries.append)
    db.connection = _CopyObserver(db.connection)
    async with db.connection.transaction():
        receipt = await _prepare(db, copy_target)
        await asyncio.sleep(0)
    assert receipt.copied_edge_rows == 144 and receipt.total_slices == len(
        {(network_id, _bucket(db.keys[office])) for network_id, office in pairs}
    )
    assert len(db.connection.cursor_requests) == 1
    assert db.connection.cursor_requests[0][1] == {"prefetch": 7}
    assert max(db.connection.ref_page_rows) <= 11
    assert len(db.connection.edge_copy_queries) == 21
    assert not any("SELECT convert_to(location_key" in query.query for query in queries)
    print(
        {
            "slice_count": receipt.total_slices,
            "edge_rows": receipt.copied_edge_rows,
            "digest_statements": len(db.connection.cursor_requests),
            "metadata_copy_pages": len(db.connection.ref_page_rows),
            "edge_copy_batches": len(db.connection.edge_copy_queries),
            "logged_statements": len(queries),
            "copy_row_bound": slices._BATCH_ROWS,
        }
    )


@pytest.mark.asyncio
async def test_digest_uses_utf8_byte_lengths_and_c_order(slice_db):
    db = slice_db
    first = "office-α"
    second = next(f"office-é-{index}" for index in range(1000) if _bucket(f"office-é-{index}") == _bucket(first))
    db.keys[0], db.keys[1] = first, second
    await db.connection.execute(
        f'UPDATE "{db.source_schema}".retained_addresses SET location_key=$1 WHERE location_key=$2', first, "office-a"
    )
    await db.connection.execute(
        f'UPDATE "{db.source_schema}".retained_addresses SET location_key=$1 WHERE location_key=$2', second, "office-b"
    )
    target = await _candidate(db, [(42, 1), (42, 0), (42, 0)])
    async with db.connection.transaction():
        receipt = await _prepare(db, target)
    refs = await _refs(db, target)
    assert receipt.total_slices == 1 and refs[(42, _bucket(first))]["row_count"] == 2
    assert refs[(42, _bucket(first))]["content_sha256"] == _digest([first, second])


@pytest.mark.asyncio
async def test_copy_failure_can_resume_same_candidate(slice_db, monkeypatch):
    import process.network_bootstrap_sources as bootstrap

    db = slice_db
    target = await _candidate(db, [(42, 0), (7, 1)])
    original_copy = bootstrap._copy_native_batch

    async def fail_after_copy(*arguments, **kwargs):
        await original_copy(*arguments, **kwargs)
        raise bootstrap.NetworkBootstrapSourceError("synthetic copy failure")

    async with db.connection.transaction():
        with monkeypatch.context() as patch:
            patch.setattr(bootstrap, "_copy_native_batch", fail_after_copy)
            with pytest.raises(NetworkMembershipSliceError, match="synthetic copy failure"):
                await _prepare(db, target)
        for name in ("network_slice_ref", "network_office_edge"):
            assert await db.connection.fetchval("SELECT to_regclass($1)", target.schema_name + "." + name) is None
        receipt = await _prepare(db, target)
    assert receipt.copied_edge_rows == 2


def _parallel_v2_pool_factory(dsn: str, *, max_cap: int = 6):
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _factory(*, max_workers: int):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=min(max_workers, max_cap))
        try:
            yield pool
        finally:
            await pool.close()

    return _factory


def _require_parallel_v2_wheel() -> None:
    from process import network_factored_membership as factored_membership
    from process import network_factored_slice_parallel as slice_parallel

    hasher_cls = factored_membership._native_slice_hasher_cls()
    if hasher_cls is None or not slice_parallel.can_compile_v2_slices_parallel(hasher_cls()):
        pytest.skip("Installed ptg2_address_canon wheel lacks concurrent raw v2 bucket compiler")


async def _seed_multi_bucket_v2_candidate(conn: asyncpg.Connection, control: str, *, office_count: int = 160):
    from tests.test_network_factored_stage6_postgres import (
        _create_factored_test_env,
        _loc_key,
        _seed_factored_candidate,
    )

    network_ids = tuple(range(10, 10 + 18))
    address_source = await _create_factored_test_env(conn, control, network_ids)
    office_entries = []
    address_records = []
    seen_locations = set()
    for idx in range(office_count):
        base_idx = idx % (office_count - 15)
        lkey = _loc_key(f"v2-par-office-{base_idx}")
        prov_id = f"{1000000000 + base_idx}"
        loc_id = uuid4()
        assigned_networks = list(network_ids[idx % 5 : idx % 5 + 3 + (idx % 6)])
        if idx % 7 == 0:
            assigned_networks = [network_ids[0], network_ids[-1]]
        mult = 2 if idx % 11 == 0 else 1
        office_entries.append(("npi", prov_id, loc_id, assigned_networks, len(assigned_networks) * mult, lkey))
        if idx % 13 == 0:
            extra_networks = [network_ids[1], network_ids[4], network_ids[9]]
            office_entries.append(("npi", prov_id, loc_id, extra_networks, len(extra_networks), lkey))
        if lkey not in seen_locations:
            seen_locations.add(lkey)
            address_records.append((lkey, "npi", prov_id, "synthetic address"))
    await conn.copy_records_to_table(
        "retained_addresses",
        schema_name=control,
        columns=("location_key", "entity_type", "entity_id", "postal_address"),
        records=address_records,
    )
    copy_target, sealed, _ret = await _seed_factored_candidate(conn, control, address_source, office_entries)
    return address_source, copy_target, dict(sealed)


async def _fetch_v2_slice_snapshot(conn: asyncpg.Connection, schema_name: str):
    dict_rows = await conn.fetch(
        f'SELECT office_id, location_key, network_ids FROM "{schema_name}".network_office_dict ORDER BY office_id'
    )
    ref_rows = await conn.fetch(
        f"SELECT network_id, office_bucket, artifact_candidate_id, slice_id, row_count, content_sha256, office_ids "
        f'FROM "{schema_name}".network_slice_ref ORDER BY network_id, office_bucket'
    )
    return (
        [(int(entry["office_id"]), str(entry["location_key"]), list(entry["network_ids"])) for entry in dict_rows],
        [
            (
                int(entry["network_id"]),
                int(entry["office_bucket"]),
                str(entry["artifact_candidate_id"]),
                str(entry["slice_id"]),
                int(entry["row_count"]),
                str(entry["content_sha256"]),
                list(entry["office_ids"]),
            )
            for entry in ref_rows
        ],
    )


def _receipt_parity_tuple(receipt):
    return (
        receipt.slice_contract_version,
        receipt.membership_rows,
        receipt.distinct_memberships,
        receipt.matched_locations,
        receipt.total_slices,
        receipt.reused_slices,
        receipt.changed_slices,
        receipt.removed_slices,
        receipt.copied_edge_rows,
    )


async def _assert_parallel_v2_matches_serial(conn: asyncpg.Connection, parallel_bundle, serial_bundle) -> None:
    from process.network_compact_layout import (
        CompactAddressRelation,
        CompactEdgeArtifact,
        CompactNetworkLayout,
        bind_compact_slice_contract,
    )
    from process.network_compact_readiness import compact_index_digest
    from process.network_compact_slice_validation import verify_compact_slice_contents

    control_par, target_par, candidate_par, receipt_par = parallel_bundle
    _control_ser, target_ser, candidate_ser, receipt_ser = serial_bundle
    par_dict, par_refs = await _fetch_v2_slice_snapshot(conn, target_par.schema_name)
    ser_dict, ser_refs = await _fetch_v2_slice_snapshot(conn, target_ser.schema_name)
    assert par_dict == ser_dict
    assert [(ref[0], ref[1], ref[4], ref[5], ref[6]) for ref in par_refs] == [
        (ref[0], ref[1], ref[4], ref[5], ref[6]) for ref in ser_refs
    ]
    assert _receipt_parity_tuple(receipt_par) == _receipt_parity_tuple(receipt_ser)
    async with conn.transaction():
        layout_par = bind_compact_slice_contract(
            CompactNetworkLayout(
                CompactAddressRelation(target_par.schema_name, "network_slice_ref"),
                CompactAddressRelation(control_par, "retained_addresses"),
                (CompactEdgeArtifact(target_par.candidate_id, target_par.schema_name),),
            ),
            2,
            has_dict_network_ids=True,
        )
        await verify_compact_slice_contents(conn, target_par, layout_par)
        par_digest = await compact_index_digest(conn, target_par.schema_name, candidate=candidate_par, slice_version=2)
        ser_digest = await compact_index_digest(conn, target_ser.schema_name, candidate=candidate_ser, slice_version=2)
        assert len(par_digest) == 64 and len(ser_digest) == 64
        idx_sql = (
            "SELECT tablename, indexname, replace(indexdef, $1, '<schema>') AS normalized "
            "FROM pg_indexes WHERE schemaname=$1 ORDER BY tablename, indexname"
        )
        assert [tuple(entry) for entry in await conn.fetch(idx_sql, target_par.schema_name)] == [
            tuple(entry) for entry in await conn.fetch(idx_sql, target_ser.schema_name)
        ]


async def _probe_held_coordinator_locks(probe_conn: asyncpg.Connection, control_schema: str, copy_target) -> None:
    async with probe_conn.transaction():
        with pytest.raises(asyncpg.LockNotAvailableError):
            await probe_conn.execute(
                f'SELECT 1 FROM "{control_schema}".network_membership_candidate WHERE candidate_id=$1 FOR UPDATE NOWAIT',
                copy_target.candidate_id,
            )
    for table_name in ("network_office_membership", "network_set_dict", "provider_location_binding"):
        async with probe_conn.transaction():
            with pytest.raises(asyncpg.LockNotAvailableError):
                await probe_conn.execute(
                    f'LOCK TABLE "{copy_target.schema_name}".{table_name} IN EXCLUSIVE MODE NOWAIT'
                )


async def _run_parallel_v2_lock_probe(conn, probe_conn, dsn, parallel_inputs, *, caplog, monkeypatch):
    import logging

    from process import network_compact_preparation as compact_preparation
    from process import network_factored_slice_parallel as slice_parallel
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources

    control_par, addr_par, target_par, candidate_par = parallel_inputs
    lock_probe_marks: list[bool] = []
    freeze_flags: list[bool] = []
    orig_copy = slice_parallel._copy_one_raw_table

    async def _check_locks_during_copy(worker_conn, schema_name, table_name, columns, chunks, **kwargs):
        freeze_flags.append(bool(kwargs.get("should_freeze")))
        if not lock_probe_marks and table_name == "network_office_dict":
            lock_probe_marks.append(True)
            await _probe_held_coordinator_locks(probe_conn, control_par, target_par)
        return await orig_copy(worker_conn, schema_name, table_name, columns, chunks, **kwargs)

    caplog.clear()
    rollback_guards: list[slice_parallel.SliceTableRollbackGuard] = []
    with (
        caplog.at_level(logging.INFO),
        monkeypatch.context() as patch,
        phases.network_worker_pool_factory(_parallel_v2_pool_factory(dsn, max_cap=6)),
    ):
        patch.setattr(slice_parallel, "_copy_one_raw_table", _check_locks_during_copy)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            _rep_par, receipt_par = await compact_preparation._validated_slices(
                conn,
                target_par,
                addr_par,
                candidate_par,
                control_par,
                CompactOfficeSources(addr_par),
                rollback_guards=rollback_guards,
            )
    assert lock_probe_marks == [True]
    assert freeze_flags and all(freeze_flags)
    assert len(rollback_guards) == 1
    assert any("label='slice_v2_parallel_copy'" in msg for msg in caplog.messages)
    assert not any("label='slice_v2_compile_wait'" in msg for msg in caplog.messages)
    return receipt_par, rollback_guards[0]


@pytest.mark.asyncio
async def test_parallel_v2_slices_match_serial_and_hold_locks_continuously(caplog, monkeypatch):
    """Parallel Stage 7A matches serial dict/ref bit-for-bit while holding candidate and input locks."""
    from process import network_compact_preparation as compact_preparation
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    probe_conn = await asyncpg.connect(dsn)
    control_par = f"v2par_ctl_{uuid4().hex[:10]}"
    control_ser = f"v2ser_ctl_{uuid4().hex[:10]}"
    created_schemas = [control_par, control_ser]
    try:
        async with conn.transaction():
            addr_par, target_par, candidate_par = await _seed_multi_bucket_v2_candidate(conn, control_par)
            created_schemas.append(target_par.schema_name)
        async with conn.transaction():
            addr_ser, target_ser, candidate_ser = await _seed_multi_bucket_v2_candidate(conn, control_ser)
            created_schemas.append(target_ser.schema_name)

        receipt_par, rollback_guard = await _run_parallel_v2_lock_probe(
            conn,
            probe_conn,
            dsn,
            (control_par, addr_par, target_par, candidate_par),
            caplog=caplog,
            monkeypatch=monkeypatch,
        )
        rollback_guard.disarm()
        await rollback_guard.cleanup()
        assert await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL", f'"{target_par.schema_name}".network_slice_ref'
        )

        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            _rep_ser, receipt_ser = await compact_preparation._validated_slices(
                conn, target_ser, addr_ser, candidate_ser, control_ser, CompactOfficeSources(addr_ser)
            )
        await _assert_parallel_v2_matches_serial(
            conn,
            (control_par, target_par, candidate_par, receipt_par),
            (control_ser, target_ser, candidate_ser, receipt_ser),
        )
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await probe_conn.close()
        await conn.close()


async def _run_validated_v2_slices(conn, dsn, copy_target, addr_src, candidate_record, control):
    from process import network_compact_preparation as compact_preparation
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources

    with phases.network_worker_pool_factory(_parallel_v2_pool_factory(dsn, max_cap=6)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            return await compact_preparation._validated_slices(
                conn, copy_target, addr_src, candidate_record, control, CompactOfficeSources(addr_src)
            )


@pytest.mark.asyncio
async def test_parallel_v2_slices_failure_cleans_up_partial_commits_and_resumes(monkeypatch):
    """A worker failure after partial commits rolls back and drops pre-committed tables, then resume succeeds."""
    from process import network_factored_slice_parallel as slice_parallel
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    control = f"v2fail_ctl_{uuid4().hex[:10]}"
    created_schemas = [control]
    try:
        async with conn.transaction():
            addr_src, copy_target, candidate_record = await _seed_multi_bucket_v2_candidate(conn, control)
            created_schemas.append(copy_target.schema_name)

        orig_copy = slice_parallel._copy_one_raw_table

        async def _fail_midway(worker_conn, schema_name, table_name, columns, chunks, **kwargs):
            copied = await orig_copy(worker_conn, schema_name, table_name, columns, chunks, **kwargs)
            if table_name == "network_slice_ref":
                await asyncio.sleep(0)
                raise RuntimeError("synthetic mid-copy worker failure")
            return copied

        with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="synthetic mid-copy worker failure"):
            patch.setattr(slice_parallel, "_copy_one_raw_table", _fail_midway)
            await _run_validated_v2_slices(conn, dsn, copy_target, addr_src, candidate_record, control)

        assert not conn.is_in_transaction()
        for table_name in ("network_office_dict", "network_slice_ref"):
            assert await conn.fetchval("SELECT to_regclass($1)", f'"{copy_target.schema_name}".{table_name}') is None
        state = await conn.fetchval(
            f'SELECT state FROM "{control}".network_membership_candidate WHERE candidate_id=$1',
            copy_target.candidate_id,
        )
        assert state == "validated"
        _rep, receipt = await _run_validated_v2_slices(conn, dsn, copy_target, addr_src, candidate_record, control)
        assert receipt.copied_edge_rows > 0
        assert (
            await conn.fetchval(f'SELECT count(*) FROM "{copy_target.schema_name}".network_office_dict')
            == receipt.matched_locations
        )
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_v2_slices_mid_copy_cancellation_drains_and_cleans_up(monkeypatch):
    """Outer cancellation mid-COPY terminates worker COPY cleanly, drains Rust threads, and drops tables."""
    from process import network_compact_preparation as compact_preparation
    from process import network_factored_slice_parallel as slice_parallel
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    control = f"v2canc_ctl_{uuid4().hex[:10]}"
    created_schemas = [control]
    try:
        async with conn.transaction():
            addr_src, copy_target, candidate_record = await _seed_multi_bucket_v2_candidate(conn, control)
            created_schemas.append(copy_target.schema_name)

        entered_copy = asyncio.Event()
        orig_wrap = slice_parallel._wrap_raw_copy_chunks

        async def _slow_chunks(chunks):
            entered_copy.set()
            async for part in orig_wrap(chunks):
                await asyncio.sleep(5.0)
                yield part

        async def _run_cancelable():
            with (
                monkeypatch.context() as patch,
                phases.network_worker_pool_factory(_parallel_v2_pool_factory(dsn, max_cap=4)),
            ):
                patch.setattr(slice_parallel, "_wrap_raw_copy_chunks", _slow_chunks)
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    await compact_preparation._validated_slices(
                        conn, copy_target, addr_src, candidate_record, control, CompactOfficeSources(addr_src)
                    )

        runner = asyncio.create_task(_run_cancelable())
        await asyncio.wait_for(entered_copy.wait(), timeout=5.0)
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=5.0)
        for table_name in ("network_office_dict", "network_slice_ref"):
            assert await conn.fetchval("SELECT to_regclass($1)", f'"{copy_target.schema_name}".{table_name}') is None
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_v2_slices_backpressure_disconnect_fails_promptly():
    """Connection termination during a stalled binary COPY unblocks promptly and terminates cleanly."""
    from process import network_factored_slice_parallel as slice_parallel

    listeners: list[object] = []
    terminate_marks: list[bool] = []
    stalled_future: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    class _BackpressureStalledConn:
        def add_termination_listener(self, callback):
            listeners.append(callback)

        def remove_termination_listener(self, callback):
            if callback in listeners:
                listeners.remove(callback)

        async def copy_to_table(self, *_args, **_kwargs):
            return await stalled_future

        def terminate(self):
            terminate_marks.append(True)

    fake_conn = _BackpressureStalledConn()
    copy_runner = asyncio.create_task(
        slice_parallel._copy_one_raw_table(fake_conn, "schema_a", "network_office_dict", ("office_id",), (b"x",))
    )
    await asyncio.sleep(0.05)
    assert len(listeners) == 1
    listeners[0](fake_conn)
    with pytest.raises(asyncpg.ConnectionDoesNotExistError, match="terminated during binary COPY"):
        await asyncio.wait_for(copy_runner, timeout=3.0)
    assert terminate_marks and not listeners


@pytest.mark.asyncio
async def test_parallel_v2_slices_serial_index_fallback_refreshes_snapshot(monkeypatch):
    """If parallel_index_job_count returns 0 after worker commits, serial indexing still refreshes snapshot."""
    from process import network_compact_preparation as compact_preparation
    from process import network_geo_search_parallel as geo_parallel
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    control = f"v2idx_ctl_{uuid4().hex[:10]}"
    created_schemas = [control]
    try:
        async with conn.transaction():
            addr_src, copy_target, candidate_record = await _seed_multi_bucket_v2_candidate(conn, control)
            created_schemas.append(copy_target.schema_name)

        async def _decline_parallel_indexes(*_args, **_kwargs):
            return 0

        with (
            monkeypatch.context() as patch,
            phases.network_worker_pool_factory(_parallel_v2_pool_factory(dsn, max_cap=6)),
        ):
            patch.setattr(geo_parallel, "parallel_index_job_count", _decline_parallel_indexes)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _rep, receipt = await compact_preparation._validated_slices(
                    conn, copy_target, addr_src, candidate_record, control, CompactOfficeSources(addr_src)
                )
        assert receipt.copied_edge_rows > 0
        dict_count = await conn.fetchval(f'SELECT count(*) FROM "{copy_target.schema_name}".network_office_dict')
        assert dict_count == receipt.matched_locations
        assert await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname=$1 AND indexname='network_office_dict_pkey')",
            copy_target.schema_name,
        )
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _run_capped_v2_slices(conn, dsn, case, *, max_cap: int):
    from process import network_compact_preparation as compact_preparation
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources

    control, addr_src, copy_target, candidate_record = case
    with phases.network_worker_pool_factory(_parallel_v2_pool_factory(dsn, max_cap=max_cap)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            _rep, receipt = await compact_preparation._validated_slices(
                conn, copy_target, addr_src, candidate_record, control, CompactOfficeSources(addr_src)
            )
    return control, copy_target, candidate_record, receipt


@pytest.mark.asyncio
async def test_parallel_v2_slices_single_worker_and_compiler_error_cleanup(monkeypatch):
    """Single-worker pool matches asymmetric 3-worker output, and mid-COPY compiler errors drop tables."""
    from process import network_factored_slice_parallel as slice_parallel
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    controls = [f"v2{tag}_ctl_{uuid4().hex[:10]}" for tag in ("one", "tri", "err")]
    created_schemas = list(controls)
    try:
        cases = []
        for control in controls:
            async with conn.transaction():
                addr_src, copy_target, cand = await _seed_multi_bucket_v2_candidate(conn, control)
                created_schemas.append(copy_target.schema_name)
                cases.append((control, addr_src, copy_target, cand))

        one_result = await _run_capped_v2_slices(conn, dsn, cases[0], max_cap=1)
        three_result = await _run_capped_v2_slices(conn, dsn, cases[1], max_cap=3)
        await _assert_parallel_v2_matches_serial(conn, three_result, one_result)

        orig_compile = slice_parallel._compile_bucket_off_loop
        compile_calls = [0]

        async def _boom_mid_pipeline(state, bucket_idx):
            compile_calls[0] += 1
            if compile_calls[0] == 5:
                raise RuntimeError("synthetic bucket compiler failure")
            return await orig_compile(state, bucket_idx)

        ctrl_err, addr_err, target_err, cand_err = cases[2]
        with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="synthetic bucket compiler failure"):
            patch.setattr(slice_parallel, "_compile_bucket_off_loop", _boom_mid_pipeline)
            await _run_validated_v2_slices(conn, dsn, target_err, addr_err, cand_err, ctrl_err)
        for table_name in ("network_office_dict", "network_slice_ref"):
            assert await conn.fetchval("SELECT to_regclass($1)", f'"{target_err.schema_name}".{table_name}') is None
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_v2_slices_verification_mismatch_and_guard_fallbacks(monkeypatch):
    """Committed count mismatch fails cleanly and older native wheels fall back to serial."""
    from process import network_factored_slice_parallel as slice_parallel
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    control_fallback = f"v2grd_ctl_{uuid4().hex[:10]}"
    control_mismatch = f"v2mis_ctl_{uuid4().hex[:10]}"
    created_schemas = [control_fallback, control_mismatch]
    try:
        async with conn.transaction():
            addr_fb, target_fb, candidate_fb = await _seed_multi_bucket_v2_candidate(conn, control_fallback)
            created_schemas.append(target_fb.schema_name)
        async with conn.transaction():
            addr_mis, target_mis, candidate_mis = await _seed_multi_bucket_v2_candidate(conn, control_mismatch)
            created_schemas.append(target_mis.schema_name)

        with monkeypatch.context() as patch:
            patch.setattr(slice_parallel, "can_compile_v2_slices_parallel", lambda _hasher: False)
            _rep, receipt = await _run_validated_v2_slices(
                conn, dsn, target_fb, addr_fb, candidate_fb, control_fallback
            )
        assert receipt.copied_edge_rows > 0

        orig_verify = slice_parallel._verify_committed_parallel_v2_outputs

        async def _mismatch_verify(
            pool, quoted_schema, candidate_id, *, expected_offices, expected_slices, expected_edges
        ):
            return await orig_verify(
                pool,
                quoted_schema,
                candidate_id,
                expected_offices=expected_offices + 1,
                expected_slices=expected_slices,
                expected_edges=expected_edges,
            )

        with monkeypatch.context() as patch, pytest.raises(NetworkMembershipSliceError, match="verification mismatch"):
            patch.setattr(slice_parallel, "_verify_committed_parallel_v2_outputs", _mismatch_verify)
            await _run_validated_v2_slices(conn, dsn, target_mis, addr_mis, candidate_mis, control_mismatch)
        for table_name in ("network_office_dict", "network_slice_ref"):
            assert await conn.fetchval("SELECT to_regclass($1)", f'"{target_mis.schema_name}".{table_name}') is None
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _assert_v2_slice_digest_parity(conn, dsn, case, *, use_parallel: bool, monkeypatch) -> str:
    from process import network_compact_dependencies as compact_deps
    from process import network_compact_preparation as compact_preparation
    from process import network_factored_slice_parallel as slice_parallel
    from process import network_phase_transactions as phases
    from process.network_compact_offices import CompactOfficeSources

    control, addr_src, copy_target, cand = case
    digest_values: list[str] = []
    if use_parallel:
        with phases.network_worker_pool_factory(_parallel_v2_pool_factory(dsn, max_cap=6)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await compact_preparation._validated_slices(
                    conn,
                    copy_target,
                    addr_src,
                    cand,
                    control,
                    CompactOfficeSources(addr_src),
                    slice_digest_sink=digest_values,
                )
    else:
        with monkeypatch.context() as patch:
            patch.setattr(slice_parallel, "can_compile_v2_slices_parallel", lambda _hasher: False)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await compact_preparation._validated_slices(
                    conn,
                    copy_target,
                    addr_src,
                    cand,
                    control,
                    CompactOfficeSources(addr_src),
                    slice_digest_sink=digest_values,
                )
    assert len(digest_values) == 1
    pg_digest = await compact_deps.compact_slice_ref_digest(conn, copy_target.schema_name, include_reuse_keys=True)
    assert digest_values[0] == pg_digest
    return digest_values[0]


async def _assert_readiness_digest_skip_and_fallback(conn, case, par_digest: str, monkeypatch) -> None:
    from process import network_compact_preparation as compact_preparation
    from process.network_compact_layout import CompactAddressRelation

    par_ctrl, par_addr, par_target, par_cand = case
    copy_calls = [0]
    orig_digest = compact_preparation.compact_slice_ref_digest

    async def _spied_digest(*args, **kwargs):
        copy_calls[0] += 1
        return await orig_digest(*args, **kwargs)

    readiness_inputs = (
        {},
        {"kind": "synthetic"},
        ([], None, None),
        CompactAddressRelation(par_addr.schema_name, par_addr.table_name),
    )
    with monkeypatch.context() as patch:
        patch.setattr(compact_preparation, "is_typed_candidate", lambda _cand: True)
        patch.setattr(compact_preparation, "compact_slice_ref_digest", _spied_digest)
        doc_precomputed = await compact_preparation._serving_readiness_document(
            conn,
            par_target,
            par_cand,
            readiness_inputs,
            par_ctrl,
            slice_version=2,
            precomputed_slice_ref_sha256=par_digest,
        )
        assert copy_calls[0] == 0
        doc_fallback = await compact_preparation._serving_readiness_document(
            conn,
            par_target,
            par_cand,
            readiness_inputs,
            par_ctrl,
            slice_version=2,
            precomputed_slice_ref_sha256=None,
        )
        assert copy_calls[0] == 1
    assert doc_precomputed == doc_fallback


@pytest.mark.asyncio
async def test_native_slice_digest_matches_postgres_and_fallback(monkeypatch):
    """Native Rust slice_ref_sha256 matches PostgreSQL COPY binary digest in parallel, serial, and fallback paths."""
    from tests.test_network_factored_stage6_postgres import _test_dsn

    _require_parallel_v2_wheel()
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    controls = [f"v2dig_{tag}_{uuid4().hex[:8]}" for tag in ("par", "ser")]
    created_schemas = list(controls)
    try:
        cases = []
        for control in controls:
            async with conn.transaction():
                addr_src, copy_target, cand = await _seed_multi_bucket_v2_candidate(conn, control)
                created_schemas.append(copy_target.schema_name)
                cases.append((control, addr_src, copy_target, cand))

        par_digest = await _assert_v2_slice_digest_parity(
            conn, dsn, cases[0], use_parallel=True, monkeypatch=monkeypatch
        )
        await _assert_v2_slice_digest_parity(conn, dsn, cases[1], use_parallel=False, monkeypatch=monkeypatch)
        await _assert_readiness_digest_skip_and_fallback(conn, cases[0], par_digest, monkeypatch)
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
