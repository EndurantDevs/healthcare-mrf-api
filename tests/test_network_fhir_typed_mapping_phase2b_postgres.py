# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused PostgreSQL tests for pipelined office input prefetch and dropped bindings PK."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_fhir_typed_hyperedge_mapping as hyperedge_map
from process import network_fhir_typed_mapping as mapping
from process.network_fhir_typed_capture import TypedGraphAnchor, TypedGraphRead
from process.network_fhir_typed_contract import TypedFHIRGraphError
from process.network_fhir_typed_office_lookup import VerifiedOfficeMatches
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn
from tests.test_network_fhir_typed_office_lookup_postgres import _PROVIDER
from tests.test_network_publication_parallel_and_memory_postgres import (
    _FrozenStageStub,
    _seed_frozen_hyperedge_schema,
)

pytestmark = pytest.mark.asyncio


class _FakePool:
    """Provide isolated repeatable-read asyncpg connections for pool prefetch tests."""

    def __init__(self, dsn: str):
        self._dsn = dsn

    @asynccontextmanager
    async def acquire(self):
        conn = await asyncpg.connect(self._dsn)
        try:
            yield conn
        finally:
            await conn.close()


def _make_pool_factory(dsn: str, opened: list[int]):
    """Build a pool factory that records each auxiliary pool open."""

    @asynccontextmanager
    async def pool_ctx(*, max_workers):
        assert max_workers == mapping._OFFICE_INPUT_READERS
        opened.append(max_workers)
        yield _FakePool(dsn)

    return pool_ctx


async def _prepare_stub_workspace(conn, stage, approval, _names, _ctrl, *, membership_table, shared_office):
    """Allocate real temp mapping tables for one stage without catalog setup."""
    table_names = await mapping.create_typed_mapping_tables(
        conn, membership_table=membership_table, lookup_companions=shared_office is None
    )
    return (
        mapping.TypedGraphMapping(stage, table_names, {}),
        approval,
        "a" * 64,
        (),
        approval.approved_keys,
    ), approval.approved_keys


async def _seed_verified_fixture(conn, *, with_existing_binding: bool):
    """Create temp offices, bindings, and verified match tables for bindings PK tests."""
    names = await mapping.create_typed_mapping_tables(conn)
    offices_rel = 'pg_temp."' + names["offices"] + '"'
    bindings_rel = 'pg_temp."' + names["bindings"] + '"'
    verified_rel = 'pg_temp."' + names["offices"] + '_verified"'
    await conn.execute(
        f"CREATE TEMP TABLE {verified_rel}(provider_id text NOT NULL,address_key uuid NOT NULL,"
        "location_key text NOT NULL,canonical_identity text NOT NULL)"
    )
    addr_key, loc_a, loc_b = UUID(int=42), UUID(int=1), UUID(int=2)
    if with_existing_binding:
        await conn.execute(
            f"INSERT INTO {bindings_rel} VALUES('npi',$1,$2,'loc-existing','npi',$1)",
            _PROVIDER,
            loc_a,
        )
        await conn.execute(f"INSERT INTO {offices_rel} VALUES($1,$2,$3,'id-2')", _PROVIDER, loc_b, addr_key)
        await conn.execute(f"INSERT INTO {verified_rel} VALUES($1,$2,'loc-new','id-2')", _PROVIDER, addr_key)
    else:
        await conn.execute(
            f"INSERT INTO {offices_rel} VALUES($1,$2,$3,'id-1'),($1,$4,$3,'id-1')",
            _PROVIDER,
            loc_a,
            addr_key,
            loc_b,
        )
        await conn.execute(f"INSERT INTO {verified_rel} VALUES($1,$2,'loc-key-1','id-1')", _PROVIDER, addr_key)
    return names, bindings_rel, verified_rel, loc_a, loc_b


async def _has_bindings_pk(conn, bindings_rel: str) -> bool:
    """Return True when the temporary bindings table still has a primary key constraint."""
    return bool(
        await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
            bindings_rel,
        )
    )


async def _read_office_rows(conn, mapping_record) -> list[tuple]:
    """Fetch canonical office tuples sorted for deterministic parity comparison."""
    rows = await conn.fetch(
        f"SELECT provider_id,location_id,address_key,canonical_identity FROM {mapping_record.relation('offices')} "
        "ORDER BY provider_id,location_id"
    )
    return [tuple(entry) for entry in rows]


def _frozen_read(schema_name: str, *, pair_rows: int = 4) -> TypedGraphRead:
    """Wrap a committed frozen schema stub in a real TypedGraphRead."""
    stub = _FrozenStageStub(schema_name)
    stub.document = {"counts": {"pair_rows": pair_rows}}
    return TypedGraphRead(
        stage=stub,
        capture={"graph": stub.document},
        anchor=TypedGraphAnchor(str(uuid4()), "2026-06-15T00:00:00.000000+00:00"),
    )


async def test_match_verified_offices_drops_pk_and_reuses_insert_count():
    """Dropping an unused bindings PK preserves rows and returns the INSERT command count."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            names, bindings_rel, verified_rel, loc_a, loc_b = await _seed_verified_fixture(
                conn, with_existing_binding=False
            )
            selected = mapping.TypedGraphMapping(SimpleNamespace(), names, {})
            matched_count = await mapping._match_verified_offices(
                conn, selected, VerifiedOfficeMatches(verified_rel), drop_bindings_pk=True
            )
            assert matched_count == 2
            assert await _has_bindings_pk(conn, bindings_rel) is False
            stored_rows = await conn.fetch(
                f"SELECT provider_system,provider_id,location_id,location_key FROM {bindings_rel} ORDER BY location_id"
            )
            assert [tuple(entry) for entry in stored_rows] == [
                ("npi", _PROVIDER, loc_a, "loc-key-1"),
                ("npi", _PROVIDER, loc_b, "loc-key-1"),
            ]
    finally:
        await conn.close()


async def test_match_verified_offices_preserves_existing_rows_and_pk():
    """Non-empty bindings tables keep their PK, stay ordered, and return None for count."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            names, bindings_rel, verified_rel, loc_a, loc_b = await _seed_verified_fixture(
                conn, with_existing_binding=True
            )
            selected = mapping.TypedGraphMapping(SimpleNamespace(), names, {})
            matched_count = await mapping._match_verified_offices(
                conn, selected, VerifiedOfficeMatches(verified_rel), drop_bindings_pk=True
            )
            assert matched_count is None
            assert await _has_bindings_pk(conn, bindings_rel) is True
            stored_rows = await conn.fetch(f"SELECT location_id,location_key FROM {bindings_rel} ORDER BY location_id")
            assert [tuple(entry) for entry in stored_rows] == [(loc_a, "loc-existing"), (loc_b, "loc-new")]
    finally:
        await conn.close()


async def test_pooled_office_inputs_match_serial_and_detect_collision(monkeypatch):
    """Real pooled frozen-schema reads match serial extraction and raise on office collisions."""
    collector_cls = mapping._native_mapping_class("TypedOfficeInputCollector")
    if collector_cls is None:
        pytest.skip("TypedOfficeInputCollector native extension is unavailable")
    dsn = _test_dsn()
    schema_a, schema_b = "frozen_off_a_" + uuid4().hex[:8], "frozen_off_b_" + uuid4().hex[:8]
    loc_a, loc_b = str(UUID(int=701)), str(UUID(int=702))
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_frozen_hyperedge_schema(conn, schema_a, loc_a, loc_b)
        await _seed_frozen_hyperedge_schema(conn, schema_b, loc_a, loc_b)
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        stage_a, stage_b = _frozen_read(schema_a), _frozen_read(schema_b)
        approval = SimpleNamespace(approved_keys=["net-a", "net-b"])
        opened_worker_counts = []
        async with conn.transaction():
            pooled = await mapping._prepare_mapping_batch_pipelined(
                conn,
                [(stage_a, approval, None), (stage_b, approval, None)],
                None,
                membership_table="shared_mem",
                pool_factory=_make_pool_factory(dsn, opened_worker_counts),
                collector_cls=collector_cls,
            )
            pooled_rows = [await _read_office_rows(conn, entry[0]) for entry in pooled]
            serial_rows = []
            for stage in (stage_a, stage_b):
                prepared, approved = await _prepare_stub_workspace(
                    conn, stage, approval, None, None, membership_table="shared_mem", shared_office=None
                )
                await hyperedge_map.hyperedge_office_inputs_native(conn, stage, prepared[0], approved, collector_cls)
                serial_rows.append(await _read_office_rows(conn, prepared[0]))
            assert opened_worker_counts == [mapping._OFFICE_INPUT_READERS]
            assert pooled_rows == serial_rows
            assert len(pooled_rows[0]) == 4
        await conn.execute(
            f"INSERT INTO \"{schema_b}\".locations VALUES (2, '{loc_a}'::uuid, '{UUID(int=602)}'::uuid, "
            "'v2|conflict', 'loc-c');"
            f'UPDATE "{schema_b}".location_sets SET location_seqs=ARRAY[0,1,2],location_multiplicities=ARRAY[1,1,1]::bigint[];'
        )
        async with conn.transaction():
            with pytest.raises(TypedFHIRGraphError, match="registry_fhir_typed_office_collision"):
                await mapping._prepare_mapping_batch_pipelined(
                    conn,
                    [(stage_a, approval, None), (stage_b, approval, None)],
                    None,
                    membership_table="shared_mem",
                    pool_factory=_make_pool_factory(dsn, []),
                    collector_cls=collector_cls,
                )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_a}" CASCADE; DROP SCHEMA IF EXISTS "{schema_b}" CASCADE')
        await conn.close()


async def test_pooled_office_inputs_fallback_when_relation_missing_on_worker(monkeypatch):
    """Uncommitted temp schemas missing on the worker fall back cleanly to coordinator native extraction."""
    collector_cls = mapping._native_mapping_class("TypedOfficeInputCollector")
    if collector_cls is None:
        pytest.skip("TypedOfficeInputCollector native extension is unavailable")
    dsn = _test_dsn()
    schema_name = "frozen_off_tmp_" + uuid4().hex[:8]
    loc_a, loc_b = str(UUID(int=711)), str(UUID(int=712))
    conn = await asyncpg.connect(dsn)
    try:
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        approval = SimpleNamespace(approved_keys=["net-a"])
        async with conn.transaction():
            await _seed_frozen_hyperedge_schema(conn, schema_name, loc_a, loc_b)
            stage_a, stage_b = _frozen_read(schema_name), _frozen_read(schema_name)
            opened_worker_counts = []
            prepared = await mapping._prepare_mapping_batch_pipelined(
                conn,
                [(stage_a, approval, None), (stage_b, approval, None)],
                None,
                membership_table="shared_mem",
                pool_factory=_make_pool_factory(dsn, opened_worker_counts),
                collector_cls=collector_cls,
            )
            assert opened_worker_counts == [mapping._OFFICE_INPUT_READERS]
            office_groups = [await _read_office_rows(conn, entry[0]) for entry in prepared]
            assert len(office_groups[0]) == 4
            assert office_groups[0] == office_groups[1]
    finally:
        await conn.close()


async def test_ineligible_batch_never_opens_auxiliary_pool(monkeypatch):
    """Pair-only, retained, and empty-approval batches open zero auxiliary reader connections."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    try:
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        serial_stage_tags = []

        async def record_serial(_conn, stage, _mapping_record, _approved):
            serial_stage_tags.append(getattr(stage, "tag", getattr(getattr(stage, "stage", None), "schema_name", None)))

        monkeypatch.setattr(mapping, "_office_inputs", record_serial)
        opened_worker_counts = []
        pair_stage = SimpleNamespace(tag="pair", names=("pairs",))
        empty_stage = _frozen_read("unused_schema")
        async with conn.transaction():
            prepared = await mapping._prepare_mapping_batch_pipelined(
                conn,
                [
                    (pair_stage, SimpleNamespace(approved_keys=["net-a"]), None),
                    (empty_stage, SimpleNamespace(approved_keys=[]), None),
                    (empty_stage, SimpleNamespace(approved_keys=["net-a"]), {"offices": "retained"}),
                ],
                None,
                membership_table="shared_mem",
                pool_factory=_make_pool_factory(dsn, opened_worker_counts),
                collector_cls=object,
            )
            assert len(prepared) == 3
            assert opened_worker_counts == []
            assert serial_stage_tags == ["pair", empty_stage.stage.schema_name]
    finally:
        await conn.close()


async def test_large_graphs_run_solo_without_overlapping_collectors(monkeypatch):
    """Graphs at or above the solo pair threshold never overlap another active collector."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    try:
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        concurrency_by_metric = {"active": 0, "max_active": 0}

        async def tracked_stream(_pool, _stage, _keys, _cls):
            concurrency_by_metric["active"] += 1
            concurrency_by_metric["max_active"] = max(
                concurrency_by_metric["max_active"], concurrency_by_metric["active"]
            )
            await asyncio.sleep(0.01)
            concurrency_by_metric["active"] -= 1
            return b"", 0

        monkeypatch.setattr(hyperedge_map, "stream_hyperedge_office_inputs_on_pool", tracked_stream)
        large_a = _frozen_read("s_a", pair_rows=mapping._OFFICE_PREFETCH_SOLO_PAIR_ROWS)
        large_b = _frozen_read("s_b", pair_rows=mapping._OFFICE_PREFETCH_SOLO_PAIR_ROWS)
        approval = SimpleNamespace(approved_keys=["net-a"])
        async with conn.transaction():
            await mapping._prepare_mapping_batch_pipelined(
                conn,
                [(large_a, approval, None), (large_b, approval, None)],
                None,
                membership_table="shared_mem",
                pool_factory=_make_pool_factory(dsn, []),
                collector_cls=object,
            )
        assert concurrency_by_metric["max_active"] == 1
    finally:
        await conn.close()


class _ControlledConn:
    """Block worker visibility checks on asyncio events and record any unexpected COPY call."""

    def __init__(self, first_check, second_check, release_first, recorded_events):
        self._first_check = first_check
        self._second_check = second_check
        self._release_first = release_first
        self._recorded_events = recorded_events

    @asynccontextmanager
    async def transaction(self, **_kw):
        yield

    async def execute(self, *_args):
        return "SELECT 1"

    async def fetchval(self, _query, relation):
        tag = relation.split(".")[0].strip('"')
        if tag == "first":
            self._first_check.set()
            await self._release_first.wait()
        else:
            self._second_check.set()
            await asyncio.Event().wait()
        return 1

    async def copy_from_query(self, *_args, **_kwargs):
        self._recorded_events.append("copy_started")


class _ControlledPool:
    """Provide controlled worker connections for cancellation tests."""

    def __init__(self, first_check, second_check, release_first, recorded_events):
        self._args = (first_check, second_check, release_first, recorded_events)

    @asynccontextmanager
    async def acquire(self):
        yield _ControlledConn(*self._args)


def _controlled_pool_factory(first_check, second_check, release_first, recorded_events):
    """Build a pool factory backed by event-gated worker connections."""

    @asynccontextmanager
    async def factory(*, max_workers):
        assert max_workers == mapping._OFFICE_INPUT_READERS
        yield _ControlledPool(first_check, second_check, release_first, recorded_events)

    return factory


async def test_cancel_during_visibility_check_stops_before_copy_and_finalize(monkeypatch):
    """Cancelling the batch during worker visibility stops the active worker before COPY starts."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    recorded_events: list[str] = []
    first_check, second_check, release_first = asyncio.Event(), asyncio.Event(), asyncio.Event()
    pool_factory = _controlled_pool_factory(first_check, second_check, release_first, recorded_events)
    try:
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        stage_first, stage_second = _frozen_read("first"), _frozen_read("second")
        approval = SimpleNamespace(approved_keys=["net-a"])
        async with conn.transaction():
            batch_task = asyncio.create_task(
                mapping._prepare_mapping_batch_pipelined(
                    conn,
                    [(stage_first, approval, None), (stage_second, approval, None)],
                    None,
                    membership_table="shared_mem",
                    pool_factory=pool_factory,
                    collector_cls=object,
                )
            )
            await asyncio.gather(first_check.wait(), second_check.wait())
            batch_task.cancel()
            await asyncio.sleep(0)
            release_first.set()
            with pytest.raises(asyncio.CancelledError):
                await batch_task
        assert recorded_events == []
    finally:
        await conn.close()
