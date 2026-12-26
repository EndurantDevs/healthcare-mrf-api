# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for unsorted ACA ordinal streaming, batched commits, and standalone PTG decoupling."""

from __future__ import annotations

import asyncio
import json
import struct
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from process import registry_imported_source_inventory as inventory
from process import registry_native_provider_source as providers
from process.registry_native_network_catalog import native_catalog_descriptor
from tests.test_network_stage5_stage6_perf_postgres import (
    _build_aca_descriptor,
    _schema_for_descriptor,
    _test_dsn,
)
from tests.test_registry_imported_source_inventory import native_ptg_source


def _collect_plan_node_types(plan_node: dict) -> set[str]:
    node_types = {str(plan_node.get("Node Type", ""))}
    for child in plan_node.get("Plans") or ():
        node_types.update(_collect_plan_node_types(child))
    return node_types


def _build_ptg_descriptor(schema_name: str, edition_id: str, snapshot_key: int, npi_count: int) -> dict:
    source_document = native_ptg_source()
    source_id = f"ptg-graph-{snapshot_key}"
    source_document["schema_name"] = schema_name
    source_document["edition_id"] = edition_id
    source_document["source_id"] = source_id
    source_document["definitions"][0]["source_key"] = source_id
    source_document["graph"]["snapshot_key"] = snapshot_key
    source_document["graph"]["provider_graph"]["npi_count"] = npi_count
    return native_catalog_descriptor(source_document)


async def _seed_rich_aca_schema(conn: asyncpg.Connection, source_schema: str) -> None:
    await conn.execute(f'CREATE SCHEMA "{source_schema}"')
    await conn.execute(
        f"""
        CREATE TABLE "{source_schema}".mrf_publication_receipt(singleton boolean, import_id text, state text);
        INSERT INTO "{source_schema}".mrf_publication_receipt VALUES (true, 'ed-base', 'complete');
        CREATE TABLE "{source_schema}".plan_npi_raw(
            npi bigint NOT NULL,
            checksum_network bigint NOT NULL,
            issuer_id integer NOT NULL,
            year integer NOT NULL
        );
        INSERT INTO "{source_schema}".plan_npi_raw VALUES
            (1000000000, 101, 30001, 2027),
            (1000000000, 101, 30001, 2027),
            (2999999999, 101, 30001, 2027),
            (1500000001, 102, 30001, 2027),
            (1500000001, 101, 30001, 2027),
            (999999999, 101, 30001, 2027),
            (3000000000, 101, 30001, 2027),
            (1234567893, 201, 30002, 2027),
            (1234567893, 201, 30002, 2027),
            (1999999984, 202, 30002, 2027),
            (1777777771, 401, 30004, 2027);
        CREATE INDEX plan_npi_raw_issuer_idx
            ON "{source_schema}".plan_npi_raw (issuer_id, year, checksum_network, npi);
        """
    )
    await conn.execute(f'VACUUM ANALYZE "{source_schema}".plan_npi_raw')


def _rich_aca_descriptors(source_schema: str, edition_id: str) -> list[dict]:
    return [
        _build_aca_descriptor(source_schema, edition_id, 30001, 2027, [101, 102]),
        _build_aca_descriptor(source_schema, edition_id, 30002, 2027, [201, 202]),
        _build_aca_descriptor(source_schema, edition_id, 30003, 2027, [301]),
        _build_aca_descriptor(source_schema, edition_id, 30004, 2027, [401]),
    ]


@pytest.mark.asyncio
async def test_aca_unsorted_query_plan_has_no_sort():
    """Compact unsorted ACA query emits zero Sort, Unique, or Aggregate plan nodes."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    source_schema = f"aca_plan_{uuid4().hex[:10]}"
    try:
        await _seed_rich_aca_schema(conn, source_schema)
        query = providers._aca_compact_unsorted_query(f'"{source_schema}"')
        raw_plan = await conn.fetchval(
            f"EXPLAIN (FORMAT JSON) {query}",
            [30001, 30001, 30002],
            [2027, 2027, 2027],
            [101, 102, 201],
            [0, 1, 2],
        )
        node_types = _collect_plan_node_types(json.loads(raw_plan)[0]["Plan"])
        assert node_types.isdisjoint({"Sort", "Incremental Sort", "Unique", "Aggregate", "HashAggregate"})
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{source_schema}" CASCADE')
        await conn.close()


@dataclass(frozen=True, slots=True)
class _AcaRunContext:
    admin_conn: asyncpg.Connection
    dsn: str
    source_schema: str
    loader: str
    created_schemas: list[str]


@dataclass(frozen=True, slots=True)
class _AcaModeSpec:
    edition_id: str
    profile: tuple[int, int, bool] | None = None
    reader_concurrency: int = 1
    is_native_disabled: bool = False
    max_writers: int = 1


def _make_counting_factories(dsn: str):
    counts_by_role = {"readers": 0, "txs": 0}

    @asynccontextmanager
    async def source_reader(*, snapshot_id: str | None = None):
        counts_by_role["readers"] += 1
        driver = await asyncpg.connect(dsn)
        try:
            async with driver.transaction(isolation="repeatable_read", readonly=True):
                if snapshot_id is not None:
                    await driver.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                yield driver
        finally:
            await driver.close()

    @asynccontextmanager
    async def capture_tx():
        counts_by_role["txs"] += 1
        driver = await asyncpg.connect(dsn)
        try:
            async with driver.transaction():
                yield driver
        finally:
            await driver.close()

    return source_reader, capture_tx, counts_by_role


async def _collect_capture_facts(admin_conn: asyncpg.Connection, by_index: dict, count: int) -> list[tuple]:
    results = []
    for idx in range(count):
        recipe, created = by_index[idx]
        assert created is True
        cap_schema = recipe.source_pin.capture["schema_name"]
        fact_rows = await admin_conn.fetch(
            f'SELECT source_key, npi FROM "{cap_schema}".provider_fact ORDER BY source_key COLLATE "C", npi'
        )
        pk_opts = await admin_conn.fetchval(
            "SELECT ic.reloptions FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary "
            "JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid "
            "WHERE n.nspname = $1 AND c.relname = 'provider_fact'",
            cap_schema,
        )
        assert pk_opts is not None and "fillfactor=100" in pk_opts
        results.append(
            (
                int(recipe.source_pin.capture["rows"]),
                str(recipe.source_pin.capture["content_sha256"]),
                [(str(entry["source_key"]), int(entry["npi"])) for entry in fact_rows],
            )
        )
    return results


async def _run_aca_mode(ctx: _AcaRunContext, mode: _AcaModeSpec, monkeypatch) -> tuple[list[tuple], int, int]:
    await ctx.admin_conn.execute(
        f'UPDATE "{ctx.source_schema}".mrf_publication_receipt SET import_id = $1', mode.edition_id
    )
    descriptors = _rich_aca_descriptors(ctx.source_schema, mode.edition_id)
    ctx.created_schemas.extend(_schema_for_descriptor(desc) for desc in descriptors)
    source_reader, capture_tx, counts_by_role = _make_counting_factories(ctx.dsn)
    with monkeypatch.context() as mode_mp:
        mode_mp.setattr(inventory, "native_imported_source_reader", source_reader)
        mode_mp.setattr(inventory, "current_source_reader_concurrency", lambda: mode.reader_concurrency)
        if mode.profile is not None:
            mode_mp.setattr(providers, "_inspect_aca_raw_scan_profile", AsyncMock(return_value=mode.profile))
            mode_mp.setattr(providers, "_ACA_SHARD_MIN_KEYS_PER_WORKER", 1)
        if mode.is_native_disabled:
            orig_ext = providers._native_extension_class
            mode_mp.setattr(
                providers,
                "_native_extension_class",
                lambda name: None if name == "AcaSortedCapture" else orig_ext(name),
            )
        by_index = await providers.prepare_aca_native_provider_batch(
            capture_tx,
            list(enumerate(descriptors)),
            owner_role=ctx.loader,
            runtime_roles=(),
            max_writers=mode.max_writers,
        )
    results = await _collect_capture_facts(ctx.admin_conn, by_index, len(descriptors))
    return results, counts_by_role["readers"], counts_by_role["txs"]


@pytest.mark.asyncio
async def test_aca_sorted_capture_mode_parity(monkeypatch):
    """Single-conn, sharded Index-Only Scan, low-visibility Hash Join, and legacy SQL match bit-for-bit."""
    if providers._native_extension_class("AcaSortedCapture") is None:
        pytest.skip("AcaSortedCapture native class not built")
    dsn = _test_dsn()
    admin_conn = await asyncpg.connect(dsn)
    loader = await admin_conn.fetchval("SELECT current_user")
    source_schema = f"aca_parity_{uuid4().hex[:10]}"
    created_schemas = [source_schema]
    ctx = _AcaRunContext(admin_conn, dsn, source_schema, loader, created_schemas)
    try:
        await _seed_rich_aca_schema(admin_conn, source_schema)
        single_res, single_readers, single_txs = await _run_aca_mode(ctx, _AcaModeSpec("ed-single"), monkeypatch)
        assert single_readers == 1 and single_txs == 2
        assert [entry[0] for entry in single_res] == [4, 2, 0, 1]

        sharded_res, sharded_readers, _ = await _run_aca_mode(
            ctx,
            _AcaModeSpec("ed-sharded", profile=(20_000, 20_000, True), reader_concurrency=4, max_writers=2),
            monkeypatch,
        )
        assert sharded_readers == 4 and sharded_res == single_res

        hash_res, hash_readers, _ = await _run_aca_mode(
            ctx,
            _AcaModeSpec("ed-hash", profile=(20_000, 0, False), reader_concurrency=4),
            monkeypatch,
        )
        assert hash_readers == 1 and hash_res == single_res

        legacy_res, legacy_readers, _ = await _run_aca_mode(
            ctx,
            _AcaModeSpec("ed-legacy", is_native_disabled=True),
            monkeypatch,
        )
        assert legacy_readers == 1 and legacy_res == single_res
    finally:
        for schema in reversed(created_schemas):
            await admin_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin_conn.close()


async def _seed_ptg_source_schema(conn: asyncpg.Connection, source_schema: str) -> None:
    await conn.execute(f'CREATE SCHEMA "{source_schema}"')
    await conn.execute(
        f"""
        CREATE TABLE "{source_schema}".ptg2_v3_npi_scope(snapshot_key bigint NOT NULL, npi bigint NOT NULL);
        INSERT INTO "{source_schema}".ptg2_v3_npi_scope VALUES
            (101, 1234567893),
            (102, 1234567893),
            (102, 1999999984),
            (102, 1888888887);
        """
    )


def _make_decoupled_tx_factories(dsn: str):
    state_by_key = {"tx_open": False, "read_inside_tx": False, "tx_count": 0}

    @asynccontextmanager
    async def source_reader():
        if state_by_key["tx_open"]:
            state_by_key["read_inside_tx"] = True
        driver = await asyncpg.connect(dsn)
        try:
            async with driver.transaction(isolation="repeatable_read", readonly=True):
                yield driver
        finally:
            await driver.close()

    @asynccontextmanager
    async def capture_tx():
        state_by_key["tx_count"] += 1
        driver = await asyncpg.connect(dsn)
        try:
            async with driver.transaction():
                state_by_key["tx_open"] = True
                try:
                    yield driver
                finally:
                    state_by_key["tx_open"] = False
        finally:
            await driver.close()

    return source_reader, capture_tx, state_by_key


@pytest.mark.asyncio
async def test_standalone_ptg_decoupled_streaming(monkeypatch):
    """Standalone PTG batch checks existing schemas once, streams outside write tx, and orders LPT descending."""
    dsn = _test_dsn()
    admin_conn = await asyncpg.connect(dsn)
    loader = await admin_conn.fetchval("SELECT current_user")
    source_schema = f"ptg_decouple_{uuid4().hex[:10]}"
    created_schemas = [source_schema]
    try:
        await _seed_ptg_source_schema(admin_conn, source_schema)
        small_desc = _build_ptg_descriptor(source_schema, "ptg-ed-1", 101, 1)
        large_desc = _build_ptg_descriptor(source_schema, "ptg-ed-1", 102, 3)
        created_schemas.extend([_schema_for_descriptor(small_desc), _schema_for_descriptor(large_desc)])
        source_reader, capture_tx, state_by_key = _make_decoupled_tx_factories(dsn)
        streamed_keys: list[int] = []
        orig_query = providers.native_provider_query

        def _spy_query(descriptor):
            streamed_keys.append(int(descriptor["input"]["graph"]["snapshot_key"]))
            return orig_query(descriptor)

        monkeypatch.setattr(inventory, "native_imported_source_reader", source_reader)
        monkeypatch.setattr(providers, "require_native_source_head", AsyncMock())
        monkeypatch.setattr(providers, "native_provider_query", _spy_query)

        prepared = await providers.prepare_standalone_native_provider_batch(
            capture_tx,
            [(0, small_desc), (1, large_desc)],
            owner_role=loader,
            runtime_roles=(),
            max_writers=1,
        )
        assert state_by_key["read_inside_tx"] is False
        assert streamed_keys == [102, 101]
        assert prepared[0][1] is True and prepared[1][1] is True
        assert prepared[0][0].source_pin.capture["rows"] == 1
        assert prepared[1][0].source_pin.capture["rows"] == 3

        tx_before_reuse = state_by_key["tx_count"]
        reused = await providers.prepare_standalone_native_provider_batch(
            capture_tx,
            [(0, small_desc), (1, large_desc)],
            owner_role=loader,
            runtime_roles=(),
            max_writers=2,
        )
        assert state_by_key["tx_count"] == tx_before_reuse + 1
        assert reused[0] == (prepared[0][0], False) and reused[1] == (prepared[1][0], False)
    finally:
        for schema in reversed(created_schemas):
            await admin_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin_conn.close()


@pytest.mark.asyncio
async def test_aca_covering_index_profile_and_hash_plan():
    """Only 4-col covering B-tree qualifies for sharding; low-vis >=16-key plan selects Hash Join without Sort."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    source_schema = f"aca_cov_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{source_schema}"')
        await conn.execute(
            f'CREATE TABLE "{source_schema}".plan_npi_raw('
            "npi bigint NOT NULL, checksum_network bigint NOT NULL, issuer_id integer NOT NULL, year integer NOT NULL)"
        )
        await conn.execute(f'CREATE INDEX non_covering_idx ON "{source_schema}".plan_npi_raw (issuer_id, year)')
        _pages, _vis, has_cov_before = await providers._inspect_aca_raw_scan_profile(conn, f'"{source_schema}"')
        assert has_cov_before is False
        await conn.execute(
            f'CREATE INDEX covering_idx ON "{source_schema}".plan_npi_raw (issuer_id, year, checksum_network, npi)'
        )
        _pages, _vis, has_cov_after = await providers._inspect_aca_raw_scan_profile(conn, f'"{source_schema}"')
        assert has_cov_after is True
        shard_cnt, hash_settings = providers._choose_aca_stream_plan((50_000, 0, True), 20, 4)
        assert shard_cnt == 1 and ("enable_nestloop", "off") in hash_settings
        shard_ios, ios_settings = providers._choose_aca_stream_plan((50_000, 50_000, True), 64, 4)
        assert shard_ios == 4 and ("max_parallel_workers_per_gather", "0") in ios_settings
        query = providers._aca_compact_unsorted_query(f'"{source_schema}"')
        ids = [40000 + idx for idx in range(20)]
        years = [2027] * 20
        checksums = [100 + idx for idx in range(20)]
        ords = list(range(20))
        async with conn.transaction():
            async with providers.build_settings_scope(conn, extra_settings=hash_settings):
                raw_plan = await conn.fetchval(f"EXPLAIN (FORMAT JSON) {query}", ids, years, checksums, ords)
        node_types = _collect_plan_node_types(json.loads(raw_plan)[0]["Plan"])
        assert "Hash Join" in node_types and "Sort" not in node_types and "Unique" not in node_types
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{source_schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_aca_batched_commit_recovers_concurrent_duplicate_schema():
    """Concurrent schema creation inside a multi-schema batch reuses the existing schema and commits siblings."""
    if providers._native_extension_class("AcaSortedCapture") is None:
        pytest.skip("AcaSortedCapture native class not built")
    dsn = _test_dsn()
    admin_conn = await asyncpg.connect(dsn)
    loader = await admin_conn.fetchval("SELECT current_user")
    source_schema = f"aca_race_{uuid4().hex[:10]}"
    created_schemas = [source_schema]
    try:
        await _seed_rich_aca_schema(admin_conn, source_schema)
        descriptors = _rich_aca_descriptors(source_schema, "ed-base")
        created_schemas.extend(_schema_for_descriptor(desc) for desc in descriptors)
        specs = [
            providers._NativeCaptureSpec(
                idx,
                desc,
                providers.native_provider_source_data(desc),
                _schema_for_descriptor(desc),
                providers.RegistryNetworkSourceCoordinates(**desc["coordinates"]),
            )
            for idx, desc in enumerate(descriptors)
        ]
        # Pre-commit slot 1 concurrently BEFORE _commit_aca_batch_group runs (simulating race after precheck).
        source_reader, capture_tx, _counts = _make_counting_factories(dsn)
        async with source_reader() as rconn:
            holder, summaries = await providers._stream_aca_batch(rconn, specs)
        try:
            async with capture_tx() as wconn:
                raced_recipe, raced_created = await providers._commit_provider_fact_capture(
                    wconn, specs[1], holder.spools[1].spool, summaries[1], owner_role=loader, runtime_roles=()
                )
            assert raced_created is True
            holder.spools[1].spool.seek(0)
            prepared_by_index: dict[int, tuple] = {}
            work_entries = list(zip(specs, holder.spools, summaries, strict=True))
            # Force DuplicateSchemaError path by stubbing _fetch_existing_schemas_in_tx empty once.
            orig_fetch = providers._fetch_existing_schemas_in_tx
            providers._fetch_existing_schemas_in_tx = AsyncMock(return_value={})
            try:
                await providers._commit_aca_batch_group(
                    capture_tx, work_entries, prepared_by_index, owner_role=loader, runtime_roles=()
                )
            finally:
                providers._fetch_existing_schemas_in_tx = orig_fetch
            assert sorted(prepared_by_index) == [0, 1, 2, 3]
            assert [prepared_by_index[idx][1] for idx in range(4)] == [True, False, True, True]
            assert prepared_by_index[1][0] == raced_recipe
        finally:
            holder.close_all()
    finally:
        for schema in reversed(created_schemas):
            await admin_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin_conn.close()


def test_group_aca_commit_batches_balances_large_schemas():
    """Balanced LPT bin-packing spreads largest schemas across distinct writer batches instead of stacking them."""
    entries = [
        (idx, None, (rows, "0" * 64))
        for idx, rows in enumerate([490_000, 490_000, 10_000, 10_000, 10_000, 10_000, 10_000, 10_000])
    ]
    batches = providers._group_aca_commit_batches(entries, max_writers=4)
    loads = sorted((sum(entry[2][0] for entry in batch) for batch in batches), reverse=True)
    assert len(batches) == 4 and loads[0] == 500_000 and loads[1] == 500_000


def _compact_copy_frame(rows: list[tuple[int, int]]) -> bytes:
    buf = bytearray(b"PGCOPY\n\xff\r\n\x00" + struct.pack(">II", 0, 0))
    for ordinal, npi in rows:
        buf.extend(struct.pack(">hIiIq", 2, 4, ordinal, 8, npi))
    buf.extend(struct.pack(">h", -1))
    return bytes(buf)


class _BlockingCapture:
    def __init__(self, native, entered: threading.Event, release: threading.Event, exited: threading.Event):
        self._native = native
        self._entered = entered
        self._release = release
        self._exited = exited

    def feed_shard_copy_bytes(self, sid: int, payload: bytes) -> None:
        self._entered.set()
        self._release.wait(timeout=5.0)
        try:
            self._native.feed_shard_copy_bytes(sid, payload)
        finally:
            self._exited.set()


class _FakeCopyConn:
    def __init__(self, frame: bytes, mode: str, entered: threading.Event, on_ready):
        self._frame = frame
        self._mode = mode
        self._entered = entered
        self._on_ready = on_ready

    async def copy_from_query(self, _query, *_args, output, **kwargs):
        assert kwargs.get("format") == "binary"
        await output(self._frame[:12])
        while not self._entered.is_set():
            await asyncio.sleep(0.005)
        self._on_ready()
        if self._mode == "copy_error":
            raise RuntimeError("synthetic_copy_error")
        if self._mode == "cancel_copy":
            await asyncio.Future()
        if self._mode == "cancel_mid_flush":
            await output(self._frame[12:])


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["copy_error", "cancel_copy", "cancel_mid_flush", "cancel_final_flush"])
async def test_copy_shard_cancellable_drains_blocked_rust_feed_before_exit(monkeypatch, mode):
    """COPY error or cancellation waits for any in-flight feed thread to finish before close_all runs."""
    scanner = providers._native_extension_class("AcaSortedCapture")
    assert scanner is not None
    native = scanner([["k1"]], 1024 * 1024, 1024 * 1024, 1024, 1024 * 1024)
    shard_id = native.open_shard()
    frame = _compact_copy_frame([(0, 1_000_000_001)])
    entered, release, exited = threading.Event(), threading.Event(), threading.Event()
    monkeypatch.setattr(providers, "_ACA_STREAM_BUFFER_BYTES", 8)
    timers: list[threading.Timer] = []
    tasks: list[asyncio.Task] = []

    def _trigger_failure() -> None:
        timer = threading.Timer(0.05, release.set)
        timers.append(timer)
        timer.start()
        if mode != "copy_error":
            asyncio.get_running_loop().call_later(0.01, tasks[0].cancel)

    conn = _FakeCopyConn(frame, mode, entered, _trigger_failure)
    task = asyncio.create_task(
        providers._copy_shard_cancellable(
            conn, "SELECT 1", (), _BlockingCapture(native, entered, release, exited), shard_id
        )
    )
    tasks.append(task)
    try:
        expected_exc = RuntimeError if mode == "copy_error" else asyncio.CancelledError
        with pytest.raises(expected_exc):
            await task
        assert exited.is_set() is True
        native.close_all()
    finally:
        release.set()
        for timer in timers:
            timer.cancel()


def test_aca_sorted_capture_poisons_shard_after_finish_shard():
    """Feeding bytes after finish_shard poisons both later finish_shard and finish."""
    scanner = providers._native_extension_class("AcaSortedCapture")
    assert scanner is not None
    native = scanner([["k1"]], 1024 * 1024, 1024 * 1024, 1024, 1024 * 1024)
    try:
        sid = native.open_shard()
        native.feed_shard_copy_bytes(sid, _compact_copy_frame([(0, 1_000_000_001)]))
        assert native.finish_shard(sid) == 1
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            native.feed_shard_copy_bytes(sid, b"bad")
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            native.finish_shard(sid)
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            native.finish()
    finally:
        native.close_all()


@pytest.mark.asyncio
async def test_aca_sharded_streams_pin_snapshot_across_concurrent_mutation(monkeypatch):
    """Extra ACA shard readers import the coordinator snapshot so concurrent mutations cannot duplicate or drop rows."""
    dsn, source_schema = _test_dsn(), f"aca_snap_{uuid4().hex[:10]}"
    admin_conn = await asyncpg.connect(dsn)
    created_schemas = [source_schema]
    try:
        loader = await admin_conn.fetchval("SELECT current_user")
        await _seed_rich_aca_schema(admin_conn, source_schema)
        descriptors = _rich_aca_descriptors(source_schema, "ed-base")
        created_schemas.extend(_schema_for_descriptor(desc) for desc in descriptors)
        base_reader, capture_tx, counts_by_role = _make_counting_factories(dsn)
        mutation_events: list[bool] = []

        @asynccontextmanager
        async def mutating_reader(*, snapshot_id: str | None = None):
            if snapshot_id is not None and not mutation_events:
                mutation_events.append(True)
                # Move one provider between shards on a separate connection after coordinator snapshot export.
                await admin_conn.execute(
                    f'UPDATE "{source_schema}".plan_npi_raw SET issuer_id = 30002, checksum_network = 201 '
                    "WHERE issuer_id = 30001 AND npi = 1000000000"
                )
            async with base_reader(snapshot_id=snapshot_id) as driver:
                yield driver

        monkeypatch.setattr(inventory, "native_imported_source_reader", mutating_reader)
        monkeypatch.setattr(inventory, "current_source_reader_concurrency", lambda: 4)
        monkeypatch.setattr(providers, "_inspect_aca_raw_scan_profile", AsyncMock(return_value=(10_000, 9_500, True)))
        monkeypatch.setattr(providers, "_ACA_SHARD_MIN_KEYS_PER_WORKER", 1)
        by_index = await providers.prepare_aca_native_provider_batch(
            capture_tx, list(enumerate(descriptors)), owner_role=loader, runtime_roles=(), max_writers=1
        )
        facts = await _collect_capture_facts(admin_conn, by_index, len(descriptors))
        assert counts_by_role["readers"] >= 2 and mutation_events == [True]
        # Issuer 30001 (slot 0) retains 1000000000 and issuer 30002 (slot 1) does NOT see the post-snapshot move.
        slot0_npis = [npi for _key, npi in facts[0][2]]
        slot1_npis = [npi for _key, npi in facts[1][2]]
        assert 1000000000 in slot0_npis and 1000000000 not in slot1_npis
    finally:
        for schema in reversed(created_schemas):
            await admin_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin_conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_stage", ["preflight", "export"])
async def test_aca_snapshot_export_abort_restarts_fresh_single_reader_tx(monkeypatch, fail_stage):
    """Preflight or pg_export_snapshot() PostgresError restarts capture in a fresh single-reader transaction."""
    dsn, source_schema = _test_dsn(), f"aca_expabort_{uuid4().hex[:10]}"
    admin_conn = await asyncpg.connect(dsn)
    created_schemas = [source_schema]
    try:
        loader = await admin_conn.fetchval("SELECT current_user")
        await _seed_rich_aca_schema(admin_conn, source_schema)
        descriptors = _rich_aca_descriptors(source_schema, "ed-base")
        created_schemas.extend(_schema_for_descriptor(desc) for desc in descriptors)
        _base_reader, capture_tx, counts_by_role = _make_counting_factories(dsn)
        abort_flags = [True]

        class _FailingExportConn(asyncpg.Connection):
            async def fetchval(self, query, *args, **kwargs):
                sql_text = str(query).strip()
                matches_stage = (
                    "has_function_privilege" in sql_text
                    if fail_stage == "preflight"
                    else sql_text == "SELECT pg_catalog.pg_export_snapshot()"
                )
                if abort_flags[0] and matches_stage:
                    abort_flags[0] = False
                    return await super().fetchval("SELECT 1 / 0")
                return await super().fetchval(query, *args, **kwargs)

        @asynccontextmanager
        async def failing_export_reader(*, snapshot_id: str | None = None):
            counts_by_role["readers"] += 1
            driver = await asyncpg.connect(dsn, connection_class=_FailingExportConn)
            try:
                async with driver.transaction(isolation="repeatable_read", readonly=True):
                    if snapshot_id is not None:
                        await driver.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                    yield driver
            finally:
                await driver.close()

        monkeypatch.setattr(inventory, "native_imported_source_reader", failing_export_reader)
        monkeypatch.setattr(inventory, "current_source_reader_concurrency", lambda: 4)
        monkeypatch.setattr(providers, "_inspect_aca_raw_scan_profile", AsyncMock(return_value=(10_000, 9_500, True)))
        monkeypatch.setattr(providers, "_ACA_SHARD_MIN_KEYS_PER_WORKER", 1)

        by_index = await providers.prepare_aca_native_provider_batch(
            capture_tx, list(enumerate(descriptors)), owner_role=loader, runtime_roles=(), max_writers=1
        )
        facts = await _collect_capture_facts(admin_conn, by_index, len(descriptors))
        # First reader aborted on preflight/export; second reader revalidated head and captured all 4 slots cleanly.
        assert abort_flags == [False] and counts_by_role["readers"] == 2 and len(facts) == 4 and facts[0][0] == 4
    finally:
        for schema in reversed(created_schemas):
            await admin_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin_conn.close()
