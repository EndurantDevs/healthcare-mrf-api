# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity, cutover, fallback, cancellation, and cleanup tests for parallel office address lookup waves."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_fhir_typed_office_lookup as lookup
from process import network_fhir_typed_office_lookup_parallel as parallel_lookup
from process import network_phase_transactions as phase_tx
from process.network_address_projection import PinnedAddressSource
from process.network_compact_layout import CompactAddressRelation
from process.network_fhir_typed_contract import ADDRESS_FIELDS

pytestmark = pytest.mark.asyncio


def _test_dsn() -> str:
    raw = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not raw:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN not set")
    return raw.replace("postgresql+asyncpg://", "postgresql://", 1)


def _pool_factory(dsn: str, *, max_cap: int = 8):
    @asynccontextmanager
    async def open_pool(*, max_workers: int):
        size = max(1, min(int(max_workers), max_cap))
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=size)
        try:
            yield pool
        finally:
            await pool.close()

    return open_pool


def _canon_address_pairs(count: int) -> list[tuple[tuple[str | None, ...], UUID, str]]:
    import ptg2_address_canon as native

    canon_fn = getattr(native, "canonicalize_address_keys_batch", native.canonicalize_batch)
    raw_rows = [(f"{100 + idx} MAIN ST", None, "BOSTON", "MA", "02110", "US") for idx in range(count)]
    canons = canon_fn(raw_rows)
    address_pairs = []
    for raw_row, entry in zip(raw_rows, canons, strict=True):
        addr_key, ident_key = entry if isinstance(entry, tuple) else (entry["address_key"], entry["identity_key"])
        address_pairs.append((raw_row, UUID(addr_key), ident_key))
    return address_pairs


def _address_tuple(
    location_key: str, prov_id: str, addr_key: UUID, raw_tuple: tuple[str | None, ...], pad_blob: str
) -> tuple:
    return (location_key, "npi", prov_id, int(prov_id), addr_key, "practice", "street", None, *raw_tuple, pad_blob)


def _build_seeded_address_rows(
    pairs: list[tuple[tuple[str | None, ...], UUID, str]],
) -> tuple[list[tuple], list[tuple]]:
    """Build unique, ambiguous, canonical-mismatch, unmatched, and multi-page filler rows."""
    address_rows = []
    office_rows = []
    pad_blob = "p" * 1800
    bad_tuple = ("999 WRONG RD", None, "BOSTON", "MA", "02110", "US")
    for idx, (raw_tuple, addr_key, ident_key) in enumerate(pairs):
        prov_id = str(1_100_000_000 + idx)
        office_rows.append((prov_id, UUID(int=1000 + idx), addr_key, ident_key))
        if idx % 6 == 0:
            address_rows.append(_address_tuple(f"lk-{idx}-a", prov_id, addr_key, raw_tuple, pad_blob))
            address_rows.append(_address_tuple(f"lk-{idx}-b", prov_id, addr_key, raw_tuple, pad_blob))
        elif idx % 6 == 1:
            address_rows.append(_address_tuple(f"lk-{idx}-bad", prov_id, addr_key, bad_tuple, pad_blob))
        elif idx % 6 != 2:
            address_rows.append(_address_tuple(f"lk-{idx}", prov_id, addr_key, raw_tuple, pad_blob))
    for filler_idx in range(60):
        filler_npi = str(9_000_000_000 + filler_idx)
        address_rows.append(
            _address_tuple(f"lk-fill-{filler_idx}", filler_npi, UUID(int=9000 + filler_idx), pairs[0][0], pad_blob)
        )
    return address_rows, office_rows


async def _seed_shared_address_and_offices(conn: asyncpg.Connection, addr_schema: str):
    """Create a multi-page shared address table with unique, ambiguous, and mismatched canonical rows."""
    addr_cols = ", ".join(f"{field} text" for field in ADDRESS_FIELDS)
    await conn.execute(f'CREATE SCHEMA "{addr_schema}"')
    await conn.execute(
        f'CREATE TABLE "{addr_schema}".entity_address_unified ('
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
        "npi bigint NOT NULL, address_key uuid NOT NULL, type text NOT NULL, "
        f"address_precision text NOT NULL, inferred_npi bigint, {addr_cols}, pad text)"
    )
    await conn.execute(f'ALTER TABLE "{addr_schema}".entity_address_unified ALTER COLUMN pad SET STORAGE EXTERNAL')
    await conn.execute(
        f'CREATE INDEX service_address_key_npi ON "{addr_schema}".entity_address_unified (address_key, npi)'
    )
    address_rows, office_rows = _build_seeded_address_rows(_canon_address_pairs(24))
    placeholders = ", ".join(f"${pos}" for pos in range(1, 9 + len(ADDRESS_FIELDS) + 1))
    await conn.executemany(f'INSERT INTO "{addr_schema}".entity_address_unified VALUES ({placeholders})', address_rows)
    await conn.execute(f'ANALYZE "{addr_schema}".entity_address_unified')
    return PinnedAddressSource(addr_schema, "entity_address_unified", "a" * 64), office_rows


async def _prepare_office_workspace(conn: asyncpg.Connection, office_table: str, office_rows) -> None:
    await conn.execute(
        f"CREATE TEMP TABLE {lookup._identifier(office_table)} ("
        "provider_id text NOT NULL, location_id uuid NOT NULL, address_key uuid NOT NULL, "
        "canonical_identity text NOT NULL, PRIMARY KEY(provider_id, location_id))"
    )
    await lookup.create_office_lookup_tables(conn, office_table)
    await conn.executemany(
        f"INSERT INTO pg_temp.{lookup._identifier(office_table)} VALUES ($1, $2, $3, $4)", office_rows
    )


async def _execute_lookup_in_phase(
    conn: asyncpg.Connection,
    address_source: PinnedAddressSource,
    office_table: str,
    office_rows,
    *,
    hold_phase: bool = False,
) -> tuple[list[tuple], bool]:
    phase = phase_tx._phase(conn)
    assert phase is not None
    phase.descriptor = {
        "generation_id": address_source.generation_id,
        "namespace": {"name": address_source.schema_name},
        "table": {"schema_name": address_source.schema_name, "table_name": address_source.table_name},
    }
    if hold_phase:
        phase.held += 1
    try:
        await _prepare_office_workspace(conn, office_table, office_rows)
        async with lookup.typed_office_lookup(conn, [office_table], address_source, owned_workspace=True) as verified:
            verified_rows = await conn.fetch(
                f"SELECT provider_id, address_key, location_key, canonical_identity "
                f"FROM {verified.relation} ORDER BY provider_id, address_key"
            )
        req_rel = "pg_temp." + lookup._identifier(lookup.office_lookup_names(office_table)["office_keys"])
        has_pk = bool(
            await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
                req_rel,
            )
        )
        return [tuple(entry) for entry in verified_rows], has_pk
    finally:
        if hold_phase:
            phase.held -= 1


async def _run_phased_lookup(
    conn: asyncpg.Connection,
    dsn: str,
    address_source: PinnedAddressSource,
    office_table: str,
    office_rows,
    *,
    repin_fn,
    max_cap: int = 8,
    hold_phase: bool = False,
) -> tuple[list[tuple], bool]:
    """Run typed_office_lookup inside a phased transaction with a test pool and repin hook."""
    real_repin = phase_tx._repin
    phase_tx._repin = repin_fn
    try:
        with phase_tx.network_worker_pool_factory(_pool_factory(dsn, max_cap=max_cap)):
            async with phase_tx.phased_transaction(conn):
                return await _execute_lookup_in_phase(
                    conn, address_source, office_table, office_rows, hold_phase=hold_phase
                )
    finally:
        phase_tx._repin = real_repin


async def _run_serial_reference_lookup(
    conn: asyncpg.Connection, address_source: PinnedAddressSource, office_table: str, office_rows
) -> list[tuple]:
    async with conn.transaction():
        await _prepare_office_workspace(conn, office_table, office_rows)
        async with lookup.typed_office_lookup(conn, [office_table], address_source, owned_workspace=True) as verified:
            verified_rows = await conn.fetch(
                f"SELECT provider_id, address_key, location_key, canonical_identity "
                f"FROM {verified.relation} ORDER BY provider_id, address_key"
            )
    return [tuple(entry) for entry in verified_rows]


async def _verify_parallel_scan_cutover(
    monkeypatch,
    conn: asyncpg.Connection,
    dsn: str,
    address_source: PinnedAddressSource,
    office_rows,
    ref_rows: list[tuple],
    recorded_labels: list[str],
    suffix: str,
) -> None:
    """Exercise multi-wave parallel Tid-Range scans across a live->retained rename and max_cap=1 fallback."""
    repin_calls = [0]
    renamed_flags = [False]
    addr_schema = address_source.schema_name

    async def _cutover_repin(_connection, _descriptor):
        repin_calls[0] += 1
        if repin_calls[0] == 2 and not renamed_flags[0]:
            renamed_flags[0] = True
            admin = await asyncpg.connect(dsn)
            try:
                await admin.execute(
                    f'ALTER TABLE "{addr_schema}".entity_address_unified RENAME TO entity_address_unified_retained'
                )
            finally:
                await admin.close()
        table_name = "entity_address_unified_retained" if renamed_flags[0] else "entity_address_unified"
        return CompactAddressRelation(addr_schema, table_name)

    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_CHUNK_BLOCKS", 2)
    monkeypatch.setattr(parallel_lookup, "_MAX_SCAN_WORKERS", 2)
    scan_rows, has_scan_pk = await _run_phased_lookup(
        conn, dsn, address_source, f"off_scan_{suffix}", office_rows, repin_fn=_cutover_repin
    )
    assert scan_rows == ref_rows and has_scan_pk is True
    assert renamed_flags[0] is True and "address_scan_wave" in recorded_labels

    # Also verify worker_count < 2 fallback inside parallel scan waves after _ensure_wave_pin.
    recorded_labels.clear()

    async def _retained_repin(_connection, _descriptor):
        return CompactAddressRelation(addr_schema, "entity_address_unified_retained")

    cap1_scan_rows, has_cap1_scan_pk = await _run_phased_lookup(
        conn, dsn, address_source, f"off_scan_cap1_{suffix}", office_rows, repin_fn=_retained_repin, max_cap=1
    )
    assert cap1_scan_rows == ref_rows and has_cap1_scan_pk is True
    assert recorded_labels == []


async def test_parallel_scan_waves_and_parallel_paged_match_serial_with_cutover(monkeypatch):
    """Parallel Tid-Range scan waves and parallel seq-indexed paged probes match serial output across live cutovers."""
    verifier_cls = lookup._native_office_verifier_cls()
    if verifier_cls is None or not lookup._supports_parallel_scan_shards(verifier_cls):
        pytest.skip("Native parallel scan shards unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    addr_schema = f"par_lookup_addr_{suffix}"
    recorded_labels: list[str] = []
    orig_log = parallel_lookup.log_substep_elapsed

    def _capture(label, elapsed_s, *, outcome="ok", metrics=None):
        recorded_labels.append(label)
        orig_log(label, elapsed_s, outcome=outcome, metrics=metrics)

    monkeypatch.setattr(parallel_lookup, "log_substep_elapsed", _capture)
    monkeypatch.setattr(parallel_lookup, "PAGE_COMMIT_SECONDS", 0.0)
    monkeypatch.setattr(phase_tx, "CUTOVER_GAP_SECONDS", 0.0)
    conn = await asyncpg.connect(dsn)
    try:
        address_source, office_rows = await _seed_shared_address_and_offices(conn, addr_schema)
        ref_rows = await _run_serial_reference_lookup(conn, address_source, f"off_ref_{suffix}", office_rows)
        assert len(ref_rows) == 12
        await _verify_parallel_scan_cutover(
            monkeypatch, conn, dsn, address_source, office_rows, ref_rows, recorded_labels, suffix
        )
        recorded_labels.clear()
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", lookup._DEFAULT_ADDRESS_SCAN_THRESHOLD)
        monkeypatch.setattr(lookup, "_PARALLEL_PAGED_MIN_ROWS", 4)
        monkeypatch.setattr(parallel_lookup, "_PARALLEL_PAGED_CHUNK_ROWS", 6)
        monkeypatch.setattr(parallel_lookup, "_PARALLEL_PAGED_WORKERS", 2)

        async def _retained_repin(_connection, _descriptor):
            return CompactAddressRelation(addr_schema, "entity_address_unified_retained")

        paged_rows, has_paged_pk = await _run_phased_lookup(
            conn, dsn, address_source, f"off_paged_{suffix}", office_rows, repin_fn=_retained_repin
        )
        assert paged_rows == ref_rows and has_paged_pk is True and "address_paged_parallel" in recorded_labels

        recorded_labels.clear()
        held_rows, has_held_pk = await _run_phased_lookup(
            conn, dsn, address_source, f"off_held_{suffix}", office_rows, repin_fn=_retained_repin, hold_phase=True
        )
        cap1_rows, has_cap1_pk = await _run_phased_lookup(
            conn, dsn, address_source, f"off_cap1_{suffix}", office_rows, repin_fn=_retained_repin, max_cap=1
        )
        assert held_rows == ref_rows and has_held_pk is True
        assert cap1_rows == ref_rows and has_cap1_pk is True
        assert recorded_labels == []
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{addr_schema}" CASCADE')
        await conn.close()


async def test_parallel_lookup_worker_error_cleans_up_scratch_schema_and_lock(monkeypatch):
    """A mid-wave worker failure cleans up the committed UNLOGGED scratch schema and releases its advisory lock."""
    verifier_cls = lookup._native_office_verifier_cls()
    if verifier_cls is None or not lookup._supports_parallel_scan_shards(verifier_cls):
        pytest.skip("Native parallel scan shards unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    addr_schema = f"par_lookup_err_{suffix}"
    seen_schemas: list[str] = []
    real_schema_cm = lookup._parallel_lookup_schema

    @asynccontextmanager
    async def _track_schema(connection):
        async with real_schema_cm(connection) as schema_sql:
            if schema_sql is not None:
                seen_schemas.append(schema_sql.strip('"'))
            yield schema_sql

    async def _boom_worker(*_args, **_kwargs):
        raise RuntimeError("wave_worker_boom")

    monkeypatch.setattr(lookup, "_parallel_lookup_schema", _track_schema)
    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_CHUNK_BLOCKS", 2)
    monkeypatch.setattr(parallel_lookup, "_run_scan_shard_worker", _boom_worker)
    conn = await asyncpg.connect(dsn)
    try:
        address_source, office_rows = await _seed_shared_address_and_offices(conn, addr_schema)

        async def _static_repin(_connection, _descriptor):
            return CompactAddressRelation(addr_schema, "entity_address_unified")

        with pytest.raises(RuntimeError, match="wave_worker_boom"):
            await _run_phased_lookup(
                conn, dsn, address_source, f"off_err_{suffix}", office_rows, repin_fn=_static_repin
            )
        assert len(seen_schemas) == 1
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", lookup._identifier(seen_schemas[0])) is True
        probe = await asyncpg.connect(dsn)
        try:
            lock_key = lookup._PARALLEL_LOOKUP_LOCK_PREFIX + seen_schemas[0]
            assert (
                await probe.fetchval(
                    "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
                )
                is True
            )
        finally:
            await probe.close()
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{addr_schema}" CASCADE')
        await conn.close()


async def test_wave_tasks_preserves_parent_cancellation_and_exception_priority():
    """Parent cancellation propagates CancelledError even if cancelled workers raise disconnect noise."""
    started_event = asyncio.Event()

    async def _teardown_noisy_worker():
        started_event.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            raise asyncpg.InterfaceError("connection closed during cancel") from None

    parent = asyncio.create_task(parallel_lookup._run_wave_tasks([_teardown_noisy_worker, _teardown_noisy_worker]))
    await started_event.wait()
    parent.cancel()
    with pytest.raises(asyncio.CancelledError):
        await parent

    cancel_noise = asyncpg.QueryCanceledError("cancelled")
    root_error = ValueError("corrupt_shard")
    fatal_error = KeyboardInterrupt()
    assert parallel_lookup._select_group_exception(ExceptionGroup("g", [cancel_noise, root_error])) is root_error
    assert parallel_lookup._select_group_exception(BaseExceptionGroup("g", [cancel_noise, fatal_error])) is fatal_error


async def test_parallel_paged_decline_reverts_to_serial_scan_threshold(monkeypatch):
    """When parallel paging declines, batches meeting _ADDRESS_SCAN_THRESHOLD fall back to address scan instead of serial paging."""
    verifier_cls = lookup._native_office_verifier_cls()
    if verifier_cls is None or not lookup._supports_parallel_scan_shards(verifier_cls):
        pytest.skip("Native parallel scan shards unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    addr_schema = f"par_lookup_thr_{suffix}"
    recorded_labels: list[str] = []
    orig_lookup_log = lookup.log_substep_elapsed

    def _capture_lookup(label, elapsed_s, *, outcome="ok", metrics=None):
        recorded_labels.append(label)
        orig_lookup_log(label, elapsed_s, outcome=outcome, metrics=metrics)

    monkeypatch.setattr(lookup, "log_substep_elapsed", _capture_lookup)
    monkeypatch.setattr(lookup, "_DEFAULT_ADDRESS_SCAN_THRESHOLD", 10)
    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 10)
    monkeypatch.setattr(lookup, "_PARALLEL_ADDRESS_SCAN_THRESHOLD", 100)
    monkeypatch.setattr(lookup, "_PARALLEL_PAGED_MIN_ROWS", 4)
    monkeypatch.setattr(phase_tx, "CUTOVER_GAP_SECONDS", 0.0)
    conn = await asyncpg.connect(dsn)
    try:
        address_source, office_rows = await _seed_shared_address_and_offices(conn, addr_schema)
        ref_rows = await _run_serial_reference_lookup(conn, address_source, f"off_thr_ref_{suffix}", office_rows)
        recorded_labels.clear()

        async def _static_repin(_connection, _descriptor):
            return CompactAddressRelation(addr_schema, "entity_address_unified")

        fallback_rows, has_pk = await _run_phased_lookup(
            conn, dsn, address_source, f"off_thr_fb_{suffix}", office_rows, repin_fn=_static_repin, max_cap=1
        )
        assert fallback_rows == ref_rows and has_pk is True
        assert "address_scan" in recorded_labels and "address_paged" not in recorded_labels
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{addr_schema}" CASCADE')
        await conn.close()
