# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Stage 2 SQL range partitioning, pipelining, and parallel reader helpers."""

from __future__ import annotations

import asyncio
import gc
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass
from importlib import import_module
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from db.connection import Database
from process import provider_directory_compact_source_completion as compact_completion
from process import provider_directory_content_proof as content_proof
from process import provider_directory_generic_source_adapters as adapters
from process import provider_directory_generic_source_completion as generic_completion
from process import provider_directory_generic_source_policy as policy_scope
from process import provider_directory_generic_source_storage as storage
from process import provider_directory_stage2_parallel as stage2_parallel


@dataclass
class _SessionCounter:
    open_sessions: int = 0
    next_worker_id: int = 0


def _prepared_transition_document_by_field():
    identity_by_field = {
        "dataset_id": "ds-1",
        "endpoint_id": "ep-1",
        "acquisition_root_run_id": "run-1",
        "metadata": {
            "source_ids": ["src-1"],
            "selected_resources": ["Location"],
            "expected_resources": ["Location"],
            "resource_hash_contract": "semantic_content_v4",
        },
    }
    prefix = "pdgs_" + "a" * 32
    prepared_tables_by_kind = {
        "resource_input": {"schema": "source_schema", "name": f"{prefix}_ri"},
        "witness_input": {"schema": "source_schema", "name": f"{prefix}_wi"},
        "resource_aliases": {"schema": "source_schema", "name": f"{prefix}_ra"},
        "resource_reference_sets": {"schema": "source_schema", "name": f"{prefix}_rs"},
        "resource_body_blocks": {"schema": "source_schema", "name": f"{prefix}_rb"},
        "resource_shared_bodies": {"schema": "source_schema", "name": f"{prefix}_sb"},
        "resource_reference_tokens": {"schema": "source_schema", "name": f"{prefix}_rt"},
        "resource_output_aliases": {"schema": "source_schema", "name": f"{prefix}_oa"},
        storage.RESOURCE: {"schema": "source_schema", "name": f"{prefix}_r"},
        **{
            root: {"schema": "source_schema", "name": f"{prefix}_{storage._SUFFIXES[root]}"}
            for root in storage.RELATIONS[1:]
        },
    }
    return {
        "contract": storage.NAMED_COMPACT_CONTRACT,
        "phase": "prepared",
        "payload_format": "provider-directory-shared-bodies-v1",
        "identity": identity_by_field,
        "storage": {"catalog_schema": "catalog", "storage_schema": "source_schema"},
        "ordinal": 3,
        "resets": {},
        "relationship_sha256": None,
        "auxiliary": None,
        "admission": None,
        "tables": prepared_tables_by_kind,
    }


def _fake_location_pages():
    return [
        [
            {
                "resource_type": "Location",
                "resource_id": f"loc-{page_num}-{row_num}",
                "payload_hash": "a" * 64,
                "payload_json_text": "{}",
                "acquired_resource_sha256": None,
            }
            for row_num in range(2)
        ]
        for page_num in range(3)
    ]


def test_tid_page_ranges_cover_every_heap_page_without_gaps():
    assert compact_completion._tid_page_ranges(0, 10) == [(None, None)]
    assert compact_completion._tid_page_ranges(5, 10) == [(None, None)]
    assert compact_completion._tid_page_ranges(10, 10) == [(None, None)]
    assert compact_completion._tid_page_ranges(11, 5) == [(None, 5), (5, 10), (10, None)]
    assert compact_completion._tid_page_ranges(10, 5) == [(None, 5), (5, None)]


def test_tid_range_predicate_builds_clean_tid_bounds():
    assert compact_completion._tid_range_predicate(None, None, 2) == ("", [])
    assert compact_completion._tid_range_predicate(None, 5, 2) == (" AND ctid<$2::text::tid", ["(5,0)"])
    assert compact_completion._tid_range_predicate(5, 10, 2) == (
        " AND ctid>=$2::text::tid AND ctid<$3::text::tid",
        ["(5,0)", "(10,0)"],
    )
    assert compact_completion._tid_range_predicate(10, None, 2) == (" AND ctid>=$2::text::tid", ["(10,0)"])


def test_proof_shard_page_sql_uses_collate_c_and_avoids_null_or():
    first_sql = generic_completion._proof_shard_page_sql('"s"."r"', "resource_id", has_lower=False, has_upper=False)
    bounded_sql = generic_completion._proof_shard_page_sql('"s"."r"', "resource_id", has_lower=True, has_upper=True)
    assert 'resource_type COLLATE "C"=$2::text COLLATE "C"' in first_sql
    assert "IS NULL OR" not in first_sql
    assert 'resource_id COLLATE "C">$3::text COLLATE "C"' in bounded_sql
    assert 'resource_id COLLATE "C"<=$4::text COLLATE "C"' in bounded_sql
    assert "LIMIT $5" in bounded_sql


@pytest.mark.asyncio
async def test_native_content_page_sub_slices_when_total_bytes_exceed_limit(monkeypatch):
    monkeypatch.setattr(content_proof, "MAX_NATIVE_PAGE_BYTES", 500)
    slice_calls = []

    def fake_verifier(native_rows, contract):
        slice_calls.append((len(native_rows), contract))
        runs = [
            (resource_type, f'["{resource_type}","{resource_id}","{payload_hash}"]'.encode(), 1)
            for resource_type, resource_id, payload_hash, _payload, _is_subset in native_rows
        ]
        return runs, []

    resource_rows = [
        {
            "resource_type": "Organization",
            "resource_id": f"org-{row_num}",
            "payload_hash": "a" * 64,
            "payload_json_text": '{"name":"' + ("x" * 20) + '"}',
            "acquired_resource_sha256": None,
        }
        for row_num in range(4)
    ]
    directory = SimpleNamespace(_assert_endpoint_dataset_resource_payload_hash=lambda *args, **kwargs: None)
    runs = await content_proof._verified_content_page(directory, resource_rows, fake_verifier, "semantic_content_v4")
    assert runs is not None
    assert len(slice_calls) > 1
    assert sum(count for _, _, count in runs) == 4


@pytest.mark.asyncio
async def test_pipelined_content_proof_overlaps_fetch_with_verify(monkeypatch):
    """Overlap native page verification with the next single-connection DB fetch."""
    observed_batch_sizes = []
    pages = _fake_location_pages()
    page_cursors = [0]
    loop = asyncio.get_running_loop()
    verify0_entered = asyncio.Event()
    fetch1_entered = threading.Event()

    async def fake_fetch_page(_conn, _dataset_id, batch_size, after_type, after_id, **_kwargs):
        observed_batch_sizes.append(batch_size)
        page_num = page_cursors[0]
        if page_num == 1:
            fetch1_entered.set()
            await asyncio.wait_for(verify0_entered.wait(), timeout=2.0)
        if page_num >= len(pages):
            return []
        page_cursors[0] += 1
        return pages[page_num]

    def fake_verifier(native_rows, _contract):
        if native_rows[0][1] == "loc-0-0":
            loop.call_soon_threadsafe(verify0_entered.set)
            assert fetch1_entered.wait(2.0), "expected fetch of page 1 to overlap verification of page 0"
        runs = [(row[0], f'["{row[0]}","{row[1]}","{row[2]}"]'.encode(), 1) for row in native_rows]
        return runs, []

    monkeypatch.setattr(content_proof, "_native_content_page_verifier", lambda: fake_verifier)
    monkeypatch.setattr(content_proof, "_native_merged_role_encoder", lambda: None)
    directory = SimpleNamespace(
        ENDPOINT_DATASET_HASH_BATCH_SIZE=2,
        _endpoint_dataset_content_page=fake_fetch_page,
        _endpoint_dataset_hash_identity=lambda row: (row["resource_type"], row["resource_id"], row["payload_hash"]),
        _stable_identity_json=lambda identity: f'["{identity[0]}","{identity[1]}","{identity[2]}"]',
        _completed_endpoint_dataset_content_proof=lambda h, c, _by_t, cnt_t: (h.hexdigest(), c, dict(cnt_t)),
    )
    digest, row_count, counts_by_type = await content_proof.endpoint_dataset_content_proof(
        directory,
        None,
        "ds-1",
        ("Location",),
        verify_payload_hashes=True,
        resource_hash_contract="semantic_content_v4",
        resource_relation=None,
    )
    assert row_count == 6 and counts_by_type == {"Location": 6} and len(digest) == 64
    assert observed_batch_sizes == [2, 2, 2, 2]
    assert verify0_entered.is_set() and fetch1_entered.is_set()


@pytest.mark.asyncio
async def test_pipelined_content_proof_retrieves_verify_error_on_fetch_failure(monkeypatch):
    """Retrieve an already-failed verify task cleanly when the overlapping next fetch fails."""
    pages = _fake_location_pages()
    fetch_counts = [0]
    verify_failed = asyncio.Event()
    loop = asyncio.get_running_loop()

    async def fake_fetch_page(_conn, _dataset_id, _batch_size, _after_type, _after_id, **_kwargs):
        fetch_counts[0] += 1
        if fetch_counts[0] == 1:
            return pages[0]
        await asyncio.wait_for(verify_failed.wait(), timeout=2.0)
        await asyncio.sleep(0)
        raise ConnectionError("db_fetch_boom")

    async def failing_offload(_rows, _config):
        verify_failed.set()
        raise RuntimeError("verify_boom")

    monkeypatch.setattr(content_proof, "_native_content_page_verifier", lambda: lambda *_a: ([], []))
    monkeypatch.setattr(content_proof, "_native_merged_role_encoder", lambda: None)
    monkeypatch.setattr(content_proof, "_verify_page_offload", failing_offload)
    unhandled_errors = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _lp, ctx: unhandled_errors.append(ctx))
    try:
        directory = SimpleNamespace(
            ENDPOINT_DATASET_HASH_BATCH_SIZE=2,
            _endpoint_dataset_content_page=fake_fetch_page,
            _endpoint_dataset_hash_identity=lambda row: (row["resource_type"], row["resource_id"], row["payload_hash"]),
            _stable_identity_json=lambda identity: f'["{identity[0]}","{identity[1]}","{identity[2]}"]',
            _completed_endpoint_dataset_content_proof=lambda h, c, _by_t, cnt_t: (h.hexdigest(), c, dict(cnt_t)),
        )
        with pytest.raises(ConnectionError, match="db_fetch_boom"):
            await content_proof.endpoint_dataset_content_proof(
                directory,
                None,
                "ds-1",
                ("Location",),
                verify_payload_hashes=True,
                resource_hash_contract="semantic_content_v4",
                resource_relation=None,
            )
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous_handler)
    assert unhandled_errors == []


@pytest.mark.asyncio
async def test_verify_content_range_python_fallback_returns_compact_runs_only():
    """Verify fallback range rows page-by-page without retaining raw JSON payloads across pages."""
    pages = _fake_location_pages()
    verified_ids = []
    page_indices = [0]

    async def fake_fetch(_sql, *_args):
        idx = page_indices[0]
        page_indices[0] += 1
        return pages[idx] if idx < len(pages) else []

    directory = SimpleNamespace(
        _assert_endpoint_dataset_resource_payload_hash=lambda row, **_kw: verified_ids.append(row["resource_id"]),
        _endpoint_dataset_hash_identity=lambda row: (row["resource_type"], row["resource_id"], row["payload_hash"]),
        _stable_identity_json=lambda identity: f'["{identity[0]}","{identity[1]}","{identity[2]}"]',
    )
    config = content_proof._ProofRunConfig(
        directory=directory,
        dataset_id="ds-1",
        batch_size=2,
        encoder=None,
        verifier=None,
        verify_payload_hashes=True,
        resource_hash_contract="semantic_content_v4",
        resource_relation=("source_schema", "pdgs_x_r"),
    )
    driver = SimpleNamespace(fetch=fake_fetch)
    runs = await content_proof._verify_content_range_on_driver(
        driver,
        '"source_schema"."pdgs_x_r"',
        content_proof._ParallelRangeSpec("Location", None, None),
        config,
    )
    assert len(verified_ids) == 6
    assert all(
        isinstance(family, str) and isinstance(encoded, bytes) and isinstance(count, int)
        for family, encoded, count in runs
    )
    assert all(b"payload_json" not in encoded and b"resourceType" not in encoded for _, encoded, _ in runs)
    assert sum(count for _, _, count in runs) == 6


def test_available_sibling_readers_respects_pool_headroom_and_env(monkeypatch):
    database = Database()
    database.engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: 5, checkedout=lambda: 2, _max_overflow=0))
    factory: Any = SimpleNamespace(transaction=lambda *_a, **_kw: None)
    token = policy_scope._FACTORY.set(factory)
    try:
        monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 8)
        assert stage2_parallel.available_sibling_readers(database, include_primary=True) == 2
        monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 1)
        assert stage2_parallel.available_sibling_readers(database, include_primary=True) == 0
        monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 4)
        assert stage2_parallel.available_sibling_readers(database, include_primary=True) == 2
    finally:
        policy_scope._FACTORY.reset(token)


def _fake_source_tx_factory(counter: _SessionCounter):
    @asynccontextmanager
    async def fake_source_tx(_db, *, isolation="repeatable read"):
        assert isolation == "repeatable read"
        counter.next_worker_id += 1
        worker_id = f"sibling-{counter.next_worker_id}"
        counter.open_sessions += 1
        publisher: Any = SimpleNamespace(connection=worker_id)
        token = policy_scope._PUBLISHER.set(publisher)
        try:
            yield SimpleNamespace(worker_id=worker_id)
        finally:
            policy_scope._PUBLISHER.reset(token)
            counter.open_sessions -= 1

    return fake_source_tx


@pytest.mark.asyncio
async def test_ordered_parallel_source_map_preserves_order_and_cleans_up_on_error(monkeypatch):
    """Verify exact index ordering and zero leaked worker sessions on failure."""
    database = Database()
    database.engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: 8, checkedout=lambda: 1, _max_overflow=0))
    counter = _SessionCounter()
    monkeypatch.setattr(policy_scope, "source_transaction", _fake_source_tx_factory(counter))
    factory: Any = SimpleNamespace(transaction=lambda *_a, **_kw: None)
    token = policy_scope._FACTORY.set(factory)
    try:
        seen_drivers = set()

        async def run_slice(driver, _proxy, slice_num):
            seen_drivers.add(driver)
            await asyncio.sleep(0.01 * (5 - (slice_num % 5)))
            return slice_num * 10

        async with stage2_parallel.ordered_parallel_source_map(
            database, "primary", None, list(range(8)), run_slice, include_primary=True, max_workers=3
        ) as ordered_stream:
            ordered_pairs = [(slot_num, worker_output) async for slot_num, worker_output in ordered_stream]
        assert ordered_pairs == [(slot_num, slot_num * 10) for slot_num in range(8)]
        assert "primary" in seen_drivers and len(seen_drivers) >= 2 and counter.open_sessions == 0

        async def fail_slice(_driver, _proxy, slice_num):
            if slice_num == 2:
                raise ValueError("boom_in_worker")
            await asyncio.sleep(0.05)
            return slice_num

        with pytest.raises(ValueError, match="boom_in_worker"):
            async with stage2_parallel.ordered_parallel_source_map(
                database, "primary", None, list(range(6)), fail_slice, include_primary=True, max_workers=3
            ) as failing_stream:
                collected_entries = [entry async for entry in failing_stream]
                assert collected_entries is not None
        assert counter.open_sessions == 0
    finally:
        policy_scope._FACTORY.reset(token)


def test_transition_candidate_document_accepts_prepared_phase_only():
    old_storage_by_field = {"catalog_schema": "catalog", "storage_schema": "source_schema", "producer": "old"}
    new_storage_by_field = {"catalog_schema": "catalog", "storage_schema": "source_schema", "producer": "new"}
    prepared_doc_by_field = _prepared_transition_document_by_field()
    _raw, projected = storage._transition_candidate_document(
        prepared_doc_by_field, old_storage_by_field, new_storage_by_field
    )
    assert projected["phase"] == "prepared"
    frozen_doc_by_field = {**prepared_doc_by_field, "phase": "ready_for_freeze"}
    with pytest.raises(ValueError, match="binding_changed"):
        storage._transition_candidate_document(frozen_doc_by_field, old_storage_by_field, new_storage_by_field)


def _wire_split_tx_mocks(monkeypatch, directory, database, trace_events):
    binding_by_field = {
        "phase": "prepared",
        "tables": {
            storage.RESOURCE: {"schema": "source_schema", "name": "pdgs_x_r"},
            "resource_output_aliases": {"schema": "source_schema", "name": "pdgs_x_oa"},
        },
    }
    publisher = SimpleNamespace(connection=object(), policy=SimpleNamespace(schema="source_schema"))

    @asynccontextmanager
    async def fake_source_tx(_db, *, isolation="read committed"):
        trace_events.append(("tx_begin", isolation))
        yield SimpleNamespace()
        trace_events.append(("tx_commit", isolation))

    @asynccontextmanager
    async def fake_relation_scope(_db, _dir, _cand):
        trace_events.append(("relation_scope",))
        yield publisher, binding_by_field

    @asynccontextmanager
    async def fake_acquire():
        yield SimpleNamespace()

    async def fake_complete(_db, _dir, _cand, *, rebuild_proof_shards=True):
        trace_events.append(("complete", rebuild_proof_shards))
        return binding_by_field

    async def fake_rebuild(_pub, _bind, _cand, _dir, *, database=None, allow_parallel=False, compact_reader=None):
        trace_events.append(("rebuild", database is not None, allow_parallel))

    async def fake_persist(_conn, _cand, _diag):
        scoped = content_proof._PARALLEL_PROOF_SCOPE.get()
        trace_events.append(("persist", scoped is not None, scoped[1] if scoped else None))
        return (
            "prev",
            SimpleNamespace(dataset_hash="a" * 64, resource_count=2),
            {},
            directory.ENDPOINT_DATASET_VALIDATED,
            [],
        )

    monkeypatch.setattr(directory, "db", database)
    monkeypatch.setattr(database, "acquire", fake_acquire)
    monkeypatch.setattr(policy_scope, "source_transaction", fake_source_tx)
    monkeypatch.setattr(adapters, "require_source_transaction", lambda **_kw: None)
    monkeypatch.setattr(storage, "generic_source_relation_scope", fake_relation_scope)
    monkeypatch.setattr(generic_completion, "complete_generic_source_candidate", fake_complete)
    monkeypatch.setattr(generic_completion, "rebuild_latest_proof_shards_for_binding", fake_rebuild)
    monkeypatch.setattr(generic_completion, "attach_generic_source_candidate", AsyncMock(return_value=None))
    monkeypatch.setattr(directory, "_persist_endpoint_dataset_validation", fake_persist)


@pytest.mark.asyncio
async def test_validate_endpoint_dataset_candidate_splits_tx_for_parallel_readers(monkeypatch):
    """Commit prepared output in Tx 1 before parallel proof rebuild and content proof in Tx 2."""
    monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 2)
    directory = import_module("process.provider_directory_fhir")
    database = Database()
    database.engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: 6, checkedout=lambda: 0, _max_overflow=0))
    trace_events = []
    _wire_split_tx_mocks(monkeypatch, directory, database, trace_events)
    factory: Any = SimpleNamespace(transaction=lambda *_a, **_kw: None)
    token = policy_scope._FACTORY.set(factory)
    try:
        candidate: Any = SimpleNamespace(dataset_id="ds-split", verification_role=None)
        summary_by_field = await directory._validate_endpoint_dataset_candidate(candidate, {})
    finally:
        policy_scope._FACTORY.reset(token)
    assert summary_by_field["validated"] is True
    assert trace_events == [
        ("tx_begin", "repeatable read"),
        ("complete", False),
        ("tx_commit", "repeatable read"),
        ("tx_begin", "repeatable read"),
        ("relation_scope",),
        ("rebuild", True, True),
        ("persist", True, ("source_schema", "pdgs_x_oa")),
        ("tx_commit", "repeatable read"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("contract", [storage.NAMED_COMPACT_CONTRACT, storage.NAMED_ISOLATED_CONTRACT])
@pytest.mark.parametrize("rebuild_proof_shards", [True, False])
async def test_prepared_postal_retry_rebuilds_deferred_proof_shards(monkeypatch, contract, rebuild_proof_shards):
    """Single-tx retries of prepared postal candidates rebuild deferred proof shards before validation."""
    prepared_binding_by_field = {
        "contract": contract,
        "phase": "prepared",
        "identity": {"dataset_id": "ds-retry"},
        "tables": {storage.RESOURCE: {"schema": "source_schema", "name": "pdgs_retry_r"}},
    }
    publisher = SimpleNamespace(connection=SimpleNamespace(), policy=SimpleNamespace(schema="source_schema"))

    @asynccontextmanager
    async def fake_owner_tx(_db):
        yield publisher

    rebuild_mock = AsyncMock()
    monkeypatch.setattr(generic_completion, "source_owner_transaction", fake_owner_tx)
    monkeypatch.setattr(storage, "candidate_identity", lambda *_a: {"dataset_id": "ds-retry"})
    monkeypatch.setattr(storage, "_require_candidate_storage", lambda *_a: None)
    monkeypatch.setattr(storage, "_locked", AsyncMock(return_value=prepared_binding_by_field))
    monkeypatch.setattr(storage, "_verify_tables", AsyncMock())
    monkeypatch.setattr(generic_completion, "_uses_latest_observation_merge", lambda *_a: True)
    monkeypatch.setattr(generic_completion, "_rebuild_latest_proof_shards", rebuild_mock)
    monkeypatch.setattr(compact_completion, "validate_storage", AsyncMock())
    monkeypatch.setattr(compact_completion, "validate_output", AsyncMock())

    completed_binding = await generic_completion.complete_generic_source_candidate(
        object(),
        SimpleNamespace(),
        SimpleNamespace(dataset_id="ds-retry"),
        rebuild_proof_shards=rebuild_proof_shards,
    )
    assert completed_binding == prepared_binding_by_field
    if rebuild_proof_shards:
        rebuild_mock.assert_awaited_once()
    else:
        rebuild_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_stage2_parallel_readers_use_dedicated_readonly_pool_when_available(monkeypatch):
    """Use factory.readonly_transaction and its full reader pool without choking on a 2-slot mutation pool."""
    database = Database()
    database.engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: 5, checkedout=lambda: 0, _max_overflow=0))
    transaction_engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: 2, checkedout=lambda: 1, _max_overflow=0))
    readonly_opens = []

    @asynccontextmanager
    async def fake_readonly_tx(_db, *, isolation="repeatable read"):
        assert isolation == "repeatable read"
        worker_id = f"ro-{len(readonly_opens) + 1}"
        readonly_opens.append(worker_id)
        publisher: Any = SimpleNamespace(connection=worker_id, transaction_isolation=isolation)
        token = policy_scope._PUBLISHER.set(publisher)
        try:
            yield SimpleNamespace(worker_id=worker_id)
        finally:
            policy_scope._PUBLISHER.reset(token)

    @asynccontextmanager
    async def fake_owner_tx(_db):
        yield policy_scope.bound_publisher()

    factory: Any = SimpleNamespace(
        transaction=lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("unexpected mutation pool checkout")),
        readonly_transaction=fake_readonly_tx,
        readonly_pool_size=4,
        _engines={"transaction": transaction_engine},
    )
    monkeypatch.setattr(policy_scope, "source_owner_transaction", fake_owner_tx)
    monkeypatch.setattr(database, "_transaction_binding", lambda: SimpleNamespace(session=SimpleNamespace()))
    token = policy_scope._FACTORY.set(factory)
    try:
        assert stage2_parallel.available_sibling_readers(database, include_primary=False) == 4
        assert stage2_parallel.available_sibling_readers(database, include_primary=True) == 3

        async def worker_fn(driver, _proxy, slot_num):
            await asyncio.sleep(0.01)
            return f"{driver}:{slot_num}"

        async with stage2_parallel.ordered_parallel_source_map(
            database, "primary", None, [0, 1, 2, 3], worker_fn, include_primary=False
        ) as stream:
            outputs = [slot_pair async for slot_pair in stream]
        assert [idx for idx, _ in outputs] == [0, 1, 2, 3]
        assert len(readonly_opens) == 4
        assert all(worker_tag.startswith("ro-") for _, worker_tag in outputs)
    finally:
        policy_scope._FACTORY.reset(token)


def _v1_compact_record(resource_id: str, **overrides: Any) -> dict[str, Any]:
    return {
        "dataset_id": "ds-1",
        "resource_type": "PractitionerRole",
        "resource_id": resource_id,
        "payload_hash": "a" * 64,
        "acquired_resource_sha256": None,
        "restore_resource_id": False,
        "service_field_state": 0,
        "provenance_json": "{}",
        "payload_text": "{}",
        "network_field_state": 0,
        "network_token_ids": None,
        "canonical_refs": None,
        "fallback_refs": None,
        **overrides,
    }


def test_compact_resource_reader_assembles_shared_body_v1():
    """Verify exact JSON assembly and missing-token filtering for shared-bodies-v1."""
    import json
    from uuid import UUID

    from process import provider_directory_compact_reader as compact_reader

    v1_reader = compact_reader.CompactResourceReader(
        schema_name="source_schema",
        resource_name="pdgs_a_r",
        dataset_id="ds-1",
        is_v2=False,
        output_aliases='"source_schema"."pdgs_a_oa"',
        body_blocks='"source_schema"."pdgs_a_rb"',
        shared_bodies='"source_schema"."pdgs_a_sb"',
        reference_sets='"source_schema"."pdgs_a_rs"',
        token_json_by_id={1: '"Organization/net-1"', 2: '"HealthcareService/svc-2"'},
    )
    assert v1_reader.is_matching_target("ds-1", ("source_schema", "pdgs_a_r"))
    assert not v1_reader.is_matching_target("ds-2", ("source_schema", "pdgs_a_r"))
    assert "pdgs_a_rt" not in v1_reader.range_page_sql(has_lower=True, has_upper=True)
    assert "pdgs_a_rt" not in v1_reader.dataset_page_sql(has_cursor=True)

    svc_uuid = UUID("00112233-4455-6677-8899-aabbccddeeff")
    v1_row = v1_reader.assemble_row(
        _v1_compact_record(
            "role-1",
            restore_resource_id=True,
            service_field_state=2,
            provenance_json='{"source_url":"https://example.test/r"}',
            payload_text='{"active":true}',
            network_field_state=2,
            network_token_ids=[1],
            canonical_refs=[svc_uuid],
        ),
        payload_key="payload_json",
    )
    assert v1_row is not None
    assert json.loads(v1_row["payload_json"]) == {
        "active": True,
        "source_url": "https://example.test/r",
        "resource_id": "role-1",
        "healthcare_service_refs": ["HealthcareService/00112233445566778899aabbccddeeff"],
        "network_refs": ["Organization/net-1"],
    }
    missing_row = v1_reader.assemble_row(
        _v1_compact_record("role-missing", network_field_state=2, network_token_ids=[999]),
        payload_key="payload_json",
    )
    assert missing_row is None


def test_compact_resource_reader_assembles_compact_v2():
    """Verify exact JSON assembly and URL restoration for compact-v2."""
    import json

    from process import provider_directory_compact_reader as compact_reader

    v2_reader = compact_reader.CompactResourceReader(
        schema_name="source_schema",
        resource_name="pdgs_b_r",
        dataset_id="ds-2",
        is_v2=True,
        output_aliases='"source_schema"."pdgs_b_oa"',
        body_blocks='"source_schema"."pdgs_b_rb"',
        shared_bodies='"source_schema"."pdgs_b_sb"',
        reference_sets='"source_schema"."pdgs_b_rs"',
        token_json_by_id={
            1: '"Organization/net-1"',
            2: '"HealthcareService/svc-2"',
            3: '"https://example.test/fhir"',
        },
        token_text_by_id={1: "Organization/net-1", 2: "HealthcareService/svc-2", 3: "https://example.test/fhir"},
    )
    v2_row = v2_reader.assemble_row(
        {
            "dataset_id": "ds-2",
            "resource_type": "PractitionerRole",
            "resource_id": "role-2",
            "payload_hash": "b" * 64,
            "acquired_resource_sha256": None,
            "restore_resource_id": True,
            "url_prefix_token_id": 3,
            "url_restore_mask": 3,
            "service_field_state": 2,
            "network_field_state": 1,
            "payload_text": "{}",
            "provenance_json": "{}",
            "service_token_ids": [2],
            "network_token_ids": None,
        },
        payload_key="payload_json_text",
    )
    assert v2_row is not None
    assert json.loads(v2_row["payload_json_text"]) == {
        "resource_id": "role-2",
        "resource_url": "https://example.test/fhir/PractitionerRole/role-2",
        "fhir_self_url": "https://example.test/fhir/PractitionerRole/role-2",
        "healthcare_service_refs": ["HealthcareService/svc-2"],
        "network_refs": None,
    }


@pytest.mark.asyncio
async def test_load_compact_resource_reader_respects_token_cap(monkeypatch):
    """Return None safely above token cap and skip duplicate load when explicit None is passed."""
    from process import provider_directory_compact_reader as compact_reader

    binding = _prepared_transition_document_by_field()
    fake_conn = SimpleNamespace(
        fetch=AsyncMock(return_value=[{"token_id": 1, "reference_text": "a"}, {"token_id": 2, "reference_text": "b"}])
    )
    assert (
        await compact_reader.load_compact_resource_reader(fake_conn, "source_schema", binding, "ds-1", max_tokens=1)
        is None
    )
    loaded = await compact_reader.load_compact_resource_reader(
        fake_conn, "source_schema", binding, "ds-1", max_tokens=2
    )
    assert loaded is not None
    assert len(loaded.token_json_by_id) == 2
    assert generic_completion._PROOF_SHARD_REBUILD_ROWS == 5_000

    load_spy = AsyncMock()
    monkeypatch.setattr(compact_reader, "load_compact_resource_reader", load_spy)
    monkeypatch.setattr(generic_completion, "_uses_latest_observation_merge", lambda *_a: True)
    monkeypatch.setattr(generic_completion, "_rebuild_latest_proof_shards", AsyncMock())
    publisher = SimpleNamespace(connection=fake_conn, policy=SimpleNamespace(schema="source_schema"))
    await generic_completion.rebuild_latest_proof_shards_for_binding(
        publisher, binding, SimpleNamespace(dataset_id="ds-1"), SimpleNamespace(), compact_reader=None
    )
    load_spy.assert_not_awaited()


@pytest.mark.asyncio
async def test_load_compact_resource_reader_batches_keyset_pages():
    """Stream tokens in bounded keyset pages, enforce exact token cap, and omit duplicate text map."""
    from process import provider_directory_compact_reader as compact_reader

    assert compact_reader.MAX_IN_MEMORY_REFERENCE_TOKENS == 5_000_000
    binding_by_field = {**_prepared_transition_document_by_field(), "payload_format": "provider-directory-compact-v2"}
    all_rows = [
        {"token_id": 1, "reference_text": "Organization/net-1"},
        {"token_id": 2, "reference_text": "HealthcareService/svc-2"},
        {"token_id": 3, "reference_text": "https://example.test/fhir"},
        {"token_id": 4, "reference_text": "HealthcareService/svc-4"},
    ]

    def _paged_conn(source_rows):
        queries = []

        async def _fetch(sql, *args):
            queries.append((sql, args))
            if "token_id>$2" in sql:
                after_id, limit = args[1], args[2]
                return [row for row in source_rows if row["token_id"] > after_id][:limit]
            return source_rows[: args[1]]

        return SimpleNamespace(fetch=_fetch), queries

    exact_conn, exact_queries = _paged_conn(all_rows)
    reader = await compact_reader.load_compact_resource_reader(
        exact_conn, "source_schema", binding_by_field, "ds-2", max_tokens=4, batch_size=2
    )
    assert reader is not None
    assert reader.token_text_by_id is None
    assert len(reader.token_json_by_id) == 4
    assert len(exact_queries) == 3

    over_conn, _ = _paged_conn(all_rows)
    assert (
        await compact_reader.load_compact_resource_reader(
            over_conn, "source_schema", binding_by_field, "ds-2", max_tokens=3, batch_size=2
        )
        is None
    )

    short_conn, short_queries = _paged_conn(all_rows[:3])
    short_reader = await compact_reader.load_compact_resource_reader(
        short_conn, "source_schema", binding_by_field, "ds-2", max_tokens=5, batch_size=2
    )
    assert short_reader is not None and len(short_reader.token_json_by_id) == 3 and len(short_queries) == 2

    empty_conn, _ = _paged_conn([])
    empty_reader = await compact_reader.load_compact_resource_reader(
        empty_conn, "source_schema", binding_by_field, "ds-2", max_tokens=2, batch_size=2
    )
    assert empty_reader is not None and empty_reader.token_json_by_id == {}


def test_compact_resource_reader_caches_v2_url_prefix_and_sets():
    """Decode compact-v2 URL prefixes lazily from token_json_by_id and cache encoded reference sets safely."""
    import json

    from process import provider_directory_compact_reader as compact_reader

    reader = compact_reader.CompactResourceReader(
        schema_name="source_schema",
        resource_name="pdgs_b_r",
        dataset_id="ds-2",
        is_v2=True,
        output_aliases='"source_schema"."pdgs_b_oa"',
        body_blocks='"source_schema"."pdgs_b_rb"',
        shared_bodies='"source_schema"."pdgs_b_sb"',
        reference_sets='"source_schema"."pdgs_b_rs"',
        token_json_by_id={
            2: '"HealthcareService/svc-2"',
            3: '"https://example.test/fhir"',
            4: '"HealthcareService/svc-4"',
        },
    )
    base_row_by_field = {
        "dataset_id": "ds-2",
        "resource_type": "PractitionerRole",
        "resource_id": "role-1",
        "payload_hash": "c" * 64,
        "acquired_resource_sha256": None,
        "restore_resource_id": False,
        "url_prefix_token_id": 3,
        "url_restore_mask": 1,
        "service_field_state": 2,
        "network_field_state": 0,
        "service_set_id": 10,
        "network_set_id": None,
        "payload_text": "{}",
        "provenance_json": "{}",
        "service_token_ids": [2, 4],
        "network_token_ids": None,
    }
    assert reader.assemble_row(base_row_by_field, payload_key="payload_json_text") is not None
    second = reader.assemble_row({**base_row_by_field, "resource_id": "role-2"}, payload_key="payload_json_text")
    assert second is not None
    assert json.loads(second["payload_json_text"]) == {
        "resource_url": "https://example.test/fhir/PractitionerRole/role-2",
        "healthcare_service_refs": ["HealthcareService/svc-2", "HealthcareService/svc-4"],
    }
    assert reader._url_prefix_by_id == {3: "https://example.test/fhir"}
    assert 10 in reader._encoded_set_by_id
    for patch_by_field in (
        {"url_prefix_token_id": None},
        {"url_prefix_token_id": 99},
        {"service_token_ids": None},
        {"service_set_id": 11, "service_token_ids": [99]},
    ):
        assert reader.assemble_row({**base_row_by_field, **patch_by_field}, payload_key="payload_json_text") is None
    assert 11 not in reader._encoded_set_by_id


def test_store_bounded_clears_before_exceeding_capacity():
    """Clear bounded compact-reader lookup caches once full so memory stays capped."""
    from process import provider_directory_compact_reader as compact_reader

    bounded_by_id: dict[int, str] = {}
    compact_reader._store_bounded(bounded_by_id, 1, "one", 2)
    compact_reader._store_bounded(bounded_by_id, 2, "two", 2)
    compact_reader._store_bounded(bounded_by_id, 3, "three", 2)
    assert bounded_by_id == {3: "three"}


@pytest.mark.asyncio
async def test_frozen_reader_pool_scope_drives_parallel_tasks_and_ordered_map():
    """Drive Stage 3 parallel task and ordered-map execution via frozen_reader_pool_scope without Database."""
    opened_workers = []

    @asynccontextmanager
    async def connect_readonly():
        worker_id = f"frozen-{len(opened_workers) + 1}"
        opened_workers.append(worker_id)
        yield worker_id

    assert not stage2_parallel.has_frozen_reader_pool()
    with stage2_parallel.frozen_reader_pool_scope(connect_readonly, max_workers=4):
        assert stage2_parallel.has_frozen_reader_pool()
        assert stage2_parallel.available_sibling_readers(None, include_primary=True) == 3
        assert stage2_parallel.available_sibling_readers(None, include_primary=False) == 4

        async def task_worker(conn, slice_value):
            await asyncio.sleep(0.01)
            return f"{conn}:{slice_value}"

        task_outputs = await stage2_parallel.run_source_reader_tasks(
            None, "primary", list(range(8)), task_worker, include_primary=True
        )
        assert len(task_outputs) == 8
        assert any(output.startswith("frozen-") for output in task_outputs)

        async def map_worker(conn, _proxy, slice_value):
            await asyncio.sleep(0.01)
            return conn, slice_value * 10

        ordered_items = []
        map_workers = set()
        async with stage2_parallel.ordered_parallel_source_map(
            None, "primary", None, list(range(6)), map_worker, include_primary=False, max_in_flight=4
        ) as ordered_stream:
            async for slot_index, (conn, scaled_value) in ordered_stream:
                map_workers.add(conn)
                ordered_items.append((slot_index, scaled_value))
        assert ordered_items == [(i, i * 10) for i in range(6)]
        assert "primary" not in map_workers and len(map_workers) >= 2
    assert not stage2_parallel.has_frozen_reader_pool()


def test_compact_identity_and_serving_helpers_skip_views_for_compact_bindings():
    """Resolve compact views to backing alias/shared-body heaps and fall back safely otherwise."""
    from importlib import import_module

    from process import provider_directory_compact_reader as compact_reader
    from process import provider_directory_generic_source_storage as generic_storage

    fhir = import_module("process.provider_directory_fhir")

    binding = _prepared_transition_document_by_field()
    prefix = "pdgs_" + "a" * 32
    resource_ref = f'"source_schema"."{prefix}_r"'
    alias_ref = f'"source_schema"."{prefix}_oa"'
    assert compact_reader.is_compact_resource_view(binding, generic_storage.RESOURCE)
    assert compact_reader.is_compact_resource_view(binding, "resource_input")
    assert not compact_reader.is_compact_resource_view(binding, "resource_output_aliases")
    assert compact_reader.compact_identity_relation("source_schema", binding) == alias_ref

    non_compact_by_field = {**binding, "contract": generic_storage.NAMED_ISOLATED_CONTRACT}
    assert not compact_reader.is_compact_resource_view(non_compact_by_field, generic_storage.RESOURCE)
    assert compact_reader.compact_identity_relation("source_schema", non_compact_by_field) == resource_ref

    with compact_reader.compact_serving_scope("source_schema", binding):
        assert compact_reader.compact_serving_identity_relation(resource_ref) == alias_ref
        assert compact_reader.compact_serving_identity_relation('"other"."table"') == '"other"."table"'
        aff_sql = fhir._affiliation_org_source_ctes('"source_schema"."ds"', resource_ref, "")
        assert alias_ref in aff_sql and f'"source_schema"."{prefix}_sb"' in aff_sql
        assert resource_ref not in aff_sql and f"{prefix}_rt" not in aff_sql
        net_sql = fhir._network_plan_source_ctes('"source_schema"."ds"', resource_ref, "")
        assert f"FROM {alias_ref} AS resource" in net_sql

    v2_binding_by_field = {**binding, "payload_format": "provider-directory-compact-v2"}
    with compact_reader.compact_serving_scope("source_schema", v2_binding_by_field):
        v2_sql = fhir._affiliation_org_source_ctes('"source_schema"."ds"', resource_ref, "")
        assert "sb.bodies[a.shared_body_ordinal + 1]" in v2_sql and f"{prefix}_rb" not in v2_sql

    assert compact_reader.compact_affiliation_org_source_ctes('"source_schema"."ds"', resource_ref, "") is None


@pytest.mark.asyncio
async def test_idle_timeout_guards_stage2_and_stage3(monkeypatch):
    """Disable idle-in-transaction timeouts across Stage 2 split/sibling tx and Stage 3 frozen readers."""
    active_conn = SimpleNamespace(is_in_transaction=lambda: True, execute=AsyncMock())
    idle_conn = SimpleNamespace(is_in_transaction=lambda: False, execute=AsyncMock())
    await stage2_parallel.disable_idle_in_transaction_timeout(active_conn)
    await stage2_parallel.disable_idle_in_transaction_timeout(idle_conn)
    await stage2_parallel.disable_idle_in_transaction_timeout(object())
    active_conn.execute.assert_awaited_once_with("SET LOCAL idle_in_transaction_session_timeout = '0'")
    idle_conn.execute.assert_not_awaited()

    monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 2)
    directory = import_module("process.provider_directory_fhir")
    database = Database()
    database.engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: 6, checkedout=lambda: 0, _max_overflow=0))
    trace_events = []
    _wire_split_tx_mocks(monkeypatch, directory, database, trace_events)
    tx_conns = []

    @asynccontextmanager
    async def tx_with_publisher(_db, *, isolation="read committed"):
        conn = SimpleNamespace(is_in_transaction=lambda: True, execute=AsyncMock())
        tx_conns.append(conn)
        publisher: Any = SimpleNamespace(connection=conn, transaction_isolation=isolation)
        pub_token = policy_scope._PUBLISHER.set(publisher)
        try:
            yield SimpleNamespace()
        finally:
            policy_scope._PUBLISHER.reset(pub_token)

    monkeypatch.setattr(policy_scope, "source_transaction", tx_with_publisher)
    factory: Any = SimpleNamespace(transaction=lambda *_a, **_kw: None)
    token = policy_scope._FACTORY.set(factory)
    try:
        candidate: Any = SimpleNamespace(dataset_id="ds-timeout", verification_role=None)
        await directory._validate_endpoint_dataset_candidate(candidate, {})
    finally:
        policy_scope._FACTORY.reset(token)
    assert len(tx_conns) == 2
    for conn in tx_conns:
        conn.execute.assert_awaited_once_with("SET LOCAL idle_in_transaction_session_timeout = '0'")

    frozen_conns = []

    @asynccontextmanager
    async def connect_readonly():
        conn = SimpleNamespace(is_in_transaction=lambda: True, execute=AsyncMock())
        frozen_conns.append(conn)
        yield conn

    with stage2_parallel.frozen_reader_pool_scope(connect_readonly, max_workers=2):
        await stage2_parallel.run_source_reader_tasks(
            None, SimpleNamespace(), [1, 2], lambda _c, v: asyncio.sleep(0, result=v), include_primary=True
        )
    assert frozen_conns
    for conn in frozen_conns:
        conn.execute.assert_awaited_once_with("SET LOCAL idle_in_transaction_session_timeout = '0'")
