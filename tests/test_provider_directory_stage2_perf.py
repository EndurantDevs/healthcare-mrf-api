# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit parity, tamper, and progress-visibility tests for FHIR Stage 2 optimizations."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
from types import SimpleNamespace

import pytest

from process import live_progress
from process import provider_directory_proof_fast as proof_fast
from process import provider_directory_proof_store as proof_store
from process import provider_directory_stage2_progress as stage2_progress
from process import provider_directory_uhc_scan as uhc_scan
from process.provider_directory_organization_hash import composed_organization_semantic_sha256
from process.provider_directory_resource_hash import composed_practitioner_semantic_sha256

_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


def test_encode_identity_triple_matches_stable_json_including_control_chars():
    """Verify fast ASCII identity triple encoding matches canonical json.dumps byte-for-byte."""
    payload_hash = hashlib.sha256(b"payload").hexdigest()
    samples = [
        ("Organization", "org-123.abc_9"),
        ("Location", "loc\x7fdel"),
        ("Practitioner", 'prac"quote\\slash'),
        ("PractitionerRole", "role/with/slash"),
        ("InsurancePlan", "plan café"),
    ]
    for resource_type, resource_id in samples:
        fast_bytes = proof_fast.encode_identity_triple(
            resource_type, resource_id, payload_hash, proof_store._stable_json
        )
        expected_bytes = proof_store._stable_json([resource_type, resource_id, payload_hash]).encode()
        assert fast_bytes == expected_bytes


def test_composed_hash_fast_matches_practitioner_and_organization_helpers():
    """Verify composed_hash_fast equals canonical JSON SHA-256 across empty and multi-hash lists."""
    base_hash = hashlib.sha256(b"base").hexdigest()
    digest_a = hashlib.sha256(b"a").hexdigest()
    digest_b = hashlib.sha256(b"b").hexdigest()
    for name_hashes in ([], [digest_a], sorted([digest_a, digest_b])):
        fast_digest = proof_fast.composed_hash_fast(base_hash, name_hashes)
        assert fast_digest == composed_practitioner_semantic_sha256(base_hash, name_hashes)
        assert fast_digest == composed_organization_semantic_sha256(base_hash, name_hashes)


def test_is_canonical_hash_list_enforces_strict_ascending_lowercase_hex():
    """Reject uppercase, duplicates, descending order, short digests, and non-list values."""
    low = "0" * 64
    high = "a" * 64
    assert proof_fast.is_canonical_hash_list([], _HASH_RE) is True
    assert proof_fast.is_canonical_hash_list([low], _HASH_RE) is True
    assert proof_fast.is_canonical_hash_list([low, high], _HASH_RE) is True
    assert proof_fast.is_canonical_hash_list([low, low], _HASH_RE) is False
    assert proof_fast.is_canonical_hash_list([high, low], _HASH_RE) is False
    assert proof_fast.is_canonical_hash_list(["A" * 64], _HASH_RE) is False
    assert proof_fast.is_canonical_hash_list(["0" * 63], _HASH_RE) is False
    assert proof_fast.is_canonical_hash_list("not-a-list", _HASH_RE) is False


def test_ordered_disjoint_shard_ids():
    """Order strictly disjoint ASCII-key shard headers and return None on touch, overlap, or escapes."""
    digest = "1" * 64
    disjoint_headers = [
        {
            "shard_id": "s-2",
            "first_identity_json": json.dumps(["Organization", "org-2", digest]),
            "last_identity_json": json.dumps(["Organization", "org-5", digest]),
        },
        {
            "shard_id": "s-1",
            "first_identity_json": json.dumps(["Location", "loc-1", digest]),
            "last_identity_json": json.dumps(["Location", "loc-9", digest]),
        },
        {
            "shard_id": "s-3",
            "first_identity_json": json.dumps(["Organization", "org-6", digest]),
            "last_identity_json": json.dumps(["Practitioner", "prac-1", digest]),
        },
    ]
    assert proof_fast.ordered_disjoint_shard_ids(proof_store, disjoint_headers) == ["s-1", "s-2", "s-3"]
    assert proof_fast.ordered_disjoint_shard_ids(proof_store, []) is None

    touching_headers = [
        disjoint_headers[0],
        {
            "shard_id": "s-touch",
            "first_identity_json": json.dumps(["Organization", "org-5", digest]),
            "last_identity_json": json.dumps(["Organization", "org-7", digest]),
        },
    ]
    assert proof_fast.ordered_disjoint_shard_ids(proof_store, touching_headers) is None

    non_simple_headers = [
        {
            "shard_id": "s-slash",
            "first_identity_json": json.dumps(["Location", "loc/1", digest]),
            "last_identity_json": json.dumps(["Location", "loc/2", digest]),
        }
    ]
    assert proof_fast.ordered_disjoint_shard_ids(proof_store, non_simple_headers) is None


@pytest.mark.asyncio
async def test_stage2_progress_scope_throttles_forces_and_advances_movement_signature(caplog):
    """Throttle repeat labels, emit forced/label transitions, and advance live_progress movement."""
    observed_updates: list[tuple[str, dict[str, int]]] = []
    test_logger = logging.getLogger("tests.stage2_progress")

    async def _on_progress(label: str, counters_by_name: dict[str, int]) -> None:
        observed_updates.append((label, counters_by_name))

    with caplog.at_level(logging.INFO, logger=test_logger.name):
        with stage2_progress.stage2_progress_scope(_on_progress, min_interval_seconds=60.0):
            assert stage2_progress.has_stage2_progress_scope() is True
            await stage2_progress.emit_stage2_progress(
                "proof_merge:load",
                counters_by_name={"proof_shards_loaded": 10},
                logger=test_logger,
                log_message="loaded 10",
            )
            await stage2_progress.emit_stage2_progress(
                "proof_merge:load",
                counters_by_name={"proof_shards_loaded": 20},
                logger=test_logger,
                log_message="suppressed 20",
            )
            await stage2_progress.emit_stage2_progress(
                "proof_merge:spool",
                counters_by_name={"proof_shards_loaded": 5},
                logger=test_logger,
                log_message="spooling",
            )
            await stage2_progress.emit_stage2_progress(
                "proof_merge:spool",
                is_forced=True,
                counters_by_name={"proof_shards_loaded": 30},
            )

    assert stage2_progress.has_stage2_progress_scope() is False
    assert [label for label, _ in observed_updates] == ["proof_merge:load", "proof_merge:spool", "proof_merge:spool"]
    assert observed_updates[0][1] == {"stage2_updates": 1, "proof_shards_loaded": 10}
    assert observed_updates[1][1] == {"stage2_updates": 2, "proof_shards_loaded": 10}
    assert observed_updates[2][1] == {"stage2_updates": 3, "proof_shards_loaded": 30}
    assert "loaded 10" in caplog.text
    assert "suppressed 20" not in caplog.text
    assert "spooling" in caplog.text

    first_counters = stage2_progress.merged_progress_counters(
        {"Organization": 50}, 0, 1, {"stage2_counters": observed_updates[0][1]}
    )
    second_counters = stage2_progress.merged_progress_counters(
        {"Organization": 50}, 0, 1, {"stage2_counters": observed_updates[1][1]}
    )
    sig_first = live_progress._movement_signature(
        {"phase": "provider-directory importing resources", "done": 0, "total": 1, "counters": first_counters}
    )
    sig_second = live_progress._movement_signature(
        {"phase": "provider-directory importing resources", "done": 0, "total": 1, "counters": second_counters}
    )
    assert sig_first != sig_second


@pytest.mark.asyncio
async def test_missing_references_since_honors_monkeypatched_missing_references(monkeypatch):
    """Respect monkeypatched uhc_scan.missing_references hooks in unit tests."""
    calls: list[str] = []

    async def _fake_missing(_directory, dataset_id, _fields_by_source):
        calls.append(dataset_id)
        return [("Organization", "org-missing")]

    monkeypatch.setattr(uhc_scan, "missing_references", _fake_missing)
    missing_keys, watermark = await uhc_scan.missing_references_since(SimpleNamespace(), "ds-1", {}, watermark=None)
    assert missing_keys == [("Organization", "org-missing")]
    assert watermark is None
    assert calls == ["ds-1"]


def test_proof_fast_verified_spool_rejects_tampered_spool_file(tmp_path):
    """Detect on-disk tampering of prevalidated spool runs via per-file SHA-256 verification."""
    record_spool = proof_store._RecordSpool(tmp_path / "records")
    npi_spool = proof_store._RecordSpool(tmp_path / "npis")
    record_spool.directory.mkdir()
    npi_spool.directory.mkdir()
    digest = "a" * 64
    line = json.dumps(["Location", "loc-1", digest, "", 0, 0, 0], separators=(",", ":")).encode()
    record_spool.add(line)
    record_spool.flush()
    spool_file = record_spool.paths[0]
    mutated = spool_file.read_bytes().replace(b"loc-1", b"loc-2")
    spool_file.write_bytes(mutated)

    with pytest.raises(proof_store.ProviderDirectoryProofStoreError, match="spool framing changed"):
        proof_fast.complete_spools_verified_sync(
            proof_store, record_spool, npi_spool, threading.Event(), is_spool_prevalidated=True
        )


class _FakeInventoryConnection:
    def __init__(self, rows_to_return):
        self._rows = rows_to_return

    async def all(self, _sql, **_params):
        return list(self._rows)


def _sample_precomputed_proof(sentinel_proof):
    return proof_fast.PrecomputedStoredProof(
        schema="source_schema",
        dataset_id="ds-1",
        endpoint_id="ep-1",
        acquisition_root_run_id="run-1",
        source_ids=("src-1",),
        selected_resources=("Organization",),
        proof_resource_scope=("Organization",),
        expected_resource_hash_contract="v4",
        expected_semantic_projection_as_of="2026-11-14",
        shard_inventory=(("shard-1", "a" * 64, "b" * 64, 128),),
        proof=sentinel_proof,
    )


@pytest.mark.asyncio
async def test_match_precomputed_stored_proof_checks_lineage_and_inventory():
    """Reuse precomputed proof only when lineage, contract, and locked shard inventory match."""
    sentinel_proof = SimpleNamespace(dataset_hash="c" * 64)
    lineage = SimpleNamespace(
        dataset_id="ds-1",
        endpoint_id="ep-1",
        acquisition_root_run_id="run-1",
        source_ids=("src-1",),
        selected_resources=("Organization",),
        proof_resource_scope=("Organization",),
    )
    options = SimpleNamespace(
        proof_table=None, expected_resource_hash_contract="v4", expected_semantic_projection_as_of="2026-11-14"
    )
    matching_conn = _FakeInventoryConnection(
        [{"shard_id": "shard-1", "input_sha256": "a" * 64, "artifact_sha256": "b" * 64, "artifact_byte_count": 128}]
    )
    mismatched_conn = _FakeInventoryConnection(
        [{"shard_id": "shard-1", "input_sha256": "f" * 64, "artifact_sha256": "b" * 64, "artifact_byte_count": 128}]
    )
    with proof_fast.precomputed_stored_proof_scope(_sample_precomputed_proof(sentinel_proof)):
        assert (
            await proof_fast.match_precomputed_stored_proof(
                matching_conn, '"source_schema"."proof"', "source_schema", lineage, options
            )
            is sentinel_proof
        )
        assert (
            await proof_fast.match_precomputed_stored_proof(
                mismatched_conn, '"source_schema"."proof"', "source_schema", lineage, options
            )
            is None
        )
        v3_options = SimpleNamespace(
            proof_table=None, expected_resource_hash_contract="v3", expected_semantic_projection_as_of="2026-11-14"
        )
        assert (
            await proof_fast.match_precomputed_stored_proof(
                matching_conn, '"source_schema"."proof"', "source_schema", lineage, v3_options
            )
            is None
        )


@pytest.mark.asyncio
async def test_phase_key_throttling_and_run_wide_counter_across_scopes():
    """Throttle dynamic count labels via phase_key, clear current_resources, and increment run-wide updates."""
    shared_counters_by_name: dict[str, int] = {}
    groups_by_key: dict[int, dict] = {
        1: {
            "current_resource": "Endpoint",
            "current_resources": ["Endpoint", "Organization"],
            "started_monotonic": 0.0,
            "resource_started_monotonic": 0.0,
        }
    }
    emitted_labels: list[str] = []

    async def _on_update(label: str, incoming_by_name: dict[str, int]) -> None:
        stage2_progress.update_active_group_stage2(
            groups_by_key,
            1,
            [],
            label,
            now_iso="2026-12-07T00:00:00Z",
            now_monotonic=1.0,
            counters_by_name=shared_counters_by_name,
            incoming_counters_by_name=incoming_by_name,
        )
        emitted_labels.append(label)

    with stage2_progress.stage2_progress_scope(_on_update, min_interval_seconds=60.0):
        await stage2_progress.emit_stage2_progress("proof_merge:load:128", phase_key="proof_merge:load")
        await stage2_progress.emit_stage2_progress("proof_merge:load:256", phase_key="proof_merge:load")
        await stage2_progress.emit_stage2_progress("proof_merge:spool", is_forced=True)
    assert emitted_labels == ["proof_merge:load:128", "proof_merge:spool"]
    assert groups_by_key[1]["current_resources"] == []
    assert shared_counters_by_name["stage2_updates"] == 2

    with stage2_progress.stage2_progress_scope(_on_update, min_interval_seconds=60.0):
        await stage2_progress.emit_stage2_progress("content_proof", is_forced=True)
    assert shared_counters_by_name["stage2_updates"] == 3


def test_plan_disjoint_batches_respects_row_and_byte_budgets():
    """Split disjoint batches on row and compressed-byte budgets while always keeping >= 1 shard."""
    headers = [
        {"shard_id": "s1", "resource_count": 40_000, "artifact_byte_count": 1_000_000},
        {"shard_id": "s2", "resource_count": 40_000, "artifact_byte_count": 1_000_000},
        {"shard_id": "s3", "resource_count": 10, "artifact_byte_count": 9_000_000},
        {"shard_id": "s4", "resource_count": 10, "artifact_byte_count": 100},
    ]
    batches = proof_fast._plan_disjoint_batches(["s1", "s2", "s3", "s4"], headers)
    assert batches == [["s1"], ["s2"], ["s3"], ["s4"]]


def test_can_use_fast_stored_query_allows_factory_only_scope(monkeypatch):
    """Enable fast closure queries when only the transaction factory is bound (no open publisher tx)."""
    from typing import Any

    from process import provider_directory_generic_source_policy as policy_scope

    fake_dir = SimpleNamespace(db=object())
    publisher_var: Any = policy_scope._PUBLISHER
    factory_var: Any = policy_scope._FACTORY
    pub_token = publisher_var.set(None)
    fac_token = factory_var.set(object())
    try:
        assert uhc_scan._can_use_fast_stored_query(fake_dir) is True
    finally:
        factory_var.reset(fac_token)
        publisher_var.reset(pub_token)

    pub_token = publisher_var.set(None)
    fac_token = factory_var.set(None)
    try:
        assert uhc_scan._can_use_fast_stored_query(fake_dir) is False
    finally:
        factory_var.reset(fac_token)
        publisher_var.reset(pub_token)


@pytest.mark.asyncio
async def test_run_cancellable_thread_drains_worker_across_repeated_cancellations():
    """Wait for the background thread to finish cleanly even if cancellation arrives twice."""
    import asyncio

    started_event = threading.Event()
    finished_event = threading.Event()
    cancel_event = threading.Event()

    def _worker() -> None:
        started_event.set()
        cancel_event.wait(timeout=5.0)
        import time

        time.sleep(0.05)
        finished_event.set()

    runner = asyncio.create_task(proof_fast.run_cancellable_thread(_worker, cancel_event=cancel_event))
    while not started_event.is_set():
        await asyncio.sleep(0.005)
    runner.cancel()
    await asyncio.sleep(0.01)
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner
    assert finished_event.is_set() is True


def test_identity_ordered_spool_handles_quotes_spaces_backslashes_and_unicode(monkeypatch, tmp_path):
    """Merge proof records in exact (resource_type, resource_id) order even when JSON escapes invert raw bytes."""
    monkeypatch.setattr(proof_store, "_SPOOL_ROWS", 2)
    monkeypatch.setattr(proof_store, "_MERGE_FAN_IN", 2)
    digest = "b" * 64
    tricky_identities = [
        ("Location", 'LOC"ALPHA","2026"'),
        ("Location", "LOC0"),
        ("Location", "LOCW-1"),
        ("Location", "LOC\\BACKSLASH"),
        ("Location", "LOC\nLINE"),
        ("Location", "LOC\x00NUL"),
        ("Location", "LOC\x01SOH"),
        ("Location", "LOC\x0bVT"),
        ("Location", "LOCcaf\u00e9"),
        ("Location", "LOCcafe"),
        ("Location", "LOCcafz"),
        ("Organization", "1001-EXAMPLE"),
        ("Organization", "1001-EXAMPLE HEALTH-1"),
        ("Organization", "1001-EXAMPLE!1"),
        ("PractitionerRole", "100-ROLE"),
        ("PractitionerRole", "100-ROLE SUB"),
    ]
    encoded_lines = [
        json.dumps([rt, rid, digest, "", 0, 0, 0], separators=(",", ":"), ensure_ascii=True).encode()
        for rt, rid in tricky_identities
    ]

    fast_record_spool = proof_store._RecordSpool(
        tmp_path / "fast-records", should_deduplicate=True, sort_by_identity=True
    )
    fast_npi_spool = proof_store._RecordSpool(tmp_path / "fast-npis", should_deduplicate=True)
    fast_record_spool.directory.mkdir()
    fast_npi_spool.directory.mkdir()
    for line in reversed(encoded_lines):
        fast_record_spool.add(line)
    fast_merged = proof_fast.complete_spools_verified_sync(
        proof_store, fast_record_spool, fast_npi_spool, threading.Event(), is_spool_prevalidated=True
    )

    slow_record_spool = proof_store._RecordSpool(
        tmp_path / "slow-records", should_deduplicate=True, sort_by_identity=True
    )
    slow_npi_spool = proof_store._RecordSpool(tmp_path / "slow-npis", should_deduplicate=True)
    slow_record_spool.directory.mkdir()
    slow_npi_spool.directory.mkdir()
    for line in reversed(encoded_lines):
        slow_record_spool.add(line)
    slow_merged = proof_store._complete_spools(slow_record_spool, slow_npi_spool)

    assert fast_merged == slow_merged
    assert fast_merged[1] == len(tricky_identities)
    assert fast_merged[3] == {"Location": 11, "Organization": 3, "PractitionerRole": 2}


def test_identity_ordered_spool_still_detects_on_disk_tampering(tmp_path):
    """Per-file SHA-256 verification still rejects modified identity-framed spool files."""
    record_spool = proof_store._RecordSpool(tmp_path / "records", should_deduplicate=True, sort_by_identity=True)
    npi_spool = proof_store._RecordSpool(tmp_path / "npis", should_deduplicate=True)
    record_spool.directory.mkdir()
    npi_spool.directory.mkdir()
    line = json.dumps(["Location", 'LOC"QUOTE"', "c" * 64, "", 0, 0, 0], separators=(",", ":")).encode()
    record_spool.add(line)
    record_spool.flush()
    spool_file = record_spool.paths[0]
    spool_file.write_bytes(spool_file.read_bytes().replace(b"QUOTE", b"ALTER"))

    with pytest.raises(proof_store.ProviderDirectoryProofStoreError, match="spool framing changed"):
        proof_fast.complete_spools_verified_sync(
            proof_store, record_spool, npi_spool, threading.Event(), is_spool_prevalidated=True
        )
