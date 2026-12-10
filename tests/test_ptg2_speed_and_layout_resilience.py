# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for PTG candidate-audit caching, pack-only V4 finalizer GC, and layout resilience."""

from __future__ import annotations

import hashlib
import zlib
from typing import Any

import pytest

from api.control_imports import _is_parallel_active_importer_run_allowed
from api.control_ptg_candidate_audit import (
    ptg_candidate_audit_blocking_run as _ptg_candidate_audit_blocking_run,
)
from api.control_workers import WorkerSpec, _single_job_worker_target
from api.ptg2_shared_blocks import (
    fetch_shared_blocks,
    shared_block_read_once_scope,
)
from api.ptg2_v4_graph import v4_npi_keys_for_values
from process.ptg_control_failures import ptg_failure_error
from process.ptg_parts.ptg2_candidate_audit_cache import (
    _FINALIZER_ROOT_CACHE,
    _INTERIOR_KIND_PACKS,
    _NPI_DICT_CACHE,
    _PHYSICAL_BLOCK_CACHE,
    _VALIDATED_PACK_CACHE,
    candidate_audit_cache_scope,
)
from process.ptg_parts.ptg2_lifecycle_lock import (
    PTG2LifecycleLockDeferred,
    run_with_ptg2_lifecycle_retry,
)
from process.ptg_parts.ptg2_shared_audit import (
    is_reusable_layout_audit_valid,
    retire_corrupt_layout_fingerprint,
)
from process.ptg_parts.ptg2_shared_blocks import (
    SharedBlockReference,
    shared_block_hash,
)
from process.ptg_parts.ptg2_shared_gc import _v4_reachable_hashes
from process.ptg_parts.ptg2_v4_finalizer_maps import (
    PTG2_V4_FINALIZER_MAP_CONTRACT,
    PTG2_V4_FINALIZER_PACKED_OBJECT_KINDS,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    PTG2_V4_MAP_BLOCK_KIND,
    PTG2_V4_MAP_FORMAT,
    PTG2_V4_SHARED_GENERATION,
    encode_v4_snapshot_map_pack,
)


def _clear_audit_caches() -> None:
    """Clear all module-level candidate-audit caches between test cases."""
    _PHYSICAL_BLOCK_CACHE.clear()
    _VALIDATED_PACK_CACHE.clear()
    _INTERIOR_KIND_PACKS.clear()
    _FINALIZER_ROOT_CACHE.clear()
    _NPI_DICT_CACHE.clear()


class _FakeQueryResult:
    """Minimal iterable SQLAlchemy result double."""

    def __init__(self, records: list[dict[str, Any]], *, rowcount: int = 0) -> None:
        self._records = records
        self.rowcount = rowcount

    def __iter__(self):
        return iter(self._records)

    def first(self):
        """Return the first record or None."""
        return self._records[0] if self._records else None


def _complete_finalizer_root_record(snapshot_key: int) -> dict[str, Any]:
    """Build one complete packed-finalizer root + manifest projection row."""
    map_digest = b"\xaa" * 32
    canon_digest = b"\xbb" * 32
    target_digest = b"\xcc" * 32
    kind_count = len(PTG2_V4_FINALIZER_PACKED_OBJECT_KINDS)
    manifest_by_field = {
        "contract": PTG2_V4_FINALIZER_MAP_CONTRACT,
        "map_format": PTG2_V4_MAP_FORMAT,
        "map_digest": map_digest.hex(),
        "object_kinds": list(PTG2_V4_FINALIZER_PACKED_OBJECT_KINDS),
        "canonical_mapping_digest": canon_digest.hex(),
        "canonical_byte_count": 512,
        "target_identity_digest": target_digest.hex(),
        "object_kind_count": kind_count,
        "map_pack_count": kind_count,
        "coordinate_count": kind_count,
        "entry_count": kind_count,
        "logical_byte_count": 384,
        "stored_map_byte_count": 768,
        "target_block_count": kind_count,
    }
    return {
        "snapshot_key": snapshot_key,
        "layout_state": "sealed",
        "layout_generation": PTG2_V4_SHARED_GENERATION,
        "manifest_present": True,
        "root_present": True,
        "relational_mapping_present": False,
        "finalizer_manifest": manifest_by_field,
        "root_state": "complete",
        "root_completed_at": "2026-12-10T00:00:00Z",
        "root_contract": PTG2_V4_FINALIZER_MAP_CONTRACT,
        "root_map_format": PTG2_V4_MAP_FORMAT,
        "root_map_digest": map_digest,
        "root_canonical_mapping_digest": canon_digest,
        "root_canonical_byte_count": 512,
        "root_target_identity_digest": target_digest,
        **{
            f"root_{field_name}": manifest_by_field[field_name]
            for field_name in (
                "object_kind_count",
                "map_pack_count",
                "coordinate_count",
                "entry_count",
                "logical_byte_count",
                "stored_map_byte_count",
                "target_block_count",
            )
        },
    }


def _build_target_cas_refs(
    kind: str,
) -> tuple[list[SharedBlockReference], dict[bytes, dict[str, Any]], int]:
    """Build three zlib-compressed target CAS blocks and their mapping references."""
    cas_by_hash: dict[bytes, dict[str, Any]] = {}
    refs: list[SharedBlockReference] = []
    logical_bytes = 0
    for block_key in (0, 1, 2):
        raw_target = f"synthetic-provider-shard-{block_key}".encode() * 8
        compressed_target = zlib.compress(raw_target)
        target_hash = shared_block_hash(format_version=2, object_kind=kind, codec="zlib", payload=compressed_target)
        logical_bytes += len(raw_target)
        cas_by_hash[target_hash] = {
            "block_hash": target_hash,
            "format_version": 2,
            "object_kind": kind,
            "codec": "zlib",
            "entry_count": 2,
            "raw_byte_count": len(raw_target),
            "stored_byte_count": len(compressed_target),
            "payload_byte_count": len(compressed_target),
            "payload": compressed_target,
        }
        refs.append(
            SharedBlockReference(
                object_kind=kind,
                block_key=block_key,
                fragment_no=0,
                entry_count=2,
                raw_byte_count=len(raw_target),
                block_hash=target_hash,
            )
        )
    return refs, cas_by_hash, logical_bytes


def _build_pack_and_cas_fixture(
    snapshot_key: int,
) -> tuple[dict[str, Any], dict[bytes, dict[str, Any]]]:
    """Create one 3-coordinate PTG4MAP1 pack row and CAS blocks (pack + zlib targets)."""
    kind = "by_code_provider_shard_v1"
    refs, cas_by_hash, logical_bytes = _build_target_cas_refs(kind)
    encoded_pack = encode_v4_snapshot_map_pack(kind, tuple(refs))
    map_hash = shared_block_hash(
        format_version=2, object_kind=PTG2_V4_MAP_BLOCK_KIND, codec="none", payload=encoded_pack
    )
    cas_by_hash[map_hash] = {
        "block_hash": map_hash,
        "format_version": 2,
        "object_kind": PTG2_V4_MAP_BLOCK_KIND,
        "codec": "none",
        "entry_count": 3,
        "raw_byte_count": len(encoded_pack),
        "stored_byte_count": len(encoded_pack),
        "payload_byte_count": len(encoded_pack),
        "payload": encoded_pack,
    }
    pack_by_field = {
        "snapshot_key": snapshot_key,
        "object_kind": kind,
        "pack_no": 0,
        "first_block_key": 0,
        "first_fragment_no": 0,
        "last_block_key": 2,
        "last_fragment_no": 0,
        "coordinate_count": 3,
        "entry_count": 6,
        "logical_byte_count": logical_bytes,
        "map_block_hash": map_hash,
        "map_format_version": 2,
        "map_object_kind": PTG2_V4_MAP_BLOCK_KIND,
        "map_codec": "none",
        "map_entry_count": 3,
        "map_raw_byte_count": len(encoded_pack),
        "map_stored_byte_count": len(encoded_pack),
        "map_payload": encoded_pack,
    }
    return pack_by_field, cas_by_hash


class _CountingAuditSession:
    """Fake async session recording query counts across audit partitions."""

    def __init__(self, snapshot_key: int) -> None:
        self.snapshot_key = snapshot_key
        self.pack_by_field, self.cas_by_hash = _build_pack_and_cas_fixture(snapshot_key)
        self.query_count = 0

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> _FakeQueryResult:
        """Respond to finalizer root, pack, CAS, and V4 NPI queries."""
        self.query_count += 1
        sql = str(statement)
        parameters_by_name = params or {}
        if "to_regclass" in sql:
            return _FakeQueryResult(
                [
                    {
                        "ptg2_v4_finalizer_map_root": "1",
                        "ptg2_v4_finalizer_map_pack": "1",
                        "ptg2_v4_finalizer_map_target": "1",
                    }
                ]
            )
        if "ptg2_v4_finalizer_map_root" in sql:
            return _FakeQueryResult([_complete_finalizer_root_record(self.snapshot_key)])
        if "ptg2_v4_finalizer_map_pack" in sql:
            return _FakeQueryResult([self.pack_by_field])
        if "ptg2_v3_block" in sql:
            wanted_hashes = [bytes(block_hash) for block_hash in parameters_by_name.get("block_hashes", ())]
            return _FakeQueryResult(
                [self.cas_by_hash[block_hash] for block_hash in wanted_hashes if block_hash in self.cas_by_hash]
            )
        if "ptg2_v4_npi" in sql:
            npis = [int(npi_val) for npi_val in parameters_by_name.get("npis", ())]
            return _FakeQueryResult([{"npi": npi_val, "npi_key": npi_val - 1000} for npi_val in npis if npi_val < 1005])
        raise AssertionError(f"Unexpected SQL: {sql}")


@pytest.mark.asyncio
async def test_candidate_audit_cache_scope_deduplicates_queries_across_partitions() -> None:
    """Verify second partition reuses cached root, pack, CAS block, and V4 NPI lookups."""
    _clear_audit_caches()
    session = _CountingAuditSession(snapshot_key=77)
    for _partition_idx in range(2):
        with candidate_audit_cache_scope(snapshot_id="snap_77", plan_digest="plan_77"):
            resolved = await v4_npi_keys_for_values(
                session, schema_name="mrf", snapshot_key=77, npis=(1001, 1002, 1099)
            )
            assert resolved == {1001: 1, 1002: 2}
            with shared_block_read_once_scope(max_retained_raw_bytes=1024 * 1024) as reader:
                blocks_by_key = await fetch_shared_blocks(
                    session,
                    schema_name="mrf",
                    snapshot_key=77,
                    object_kind="by_code_provider_shard_v1",
                    block_keys=(1,),
                    require_all=True,
                )
                block = blocks_by_key[1][0]
                reader.claim_payload_processing("mrf", block.block_hash)
                reader.assert_read_once()
        if _partition_idx == 0:
            first_partition_queries = session.query_count
            assert first_partition_queries == 6
    assert session.query_count == first_partition_queries


def test_parallel_ptg_candidate_audit_control_admission_and_worker_target(monkeypatch) -> None:
    """Verify parallel candidate-audit admission blocks duplicates and caps active slots."""
    monkeypatch.delenv("HLTHPRT_PTG_CANDIDATE_AUDIT_MAX_ACTIVE", raising=False)
    payload_by_field = {"params": {"candidate_run_id": "cand_1", "snapshot_id": "snap_1"}}
    assert _is_parallel_active_importer_run_allowed("ptg-candidate-audit", payload_by_field, "idem_1") is True
    assert _is_parallel_active_importer_run_allowed("ptg-candidate-audit", payload_by_field, None) is False

    active_runs = [
        {"run_id": f"r_{idx}", "params": {"candidate_run_id": f"cand_{idx}", "snapshot_id": f"snap_{idx}"}}
        for idx in range(7)
    ]
    assert (
        _ptg_candidate_audit_blocking_run({"candidate_run_id": "cand_9", "snapshot_id": "snap_9"}, active_runs) is None
    )
    dup_block = _ptg_candidate_audit_blocking_run({"candidate_run_id": "cand_3", "snapshot_id": "snap_9"}, active_runs)
    assert dup_block is not None and dup_block["run_id"] == "r_3"

    active_runs.append({"run_id": "r_7", "params": {"candidate_run_id": "cand_7", "snapshot_id": "snap_7"}})
    cap_block = _ptg_candidate_audit_blocking_run({"candidate_run_id": "cand_9", "snapshot_id": "snap_9"}, active_runs)
    assert cap_block is not None and cap_block["run_id"] == "r_0"
    spec = WorkerSpec("arq:PTGCandidateAudit", "process.PTGCandidateAudit", ("ptg-candidate-audit",))
    target = _single_job_worker_target(
        spec,
        {"importer": "ptg-candidate-audit", "run_id": "run_abc", "job_id": "ptg_candidate_audit_run_abc"},
    )
    assert target == "ptg_candidate_audit_run_abc"


class _DualReadGCExecutor:
    """Executor serving both pack-only finalizer packs and legacy target rows."""

    def __init__(self, pack_records: list[dict[str, Any]], legacy_hashes: list[bytes]) -> None:
        self._pack_records = pack_records
        self._legacy_hashes = legacy_hashes

    async def all(self, sql: str, **params: Any) -> list[dict[str, Any]]:
        """Return pack-only and legacy finalizer rows for _v4_reachable_hashes."""
        if "information_schema.tables" in sql:
            return [{"table_name": name} for name in params.get("table_names", ())]
        if "ptg2_v4_snapshot_map_pack" in sql:
            return []
        if "ptg2_v4_finalizer_map_pack" in sql:
            if int(params["last_snapshot_key"]) >= 100:
                return []
            return self._pack_records
        if "ptg2_v4_finalizer_map_target" in sql:
            return [{"block_hash": item} for item in self._legacy_hashes]
        raise AssertionError(f"Unexpected GC query: {sql}")


@pytest.mark.asyncio
async def test_v4_gc_dual_reads_pack_only_and_legacy_finalizer_targets() -> None:
    """Verify GC recovers target hashes from PTG4MAP1 packs and unions legacy target rows."""
    pack_by_field, cas_by_hash = _build_pack_and_cas_fixture(snapshot_key=100)
    target_hashes = {block_hash for block_hash in cas_by_hash if block_hash != pack_by_field["map_block_hash"]}
    gc_pack_by_field = {
        "snapshot_key": 100,
        "object_kind": pack_by_field["object_kind"],
        "pack_no": 0,
        "first_block_key": pack_by_field["first_block_key"],
        "first_fragment_no": 0,
        "last_block_key": pack_by_field["last_block_key"],
        "last_fragment_no": 0,
        "coordinate_count": pack_by_field["coordinate_count"],
        "entry_count": pack_by_field["entry_count"],
        "map_block_hash": pack_by_field["map_block_hash"],
        "format_version": 2,
        "map_object_kind": PTG2_V4_MAP_BLOCK_KIND,
        "codec": "none",
        "map_entry_count": pack_by_field["map_entry_count"],
        "raw_byte_count": pack_by_field["map_raw_byte_count"],
        "stored_byte_count": pack_by_field["map_stored_byte_count"],
        "payload": pack_by_field["map_payload"],
        "map_format": PTG2_V4_MAP_FORMAT,
        "generation": PTG2_V4_SHARED_GENERATION,
    }
    legacy_hash = hashlib.sha256(b"legacy-v4-target").digest()
    executor = _DualReadGCExecutor([gc_pack_by_field], [legacy_hash])
    reachable = await _v4_reachable_hashes(executor, schema_name="mrf", snapshot_keys=[99, 100])
    assert reachable == {pack_by_field["map_block_hash"], *target_hashes, legacy_hash}


class _CorruptAuditSession:
    """Fake session returning 0 persisted audit occurrences and recording fingerprint retirement."""

    def __init__(self) -> None:
        self.deleted_fingerprints: list[tuple[bytes | None, int]] = []

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> _FakeQueryResult:
        """Return empty audit occurrences and capture DELETE on ptg2_v3_layout_fingerprint."""
        sql = str(statement)
        parameters_by_name = params or {}
        if "ptg2_v3_audit_occurrence" in sql:
            return _FakeQueryResult([])
        if 'DELETE FROM "mrf".ptg2_v3_layout_fingerprint' in sql:
            self.deleted_fingerprints.append(
                (parameters_by_name.get("semantic_fingerprint"), int(parameters_by_name["snapshot_key"]))
            )
            return _FakeQueryResult([], rowcount=1)
        raise AssertionError(f"Unexpected SQL: {sql}")


@pytest.mark.asyncio
async def test_corrupt_reusable_layout_retires_fingerprint_and_lifecycle_retry_recovers() -> None:
    """Verify occ=0 layout manifest retires its fingerprint and transient lock deferrals retry."""
    session = _CorruptAuditSession()
    fp = b"\x55" * 32
    corrupt_manifest_by_field = {
        "serving_index": {
            "audit_sample": {
                "contract": "ptg2_v3_audit_sample_v1",
                "sample_count": 2560,
                "sample_digest": "ab" * 32,
                "source_count": 1,
            }
        }
    }
    is_valid = await is_reusable_layout_audit_valid(
        session,
        schema_name="mrf",
        snapshot_key=321,
        layout_manifest=corrupt_manifest_by_field,
        semantic_fingerprint=fp,
    )
    assert is_valid is False
    assert session.deleted_fingerprints == [(fp, 321)]
    assert await retire_corrupt_layout_fingerprint(session, schema_name="mrf", snapshot_key=322) == 1

    delays: list[float] = []
    attempt_calls: list[int] = []

    async def _flaky_lifecycle_op() -> str:
        attempt_calls.append(1)
        if len(attempt_calls) < 3:
            raise PTG2LifecycleLockDeferred("PTG lifecycle fence is busy; retry")
        return "committed"

    async def _record_sleep(delay: float) -> None:
        delays.append(delay)

    outcome = await run_with_ptg2_lifecycle_retry(
        _flaky_lifecycle_op,
        max_attempts=5,
        base_delay_seconds=0.1,
        max_delay_seconds=0.5,
        sleep=_record_sleep,
    )
    assert outcome == "committed"
    assert len(attempt_calls) == 3 and len(delays) == 2
    error_by_field = ptg_failure_error(PTG2LifecycleLockDeferred("fence busy"))
    assert error_by_field == {
        "code": "ptg_lifecycle_lock_deferred",
        "message": "fence busy",
        "retryable": True,
    }


def _put_indexed_pack(
    audit_cache: Any,
    scope: tuple[str, str],
    snapshot_key: int,
    pack_no: int,
    bounds: tuple[int, int],
    label: bytes,
    coordinates: tuple[Any, ...],
) -> bytes:
    """Insert one synthetic validated pack and return its SHA-256 map block hash."""
    pack_hash = hashlib.sha256(label).digest()
    fields_by_name = {
        "pack_no": pack_no,
        "first_block_key": bounds[0],
        "last_block_key": bounds[1],
        "map_block_hash": pack_hash,
    }
    audit_cache.put_cached_validated_pack(
        scope,
        "mrf",
        snapshot_key=snapshot_key,
        object_kind="by_code_provider_shard_v1",
        pack_fields=fields_by_name,
        coordinates=coordinates,
    )
    return pack_hash


def test_validated_pack_eviction_removes_interior_index_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    """Evicting or rejecting a validated pack beyond the byte budget drops its interior index entry."""
    from process.ptg_parts import ptg2_candidate_audit_cache as audit_cache

    audit_cache.clear_candidate_audit_caches()
    monkeypatch.setattr(audit_cache._VALIDATED_PACK_CACHE, "_maximum_bytes", 1024)
    scope_first, scope_second = ("snap_a", "plan_a"), ("snap_b", "plan_b")
    kind = "by_code_provider_shard_v1"
    coords = ((1, 0, b"x" * 32), (2, 0, b"y" * 32))
    try:
        hash_first = _put_indexed_pack(audit_cache, scope_first, 1, 0, (0, 10), b"pack-first", coords)
        matched, uncovered = audit_cache.resolve_interior_cached_packs(
            scope_first, "mrf", snapshot_key=1, object_kind=kind, block_keys=(5,)
        )
        assert 0 in matched and matched[0][1] == coords and uncovered == ()
        _put_indexed_pack(audit_cache, scope_second, 2, 0, (0, 10), b"pack-second", coords)
        _put_indexed_pack(audit_cache, scope_second, 2, 1, (11, 20), b"pack-third", coords)
        assert audit_cache.get_cached_validated_pack(scope_first, "mrf", hash_first) is None
        assert (scope_first, "mrf", 1, kind) not in audit_cache._INTERIOR_KIND_PACKS
        assert (scope_first, "mrf", hash_first) not in audit_cache._PACK_INDEX_REFS
        assert audit_cache.resolve_interior_cached_packs(
            scope_first, "mrf", snapshot_key=1, object_kind=kind, block_keys=(5,)
        ) == ({}, (5,))
        oversized_coords = tuple((idx, 0, b"z" * 32) for idx in range(10))
        hash_oversized = _put_indexed_pack(audit_cache, scope_first, 1, 0, (0, 10), b"pack-oversized", oversized_coords)
        assert (scope_first, "mrf", 1, kind) not in audit_cache._INTERIOR_KIND_PACKS
        assert (scope_first, "mrf", hash_oversized) not in audit_cache._PACK_INDEX_REFS
    finally:
        audit_cache.clear_candidate_audit_caches()


@pytest.mark.asyncio
async def test_mixed_group_and_post_fence_retry() -> None:
    """Mixed ExceptionGroups stay terminal while raw SQLSTATE 55P03 triggers lifecycle retry."""

    class _LockTimeout(RuntimeError):
        sqlstate = "55P03"

    mixed = ExceptionGroup("mixed", [PTG2LifecycleLockDeferred("busy"), ValueError("bad mapping")])
    mixed_by_field = ptg_failure_error(mixed)
    assert mixed_by_field["code"] == "ptg_import_failed"
    assert "retryable" not in mixed_by_field
    assert "bad mapping" in mixed_by_field["message"]

    attempts: list[int] = []

    async def _post_fence_timeout() -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise _LockTimeout("lock timeout")
        return "ok"

    async def _no_sleep(_delay: float) -> None:
        return None

    assert await run_with_ptg2_lifecycle_retry(_post_fence_timeout, max_attempts=3, sleep=_no_sleep) == "ok"
    assert len(attempts) == 2
