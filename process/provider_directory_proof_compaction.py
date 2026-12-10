# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Lossless shard compaction before sealing candidate proof metadata."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import tempfile
import threading
import time
import zlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from db.connection import ConnectionProxy
from process import provider_directory_generic_source_policy as policy_scope
from process import provider_directory_proof_fast as proof_fast
from process import provider_directory_proof_store as proof_store
from process.provider_directory_source_proof_control import (
    lock_proof_parent,
    require_proof_executor,
)
from process.provider_directory_stage2_progress import elapsed_seconds, emit_stage2_progress

logger = logging.getLogger(__name__)

# Keep sealed publication_metadata_json shard arrays well below PostgreSQL's 256 MiB jsonb limit.
COMPACT_PROOF_SHARD_THRESHOLD = 4_096
COMPACT_PROOF_SHARD_TARGET_ROWS = 65_536
_COMPACT_FETCH_SHARDS = 512
_MUTABLE_COMPACTION_STATUSES = frozenset({"acquiring", "failed"})
_MUTABLE_COMPACTION_PHASES = frozenset({"loading", "prepared"})


@dataclass(frozen=True)
class ProofCompactionTarget:
    """Immutable candidate lineage identifying the proof shard set to compact."""

    dataset_id: str
    endpoint_id: str
    acquisition_root_run_id: str
    source_ids: Iterable[str]
    selected_resources: Iterable[str]
    proof_resource_scope: Iterable[str] | None = None


@dataclass(frozen=True)
class ProofCompactionOptions:
    """Bounds and table scope controlling durable proof-shard compaction."""

    shard_threshold: int = COMPACT_PROOF_SHARD_THRESHOLD
    target_rows: int = COMPACT_PROOF_SHARD_TARGET_ROWS
    proof_table: str | None = None


@dataclass
class _CompactionChunk:
    """Bounded single-family buffer of unique sorted proof records."""

    resource_type: str | None = None
    items: list[tuple[tuple[str, str], bytes]] | None = None
    seen_keys: set[tuple[str, str]] | None = None

    def __post_init__(self) -> None:
        if self.items is None:
            self.items = []
        if self.seen_keys is None:
            self.seen_keys = set()

    def clear(self) -> None:
        """Reset buffered records after persisting one compacted shard."""

        self.resource_type = None
        assert self.items is not None and self.seen_keys is not None
        self.items.clear()
        self.seen_keys.clear()


def _record_mapping(raw_row: Any) -> dict[str, Any]:
    """Normalize an asyncpg Record, SQLAlchemy Row, or Mapping to a plain dict."""

    if raw_row is None:
        return {}
    if isinstance(raw_row, Mapping):
        return dict(raw_row)
    mapping = getattr(raw_row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    return dict(raw_row)


def _decoded_json_value(value: Any) -> Any:
    """Decode a JSON string field when returned serialized by the driver."""

    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError as error:
            raise proof_store.ProviderDirectoryProofStoreError(
                "provider directory proof parent metadata is invalid"
            ) from error
    return value


def _assert_mutable_compaction_parent(
    parent_by_field: Mapping[str, Any],
    lineage: proof_store._ProofLineage,
) -> None:
    """Verify the locked parent candidate is mutable and matches expected lineage."""

    if (
        parent_by_field.get("status") not in _MUTABLE_COMPACTION_STATUSES
        or parent_by_field.get("is_current") is not False
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof parent is immutable")
    binding = _decoded_json_value(parent_by_field.get("candidate_storage_json"))
    if binding is not None and (
        not isinstance(binding, Mapping) or binding.get("phase") not in _MUTABLE_COMPACTION_PHASES
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof parent is immutable")
    metadata = proof_store._decoded_proof_parent_metadata(parent_by_field)
    parent_source_ids = proof_store._normalized_text_scope(proof_store._validated_proof_parent_source_ids(metadata))
    parent_selected = proof_store._validated_proof_parent_selected_resources(metadata)
    parent_proof_scope, _ = proof_store._validated_proof_parent_hash_identity(
        metadata,
        parent_selected,
    )
    if (
        proof_store._clean_text(parent_by_field.get("endpoint_id")) != lineage.endpoint_id
        or proof_store._clean_text(parent_by_field.get("acquisition_root_run_id")) != lineage.acquisition_root_run_id
        or parent_source_ids != lineage.source_ids
        or proof_store._normalized_text_scope(parent_selected) != lineage.selected_resources
        or parent_proof_scope != lineage.proof_resource_scope
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof lineage changed")


def _assert_shard_lineage_matches(
    shard_row_by_field: Mapping[str, Any],
    descriptor_by_field: Mapping[str, Any],
    lineage: proof_store._ProofLineage,
) -> None:
    """Verify one loaded shard belongs to the locked candidate lineage and scope."""

    expected_shard_id = proof_store._json_hash(
        [
            lineage.dataset_id,
            lineage.endpoint_id,
            lineage.acquisition_root_run_id,
            lineage.source_ids,
            shard_row_by_field["input_sha256"],
        ]
    )
    if (
        shard_row_by_field["shard_id"] != expected_shard_id
        or shard_row_by_field["endpoint_id"] != lineage.endpoint_id
        or shard_row_by_field["acquisition_root_run_id"] != lineage.acquisition_root_run_id
        or descriptor_by_field["source_ids_json"] != lineage.source_ids
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof lineage changed")
    if lineage.proof_resource_scope is not None and not set(descriptor_by_field["resource_counts_json"]).issubset(
        lineage.proof_resource_scope
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof resource scope changed")


async def _load_compaction_spool(
    write_conn: Any,
    table_ref: str,
    lineage: proof_store._ProofLineage,
    record_spool: proof_store._RecordSpool,
) -> int:
    """Validate every durable shard for the dataset and spool its framed lines."""

    loaded_shards = 0
    after_shard_id = ""
    while True:
        shard_rows = await write_conn.fetch(
            f"""
            SELECT shard_id, endpoint_id, acquisition_root_run_id,
                   source_ids_json, resource_count, resource_counts_json,
                   first_identity_json, last_identity_json, input_sha256,
                   artifact_sha256, artifact_byte_count, payload_bytes
              FROM {table_ref}
             WHERE dataset_id=$1 AND shard_id > $2
             ORDER BY shard_id LIMIT {_COMPACT_FETCH_SHARDS};
            """,
            lineage.dataset_id,
            after_shard_id,
        )
        if not shard_rows:
            break
        for raw_row in shard_rows:
            shard_row_by_field = _record_mapping(raw_row)
            compressed = bytes(shard_row_by_field.pop("payload_bytes"))
            record_lines, descriptor_by_field = proof_store._validated_shard_lines(
                shard_row_by_field,
                compressed,
            )
            _assert_shard_lineage_matches(shard_row_by_field, descriptor_by_field, lineage)
            for line in record_lines:
                record_spool.add(line)
            loaded_shards += 1
            if loaded_shards % proof_store._PROOF_CHECKPOINT_ROWS == 0:
                await asyncio.sleep(0)
        await emit_stage2_progress(
            f"proof_compaction:load:{loaded_shards}",
            phase_key="proof_compaction:load",
            counters_by_name={"proof_compaction_shards_loaded": loaded_shards},
            logger=logger,
            log_message=(
                f"Stage 2 proof_compaction loading dataset_id={lineage.dataset_id} shards_loaded={loaded_shards}"
            ),
        )
        after_shard_id = str(_record_mapping(shard_rows[-1])["shard_id"])
        if len(shard_rows) < _COMPACT_FETCH_SHARDS:
            break
    if loaded_shards == 0:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory durable proof shards are missing")
    return loaded_shards


async def _persist_compacted_chunk(
    write_conn: Any,
    table_ref: str,
    lineage: proof_store._ProofLineage,
    chunk: _CompactionChunk,
) -> None:
    """Compress, insert, and replay-verify one single-family compacted shard."""

    assert chunk.items is not None
    if not chunk.items:
        return
    ordered_items = sorted(chunk.items, key=lambda item: item[0])
    record_lines = [line for _, line in ordered_items]
    uncompressed = b"\n".join(record_lines) + b"\n"
    compressed = await asyncio.to_thread(zlib.compress, uncompressed, 1)
    descriptor_by_field = proof_store._proof_shard_descriptor(
        record_lines,
        cleaned_dataset_id=lineage.dataset_id,
        cleaned_endpoint_id=lineage.endpoint_id,
        cleaned_root_run_id=lineage.acquisition_root_run_id,
        cleaned_source_ids=lineage.source_ids,
        input_sha256=hashlib.sha256(uncompressed).hexdigest(),
        artifact_sha256=hashlib.sha256(compressed).hexdigest(),
        artifact_byte_count=len(compressed),
    )
    if lineage.proof_resource_scope is not None and not set(descriptor_by_field["resource_counts"]).issubset(
        lineage.proof_resource_scope
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof resource scope changed")
    await proof_store._insert_dataset_proof_shard(
        write_conn,
        table_ref,
        proof_store._proof_shard_insert_params(descriptor_by_field, compressed),
    )
    await proof_store._assert_persisted_shard_replay(
        write_conn,
        table_ref,
        lineage.dataset_id,
        descriptor_by_field,
        compressed,
    )
    chunk.clear()
    await asyncio.sleep(0)


async def _compact_single_pass(
    write_conn: Any,
    table_ref: str,
    lineage: proof_store._ProofLineage,
    current_spool: proof_store._RecordSpool,
    overflow_spool: proof_store._RecordSpool,
    target_rows: int,
) -> tuple[int, int]:
    """Emit one pass of unique-key shards and spill distinct key variants."""

    cancel_event = threading.Event()
    paths = await proof_fast.run_cancellable_thread(
        proof_fast._compact_spool_sync, proof_store, current_spool, cancel_event, cancel_event=cancel_event
    )
    emitted_shards = 0
    overflow_records = 0
    previous_line: bytes | None = None
    previous_key: tuple[str, str] | None = None
    chunk = _CompactionChunk()
    assert chunk.items is not None and chunk.seen_keys is not None
    with proof_store._merged_spool_lines(current_spool, paths) as record_lines:
        for row_count, record_line in enumerate(record_lines, 1):
            if row_count % 4096 == 0:
                await asyncio.sleep(0)
            if record_line == previous_line:
                continue
            previous_line = record_line
            record_fields = proof_fast.load_json_bytes(record_line)
            resource_key = (record_fields[0], record_fields[1])
            if resource_key == previous_key or resource_key in chunk.seen_keys:
                overflow_spool.add(record_line)
                overflow_records += 1
                continue
            if chunk.items and (record_fields[0] != chunk.resource_type or len(chunk.items) >= target_rows):
                await _persist_compacted_chunk(write_conn, table_ref, lineage, chunk)
                emitted_shards += 1
            chunk.resource_type = record_fields[0]
            chunk.items.append((resource_key, record_line))
            chunk.seen_keys.add(resource_key)
            previous_key = resource_key
    if chunk.items:
        await _persist_compacted_chunk(write_conn, table_ref, lineage, chunk)
        emitted_shards += 1
    for path in paths:
        path.unlink(missing_ok=True)
    return emitted_shards, overflow_records


async def _rewrite_compacted_shards(
    write_conn: Any,
    table_ref: str,
    lineage: proof_store._ProofLineage,
    record_spool: proof_store._RecordSpool,
    directory: Path,
    target_rows: int,
) -> int:
    """Replace fragmented shards with lossless compacted shards inside the active transaction."""

    await write_conn.execute(
        f"DELETE FROM {table_ref} WHERE dataset_id=$1;",
        lineage.dataset_id,
    )
    total_emitted = 0
    pass_ordinal = 0
    current_spool = record_spool
    while True:
        overflow_dir = directory / f"overflow-{pass_ordinal:06d}"
        overflow_dir.mkdir()
        overflow_spool = proof_store._RecordSpool(overflow_dir, should_deduplicate=True, sort_by_identity=True)
        emitted_shards, overflow_records = await _compact_single_pass(
            write_conn,
            table_ref,
            lineage,
            current_spool,
            overflow_spool,
            target_rows,
        )
        total_emitted += emitted_shards
        if overflow_records == 0:
            break
        current_spool = overflow_spool
        pass_ordinal += 1
    if total_emitted <= 0:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory durable proof shards are missing")
    return total_emitted


async def _run_compaction_rewrite(
    write_conn: Any,
    table_ref: str,
    lineage: proof_store._ProofLineage,
    options: ProofCompactionOptions,
) -> int:
    """Load, validate, and replace oversized shards inside one temporary spool workspace."""

    started = time.monotonic()
    await emit_stage2_progress(
        "proof_compaction:load",
        is_forced=True,
        logger=logger,
        log_message=f"Stage 2 proof_compaction starting dataset_id={lineage.dataset_id}",
    )
    with tempfile.TemporaryDirectory(prefix="healthporta-provider-proof-compact-") as temporary:
        directory = Path(temporary)
        record_spool = proof_store._RecordSpool(directory / "records", should_deduplicate=True, sort_by_identity=True)
        record_spool.directory.mkdir()
        loaded_shards = await _load_compaction_spool(
            write_conn,
            table_ref,
            lineage,
            record_spool,
        )
        if loaded_shards <= options.shard_threshold:
            return 0
        await emit_stage2_progress(
            f"proof_compaction:rewrite:{loaded_shards}",
            is_forced=True,
            counters_by_name={"proof_compaction_shards_loaded": loaded_shards},
        )
        compacted_shards = await _rewrite_compacted_shards(
            write_conn,
            table_ref,
            lineage,
            record_spool,
            directory,
            options.target_rows,
        )
    logger.info(
        "Compacted durable proof shards dataset_id=%s old_shards=%s compacted_shards=%s target_rows=%s elapsed=%.2fs",
        lineage.dataset_id,
        loaded_shards,
        compacted_shards,
        options.target_rows,
        elapsed_seconds(started),
    )
    return compacted_shards


async def compact_stored_dataset_proof_shards(
    connection: Any,
    schema: str,
    compaction_target: ProofCompactionTarget,
    *,
    options: ProofCompactionOptions | None = None,
) -> int:
    """Losslessly coalesce oversized candidate proof shard sets; return compacted shard count or 0."""

    resolved_options = options or ProofCompactionOptions(
        shard_threshold=COMPACT_PROOF_SHARD_THRESHOLD,
        target_rows=COMPACT_PROOF_SHARD_TARGET_ROWS,
    )
    if resolved_options.shard_threshold < 1 or resolved_options.target_rows < 1:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof compaction bounds are invalid")
    if resolved_options.proof_table is not None:
        return 0
    lineage = proof_store._validated_proof_lineage(
        dataset_id=compaction_target.dataset_id,
        endpoint_id=compaction_target.endpoint_id,
        acquisition_root_run_id=compaction_target.acquisition_root_run_id,
        source_ids=compaction_target.source_ids,
        selected_resources=compaction_target.selected_resources,
        proof_resource_scope=compaction_target.proof_resource_scope,
    )
    publisher = await require_proof_executor(connection, schema)
    write_conn = await proof_store._proof_write_connection(publisher)
    if write_conn.is_in_transaction() is not True:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof transaction required")
    table_ref = proof_store._proof_relation(schema)
    existing_count = int(
        await write_conn.fetchval(
            f"SELECT count(*) FROM {table_ref} WHERE dataset_id=$1;",
            lineage.dataset_id,
        )
        or 0
    )
    if existing_count <= resolved_options.shard_threshold:
        return 0
    parent_by_field = await lock_proof_parent(publisher, lineage.dataset_id, acquiring=False)
    _assert_mutable_compaction_parent(parent_by_field, lineage)
    return await _run_compaction_rewrite(write_conn, table_ref, lineage, resolved_options)


async def build_compacted_stored_dataset_proof(
    connection: Any,
    schema: str,
    *,
    candidate: Any,
    acquisition_root_run_id: str,
    proof_resource_scope: Iterable[str] | None,
    proof_builder: Any = proof_store.build_stored_dataset_proof,
) -> proof_store.ProviderDirectoryStoredProof:
    """Compact oversized candidate shard sets when a publisher transaction is active, then seal proof."""

    options = proof_store.ProviderDirectoryStoredProofOptions(
        proof_resource_scope=proof_resource_scope,
        expected_resource_hash_contract=candidate.resource_hash_contract,
        expected_semantic_projection_as_of=candidate.semantic_projection_as_of,
    )
    if (
        isinstance(connection, ConnectionProxy)
        and proof_builder is proof_store.build_stored_dataset_proof
        and policy_scope._PUBLISHER.get() is not None
    ):
        await compact_stored_dataset_proof_shards(
            connection,
            schema,
            ProofCompactionTarget(
                dataset_id=candidate.dataset_id,
                endpoint_id=candidate.endpoint_id,
                acquisition_root_run_id=acquisition_root_run_id,
                source_ids=candidate.source_ids,
                selected_resources=candidate.selected_resources,
                proof_resource_scope=proof_resource_scope,
            ),
        )
    return await proof_builder(
        connection,
        schema,
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        acquisition_root_run_id=acquisition_root_run_id,
        source_ids=candidate.source_ids,
        selected_resources=candidate.selected_resources,
        options=options,
    )


__all__ = [
    "COMPACT_PROOF_SHARD_TARGET_ROWS",
    "COMPACT_PROOF_SHARD_THRESHOLD",
    "ProofCompactionOptions",
    "ProofCompactionTarget",
    "build_compacted_stored_dataset_proof",
    "compact_stored_dataset_proof_shards",
]
