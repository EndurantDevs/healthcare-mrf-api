# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fast parallel shard validation, disjoint zero-spool merge, and precomputed proof scope."""

from __future__ import annotations

import asyncio
import hashlib
import heapq
import json
import logging
import re
import threading
import time
import zlib
from collections.abc import Generator, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from db.connection import ConnectionProxy
from process.provider_directory_stage2_progress import elapsed_seconds, emit_stage2_progress

try:
    import meteorjson as orjson
except ImportError:
    orjson = None

_LOGGER = logging.getLogger(__name__)
_SIMPLE_KEY_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_IO_BUFFER_BYTES = 256 * 1024
_HEADER_PAGE_SIZE = 1024
_MAX_DISJOINT_BATCH_SHARDS = 64
_MAX_DISJOINT_BATCH_ROWS = 65_536
_MAX_BATCH_COMPRESSED_BYTES = 8 * 1024 * 1024
_DECODE_CHUNK_SHARDS = 8
_DECODE_WORKERS = 4
_CANCEL_CHECK_ROWS = 4096


@dataclass(frozen=True)
class PrecomputedStoredProof:
    """Stored proof computed outside the validation write transaction and verified by shard inventory."""

    schema: str
    dataset_id: str
    endpoint_id: str
    acquisition_root_run_id: str
    source_ids: tuple[str, ...]
    selected_resources: tuple[str, ...]
    proof_resource_scope: tuple[str, ...] | None
    expected_resource_hash_contract: str | None
    expected_semantic_projection_as_of: str | None
    shard_inventory: tuple[tuple[str, str, str, int], ...]
    proof: Any


_PRECOMPUTED_PROOF: ContextVar[PrecomputedStoredProof | None] = ContextVar(
    "provider_directory_precomputed_stored_proof",
    default=None,
)


@contextmanager
def precomputed_stored_proof_scope(precomputed: PrecomputedStoredProof | None):
    """Bind a precomputed stored proof for inventory-verified reuse inside the validation transaction."""
    token = _PRECOMPUTED_PROOF.set(precomputed)
    try:
        yield
    finally:
        _PRECOMPUTED_PROOF.reset(token)


def _escape_identity_component(raw: bytes) -> bytes:
    """Apply a prefix-free, order-preserving byte escape avoiding NUL (0x00) and LF (0x0A)."""
    if b"\x00" not in raw and b"\x01" not in raw and b"\n" not in raw and b"\x0b" not in raw:
        return raw
    return (
        raw.replace(b"\x01", b"\x01\x02")
        .replace(b"\x00", b"\x01\x01")
        .replace(b"\x0b", b"\x0b\x02")
        .replace(b"\n", b"\x0b\x01")
    )


def _extract_simple_identity_bytes(line: bytes) -> tuple[bytes, bytes] | None:
    """Extract unescaped UTF-8 (resource_type, resource_id) bytes from a JSON proof line when safe."""
    if not line.startswith(b'["'):
        return None
    sep1 = line.find(b'","', 2)
    if sep1 <= 2:
        return None
    sep2 = line.find(b'","', sep1 + 3)
    if sep2 <= sep1 + 3:
        return None
    rt_raw = line[2:sep1]
    rid_raw = line[sep1 + 3 : sep2]
    if b"\\" in rt_raw or b'"' in rt_raw or b"\\" in rid_raw or b'"' in rid_raw:
        return None
    return rt_raw, rid_raw


def frame_identity_record_line(line: bytes) -> bytes:
    """Prefix a JSON proof line with an order-preserving (resource_type, resource_id) sort key."""
    simple = _extract_simple_identity_bytes(line)
    if simple is not None:
        rt_bytes, rid_bytes = simple
    else:
        fields = load_json_bytes(line)
        rt_bytes = str(fields[0]).encode("utf-8")
        rid_bytes = str(fields[1]).encode("utf-8")
    return _escape_identity_component(rt_bytes) + b"\x00" + _escape_identity_component(rid_bytes) + b"\x00" + line


def unframe_identity_record_line(proof_store: Any, framed: bytes) -> bytes:
    """Strip the order-preserving identity sort-key prefix from a framed proof spool line."""
    first_sep = framed.find(b"\x00")
    second_sep = framed.find(b"\x00", first_sep + 1) if first_sep >= 0 else -1
    if second_sep < 0:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof spool framing changed")
    return framed[second_sep + 1 :]


def load_json_bytes(raw_bytes: bytes) -> Any:
    """Decode UTF-8 JSON bytes using orjson with stdlib fallback for edge integers."""
    if orjson is not None:
        try:
            return orjson.loads(raw_bytes)
        except ValueError:
            return json.loads(raw_bytes)
    return json.loads(raw_bytes)


def is_canonical_hash_list(candidate_hashes: Any, hash_re: re.Pattern[str]) -> bool:
    """Validate a strictly ascending list of lowercase 64-hex SHA-256 strings without allocating."""
    if not isinstance(candidate_hashes, list):
        return False
    if not candidate_hashes:
        return True
    previous_digest: str | None = None
    for digest_text in candidate_hashes:
        if not isinstance(digest_text, str) or len(digest_text) != 64 or hash_re.fullmatch(digest_text) is None:
            return False
        if previous_digest is not None and digest_text <= previous_digest:
            return False
        previous_digest = digest_text
    return True


def encode_identity_triple(resource_type: str, resource_id: str, payload_hash: str, stable_json_fn: Any) -> bytes:
    """Encode [resource_type, resource_id, payload_hash] byte-identically to canonical json.dumps."""
    if _SIMPLE_KEY_RE.fullmatch(resource_type) is not None and _SIMPLE_KEY_RE.fullmatch(resource_id) is not None:
        return f'["{resource_type}","{resource_id}","{payload_hash}"]'.encode()
    return stable_json_fn([resource_type, resource_id, payload_hash]).encode()


def composed_hash_fast(base_hash: str, name_hashes: list[str]) -> str:
    """Match sha256(json.dumps({'base_hash': base, 'name_hashes': names}, sort_keys=True)) for validated hashes."""
    joined_hashes = ", ".join(f'"{digest_text}"' for digest_text in name_hashes)
    return hashlib.sha256(f'{{"base_hash": "{base_hash}", "name_hashes": [{joined_hashes}]}}'.encode()).hexdigest()


def is_sql_shard_connection(connection: Any) -> bool:
    """Return True only for real SQL connections supporting arbitrary SELECT queries."""
    if isinstance(connection, ConnectionProxy):
        return True
    return type(connection).__name__ == "_FrozenSourceRows" and hasattr(connection, "all")


def decompress_and_verify_batch(
    proof_store: Any,
    raw_rows: list[Any],
    *,
    executor: ThreadPoolExecutor | None,
) -> list[tuple[dict[str, Any], bytes]]:
    """Verify artifact digests and zlib-decompress one shard page across threads (GIL-free)."""
    prepared_entries: list[tuple[dict[str, Any], bytes]] = []
    for raw_entry in raw_rows:
        row_by_field = proof_store._row_mapping(raw_entry)
        compressed = bytes(row_by_field.pop("payload_bytes"))
        prepared_entries.append((row_by_field, compressed))

    def _check_one(shard_entry: tuple[dict[str, Any], bytes]) -> tuple[dict[str, Any], bytes]:
        row_by_field, compressed = shard_entry
        if hashlib.sha256(compressed).hexdigest() != row_by_field.get("artifact_sha256") or len(
            compressed
        ) != row_by_field.get("artifact_byte_count"):
            raise proof_store.ProviderDirectoryProofStoreError("provider directory proof artifact changed")
        try:
            uncompressed = zlib.decompress(compressed)
        except zlib.error as error:
            raise proof_store.ProviderDirectoryProofStoreError(
                "provider directory proof artifact is invalid"
            ) from error
        if not uncompressed.endswith(b"\n") or hashlib.sha256(uncompressed).hexdigest() != row_by_field.get(
            "input_sha256"
        ):
            raise proof_store.ProviderDirectoryProofStoreError("provider directory proof input changed")
        return row_by_field, uncompressed

    if executor is not None and len(prepared_entries) >= 4:
        return list(executor.map(_check_one, prepared_entries))
    return [_check_one(shard_entry) for shard_entry in prepared_entries]


def validate_uncompressed_shard(
    proof_store: Any,
    row_by_field: dict[str, Any],
    uncompressed: bytes,
    *,
    is_simple_key_mode: bool = False,
) -> tuple[list[bytes], list[list[Any]] | None, dict[str, Any], bool]:
    """Single-pass shard line validation without retaining duplicate key/set allocations."""
    record_lines = uncompressed[:-1].split(b"\n")
    if len(record_lines) != row_by_field.get("resource_count") or not all(record_lines):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof row count changed")
    prev_key: tuple[str, str] | None = None
    first_identity: list[Any] | None = None
    last_identity: list[Any] | None = None
    count_by_type: dict[str, int] = {}
    decoded_entries: list[list[Any]] | None = [] if is_simple_key_mode else None
    has_only_simple_keys = True
    for line in record_lines:
        parsed_fields = proof_store._decoded_record(line)
        resource_type, resource_id = parsed_fields[0], parsed_fields[1]
        identity_key = (resource_type, resource_id)
        if prev_key is not None and identity_key <= prev_key:
            raise proof_store.ProviderDirectoryProofStoreError("provider directory proof shard order changed")
        prev_key = identity_key
        if first_identity is None:
            first_identity = parsed_fields[:3]
        last_identity = parsed_fields[:3]
        count_by_type[resource_type] = count_by_type.get(resource_type, 0) + 1
        if is_simple_key_mode and has_only_simple_keys:
            has_only_simple_keys = (
                _SIMPLE_KEY_RE.fullmatch(resource_type) is not None
                and _SIMPLE_KEY_RE.fullmatch(resource_id) is not None
            )
        if decoded_entries is not None:
            decoded_entries.append(parsed_fields)
    descriptor_by_field = {
        "source_ids_json": proof_store._decoded_json_field(row_by_field, "source_ids_json"),
        "resource_counts_json": proof_store._decoded_json_field(row_by_field, "resource_counts_json"),
        "first_identity_json": proof_store._decoded_json_field(row_by_field, "first_identity_json"),
        "last_identity_json": proof_store._decoded_json_field(row_by_field, "last_identity_json"),
    }
    if (
        descriptor_by_field["resource_counts_json"] != dict(sorted(count_by_type.items()))
        or descriptor_by_field["first_identity_json"] != first_identity
        or descriptor_by_field["last_identity_json"] != last_identity
    ):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof shard descriptor changed")
    return record_lines, decoded_entries, descriptor_by_field, has_only_simple_keys


def _valid_identity_bound(bound_fields: Any) -> tuple[str, str] | None:
    if (
        isinstance(bound_fields, list)
        and len(bound_fields) == 3
        and all(isinstance(part, str) and bool(part) for part in bound_fields)
        and _SIMPLE_KEY_RE.fullmatch(bound_fields[0]) is not None
        and _SIMPLE_KEY_RE.fullmatch(bound_fields[1]) is not None
    ):
        return bound_fields[0], bound_fields[1]
    return None


def ordered_disjoint_shard_ids(proof_store: Any, headers: list[dict[str, Any]]) -> list[str] | None:
    """Return shard IDs ordered by first_identity when all shards cover strictly disjoint key ranges."""
    keyed_bounds: list[tuple[tuple[str, str], tuple[str, str], str]] = []
    for header in headers:
        first_bound = _valid_identity_bound(proof_store._decoded_json_field(header, "first_identity_json"))
        last_bound = _valid_identity_bound(proof_store._decoded_json_field(header, "last_identity_json"))
        if first_bound is None or last_bound is None or first_bound > last_bound:
            return None
        keyed_bounds.append((first_bound, last_bound, str(header["shard_id"])))
    if not keyed_bounds:
        return None
    keyed_bounds.sort(key=lambda bound_tuple: (bound_tuple[0], bound_tuple[2]))
    for index in range(1, len(keyed_bounds)):
        if keyed_bounds[index - 1][1] >= keyed_bounds[index][0]:
            return None
    return [bound_tuple[2] for bound_tuple in keyed_bounds]


async def _fetch_shard_headers(connection: Any, table_ref: str, dataset_id: str) -> list[dict[str, Any]]:
    headers: list[dict[str, Any]] = []
    after_shard_id = ""
    while True:
        page_rows = await connection.all(
            f"""
            SELECT shard_id, resource_count, artifact_byte_count, first_identity_json, last_identity_json
              FROM {table_ref}
             WHERE dataset_id=:dataset_id AND shard_id > :after_shard_id
             ORDER BY shard_id LIMIT {_HEADER_PAGE_SIZE};
            """,
            dataset_id=dataset_id,
            after_shard_id=after_shard_id,
        )
        if not page_rows:
            break
        for raw_entry in page_rows:
            headers.append(dict(raw_entry._mapping) if hasattr(raw_entry, "_mapping") else dict(raw_entry))
        after_shard_id = str(headers[-1]["shard_id"])
        if len(page_rows) < _HEADER_PAGE_SIZE:
            break
    return headers


def _plan_disjoint_batches(ordered_ids: list[str], headers: list[dict[str, Any]]) -> list[list[str]]:
    """Group ordered shard IDs within shard-count, row-count, and compressed-byte budgets."""
    sizes_by_id = {
        str(header["shard_id"]): (int(header.get("resource_count") or 0), int(header.get("artifact_byte_count") or 0))
        for header in headers
    }
    batches: list[list[str]] = []
    current_ids: list[str] = []
    current_rows = 0
    current_bytes = 0
    for shard_id in ordered_ids:
        shard_rows, shard_bytes = sizes_by_id.get(shard_id, (0, 0))
        if current_ids and (
            len(current_ids) >= _MAX_DISJOINT_BATCH_SHARDS
            or current_rows + shard_rows > _MAX_DISJOINT_BATCH_ROWS
            or current_bytes + shard_bytes > _MAX_BATCH_COMPRESSED_BYTES
        ):
            batches.append(current_ids)
            current_ids = []
            current_rows = 0
            current_bytes = 0
        current_ids.append(shard_id)
        current_rows += shard_rows
        current_bytes += shard_bytes
    if current_ids:
        batches.append(current_ids)
    return batches


def _iter_compressed_subchunks(raw_rows: list[Any]) -> Generator[list[Any]]:
    """Yield small sub-chunks bounded by shard count and compressed byte size."""
    subchunk_entries: list[Any] = []
    subchunk_bytes = 0
    for raw_entry in raw_rows:
        entry_by_field = raw_entry._mapping if hasattr(raw_entry, "_mapping") else raw_entry
        entry_bytes = int(entry_by_field.get("artifact_byte_count") or 0)
        if subchunk_entries and (
            len(subchunk_entries) >= _DECODE_CHUNK_SHARDS or subchunk_bytes + entry_bytes > _MAX_BATCH_COMPRESSED_BYTES
        ):
            yield subchunk_entries
            subchunk_entries = []
            subchunk_bytes = 0
        subchunk_entries.append(raw_entry)
        subchunk_bytes += entry_bytes
    if subchunk_entries:
        yield subchunk_entries


def _build_public_descriptor(
    dataset_id: str,
    row_by_field: Mapping[str, Any],
    descriptor_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    public_by_field = {
        field_name: (descriptor_by_field[field_name] if field_name in descriptor_by_field else field_val)
        for field_name, field_val in row_by_field.items()
    }
    public_by_field["dataset_id"] = dataset_id
    return public_by_field


@dataclass
class _DisjointFoldState:
    """Mutable fold state for streaming strictly disjoint shards one by one."""

    accumulator: Any
    npi_spool: Any
    shard_descriptors: list[dict[str, Any]]
    last_key: tuple[str, str] | None = None
    total_rows: int = 0


def _fold_one_disjoint_shard(
    proof_store: Any,
    dataset_id: str,
    row_by_field: dict[str, Any],
    uncompressed: bytes,
    fold_state: _DisjointFoldState,
) -> int | None:
    _lines, decoded_entries, descriptor_by_field, has_only_simple_keys = validate_uncompressed_shard(
        proof_store, row_by_field, uncompressed, is_simple_key_mode=True
    )
    if not has_only_simple_keys or decoded_entries is None:
        return None
    first_key = (decoded_entries[0][0], decoded_entries[0][1])
    if fold_state.last_key is not None and first_key <= fold_state.last_key:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof merge order changed")
    for parsed_fields in decoded_entries:
        fold_state.accumulator.add_record_group([parsed_fields], fold_state.npi_spool)
    fold_state.last_key = (decoded_entries[-1][0], decoded_entries[-1][1])
    folded_count = len(decoded_entries)
    fold_state.total_rows += folded_count
    fold_state.shard_descriptors.append(_build_public_descriptor(dataset_id, row_by_field, descriptor_by_field))
    return folded_count


def _fold_disjoint_batch_sync(
    proof_store: Any,
    dataset_id: str,
    ordered_ids: list[str],
    raw_rows: list[Any],
    fold_state: _DisjointFoldState,
    executor: ThreadPoolExecutor,
    cancel_event: threading.Event,
) -> int | None:
    """Decompress in byte-bounded sub-chunks and fold each validated shard immediately to bound RAM."""
    raw_by_id = {
        str((entry._mapping if hasattr(entry, "_mapping") else entry)["shard_id"]): entry for entry in raw_rows
    }
    if len(raw_by_id) != len(ordered_ids):
        raise proof_store.ProviderDirectoryProofStoreError("provider directory durable proof shards are missing")
    ordered_entries: list[Any] = []
    for shard_id in ordered_ids:
        matched_raw = raw_by_id.get(shard_id)
        if matched_raw is None:
            raise proof_store.ProviderDirectoryProofStoreError("provider directory durable proof shards are missing")
        ordered_entries.append(matched_raw)
    total_folded = 0
    for subchunk_entries in _iter_compressed_subchunks(ordered_entries):
        if cancel_event.is_set():
            raise asyncio.CancelledError()
        for row_by_field, uncompressed in decompress_and_verify_batch(proof_store, subchunk_entries, executor=executor):
            if cancel_event.is_set():
                raise asyncio.CancelledError()
            folded_count = _fold_one_disjoint_shard(proof_store, dataset_id, row_by_field, uncompressed, fold_state)
            if folded_count is None:
                return None
            total_folded += folded_count
    return total_folded


async def _drain_worker_task(worker_task: asyncio.Task[Any], cancel_event: threading.Event) -> None:
    """Signal cancel_event and wait until the worker thread exits, even across repeated cancellations."""
    cancel_event.set()
    while not worker_task.done():
        try:
            await asyncio.shield(worker_task)
        except asyncio.CancelledError:
            continue
        except BaseException:
            return


async def _await_pipelined_batch(
    fetch_coro: Any,
    worker_task: asyncio.Task[Any],
    cancel_event: threading.Event,
) -> tuple[Any, Any]:
    try:
        next_page = await fetch_coro if fetch_coro is not None else []
        worker_output = await asyncio.shield(worker_task)
        return next_page, worker_output
    except BaseException:
        await _drain_worker_task(worker_task, cancel_event)
        raise


def _pack_merged_tuple(merged: Any, distinct_npis: int, npi_sha256: str) -> tuple[Any, ...]:
    metrics_by_name = dict(merged.source_metrics_by_name)
    metrics_by_name["distinct_npis"] = distinct_npis
    return (
        merged.dataset_hash,
        merged.resource_count,
        merged.resource_hash_by_type,
        merged.resource_count_by_type,
        metrics_by_name,
        npi_sha256,
        merged.resource_hash_contract,
        merged.semantic_union_diagnostics,
    )


async def _stream_disjoint_batches(
    proof_store: Any,
    connection: Any,
    query: str,
    dataset_id: str,
    batches: list[list[str]],
    fold_state: _DisjointFoldState,
) -> list[dict[str, Any]] | None:
    total_shards = sum(len(batch_ids) for batch_ids in batches)
    with ThreadPoolExecutor(max_workers=_DECODE_WORKERS) as executor:
        raw_rows = await connection.all(query, dataset_id=dataset_id, shard_ids=batches[0])
        for index, batch_ids in enumerate(batches):
            cancel_event = threading.Event()
            worker_task = asyncio.create_task(
                asyncio.to_thread(
                    _fold_disjoint_batch_sync,
                    proof_store,
                    dataset_id,
                    batch_ids,
                    raw_rows,
                    fold_state,
                    executor,
                    cancel_event,
                )
            )
            next_fetch = (
                connection.all(query, dataset_id=dataset_id, shard_ids=batches[index + 1])
                if index + 1 < len(batches)
                else None
            )
            raw_rows, folded_count = await _await_pipelined_batch(next_fetch, worker_task, cancel_event)
            if folded_count is None:
                return None
            loaded_count = len(fold_state.shard_descriptors)
            await emit_stage2_progress(
                f"proof_merge:disjoint:{loaded_count}/{total_shards}",
                phase_key="proof_merge:disjoint",
                counters_by_name={"proof_shards_loaded": loaded_count, "proof_rows_merged": fold_state.total_rows},
                logger=_LOGGER,
                log_message=(
                    f"Stage 2 proof_merge progress dataset_id={dataset_id} "
                    f"shards={loaded_count}/{total_shards} rows={fold_state.total_rows}"
                ),
            )
    return fold_state.shard_descriptors


async def try_merge_disjoint_shards(
    proof_store: Any,
    connection: Any,
    table_ref: str,
    dataset_id: str,
    spool_root: Path,
    *,
    after_load: Any = None,
) -> tuple[list[dict[str, Any]], tuple[Any, ...]] | None:
    """Stream-merge strictly disjoint shards in key order without spilling record_spool to disk."""
    started_monotonic = time.monotonic()
    headers = await _fetch_shard_headers(connection, table_ref, dataset_id)
    if not headers:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory durable proof shards are missing")
    ordered_ids = ordered_disjoint_shard_ids(proof_store, headers)
    if ordered_ids is None:
        return None
    npi_spool = proof_store._RecordSpool(spool_root / "disjoint-npis", should_deduplicate=True)
    npi_spool.directory.mkdir()
    await emit_stage2_progress(
        f"proof_merge:disjoint:0/{len(ordered_ids)}",
        phase_key="proof_merge:disjoint",
        is_forced=True,
        counters_by_name={"proof_shards_total": len(ordered_ids)},
        logger=_LOGGER,
        log_message=f"Stage 2 proof_merge starting dataset_id={dataset_id} mode=disjoint shards={len(ordered_ids)}",
    )
    query = (
        "SELECT shard_id, endpoint_id, acquisition_root_run_id, "
        "source_ids_json, resource_count, resource_counts_json, "
        "first_identity_json, last_identity_json, input_sha256, "
        "artifact_sha256, artifact_byte_count, payload_bytes "
        f"FROM {table_ref} WHERE dataset_id=:dataset_id AND shard_id = ANY(CAST(:shard_ids AS text[]));"
    )
    accumulator = proof_store._ResourceProofAccumulator()
    batches = _plan_disjoint_batches(ordered_ids, headers)
    fold_state = _DisjointFoldState(accumulator=accumulator, npi_spool=npi_spool, shard_descriptors=[])
    shard_descriptors = await _stream_disjoint_batches(proof_store, connection, query, dataset_id, batches, fold_state)
    if shard_descriptors is None:
        return None
    if after_load is not None:
        await after_load()
    merged = accumulator.summary()
    cancel_event = threading.Event()
    distinct_npis, npi_sha256 = await run_cancellable_thread(
        _complete_npi_spool_sync, proof_store, npi_spool, cancel_event, cancel_event=cancel_event
    )
    shard_descriptors.sort(key=lambda desc: str(desc["shard_id"]))
    _LOGGER.info(
        "Stage 2 proof_merge finished dataset_id=%s mode=disjoint shards=%s rows=%s elapsed=%.2fs",
        dataset_id,
        len(ordered_ids),
        merged.resource_count,
        elapsed_seconds(started_monotonic),
    )
    return shard_descriptors, _pack_merged_tuple(merged, distinct_npis, npi_sha256)


def _iter_verified_spool_lines(proof_store: Any, path: Path, expected_sha256: str | None) -> Generator[bytes]:
    hasher = hashlib.sha256() if expected_sha256 is not None else None
    with path.open("rb", buffering=_IO_BUFFER_BYTES) as handle:
        for line in handle:
            if hasher is not None:
                hasher.update(line)
            if not line.endswith(b"\n"):
                raise proof_store.ProviderDirectoryProofStoreError("provider directory proof spool framing changed")
            yield line[:-1]
    if hasher is not None and hasher.hexdigest() != expected_sha256:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory proof spool framing changed")


def _merge_spool_group_sync(
    proof_store: Any,
    selected_paths: list[Path],
    output_path: Path,
    digests_by_path: dict[Path, str],
    cancel_event: threading.Event,
) -> None:
    out_hasher = hashlib.sha256()
    should_track_digest = all(path in digests_by_path for path in selected_paths)
    with ExitStack() as streams:
        readers = []
        for path in selected_paths:
            reader = _iter_verified_spool_lines(
                proof_store, path, digests_by_path.get(path) if should_track_digest else None
            )
            streams.callback(reader.close)
            readers.append(reader)
        output = streams.enter_context(output_path.open("wb", buffering=_IO_BUFFER_BYTES))
        prev_line: bytes | None = None
        for row_count, line in enumerate(heapq.merge(*readers), 1):
            if row_count % _CANCEL_CHECK_ROWS == 0 and cancel_event.is_set():
                raise asyncio.CancelledError()
            if line == prev_line:
                continue
            prev_line = line
            framed = line + b"\n"
            output.write(framed)
            if should_track_digest:
                out_hasher.update(framed)
    for path in selected_paths:
        digests_by_path.pop(path, None)
        path.unlink()
    if should_track_digest:
        digests_by_path[output_path] = out_hasher.hexdigest()


def _compact_spool_sync(proof_store: Any, spool: Any, cancel_event: threading.Event) -> list[Path]:
    spool.flush()
    paths = list(spool.paths)
    digests_by_path: dict[Path, str] = getattr(spool, "file_digests", {})
    merge_ordinal = 0
    fan_in = proof_store._MERGE_FAN_IN
    while len(paths) > fan_in:
        next_paths: list[Path] = []
        for offset in range(0, len(paths), fan_in):
            selected_paths = paths[offset : offset + fan_in]
            output_path = spool.directory / f"merge-{merge_ordinal:06d}.ndjson"
            _merge_spool_group_sync(proof_store, selected_paths, output_path, digests_by_path, cancel_event)
            next_paths.append(output_path)
            merge_ordinal += 1
        paths = next_paths
    return paths


def _complete_npi_spool_sync(proof_store: Any, npi_spool: Any, cancel_event: threading.Event) -> tuple[int, str]:
    npi_paths = _compact_spool_sync(proof_store, npi_spool, cancel_event)
    distinct_npis = 0
    npi_digest = hashlib.sha256()
    previous_npi: bytes | None = None
    digests_by_path: dict[Path, str] = getattr(npi_spool, "file_digests", {})
    with ExitStack() as streams:
        readers = []
        for path in npi_paths:
            reader = _iter_verified_spool_lines(proof_store, path, digests_by_path.get(path))
            streams.callback(reader.close)
            readers.append(reader)
        for row_count, npi_bytes in enumerate(heapq.merge(*readers), 1):
            if row_count % _CANCEL_CHECK_ROWS == 0 and cancel_event.is_set():
                raise asyncio.CancelledError()
            if npi_bytes == previous_npi:
                continue
            if distinct_npis:
                npi_digest.update(b"\n")
            npi_digest.update(npi_bytes)
            previous_npi = npi_bytes
            distinct_npis += 1
    return distinct_npis, npi_digest.hexdigest()


def complete_spools_verified_sync(
    proof_store: Any,
    record_spool: Any,
    npi_spool: Any,
    cancel_event: threading.Event,
    *,
    is_spool_prevalidated: bool,
) -> tuple[Any, ...]:
    """Complete record and NPI spools off the event loop, verifying per-file SHA-256 on read-back."""
    paths = _compact_spool_sync(proof_store, record_spool, cancel_event)
    digests_by_path: dict[Path, str] = getattr(record_spool, "file_digests", {})
    is_digest_verified = is_spool_prevalidated and all(path in digests_by_path for path in paths)
    accumulator = proof_store._ResourceProofAccumulator()
    current_key: tuple[str, str] | None = None
    current_entries: list[list[Any]] = []
    with ExitStack() as streams:
        readers = []
        for path in paths:
            reader = _iter_verified_spool_lines(
                proof_store, path, digests_by_path.get(path) if is_digest_verified else None
            )
            streams.callback(reader.close)
            readers.append(reader)
        prev_line: bytes | None = None
        should_unframe = bool(getattr(record_spool, "sort_by_identity", False))
        for row_count, raw_line in enumerate(heapq.merge(*readers), 1):
            if row_count % _CANCEL_CHECK_ROWS == 0 and cancel_event.is_set():
                raise asyncio.CancelledError()
            if raw_line == prev_line:
                continue
            prev_line = raw_line
            record_line = unframe_identity_record_line(proof_store, raw_line) if should_unframe else raw_line
            parsed_fields = (
                load_json_bytes(record_line) if is_digest_verified else proof_store._decoded_record(record_line)
            )
            identity_key = (parsed_fields[0], parsed_fields[1])
            if current_key is not None and identity_key < current_key:
                raise proof_store.ProviderDirectoryProofStoreError("provider directory proof merge order changed")
            if current_key is not None and identity_key != current_key:
                accumulator.add_record_group(current_entries, npi_spool)
                current_entries = []
            current_key = identity_key
            current_entries.append(parsed_fields)
    accumulator.add_record_group(current_entries, npi_spool)
    merged = accumulator.summary()
    distinct_npis, npi_sha256 = _complete_npi_spool_sync(proof_store, npi_spool, cancel_event)
    return _pack_merged_tuple(merged, distinct_npis, npi_sha256)


async def run_cancellable_thread(fn: Any, *args: Any, cancel_event: threading.Event, **kwargs: Any) -> Any:
    """Run fn in a worker thread, draining the thread cleanly across repeated cancellations."""
    thread_task = asyncio.create_task(asyncio.to_thread(fn, *args, **kwargs))
    try:
        return await asyncio.shield(thread_task)
    except BaseException:
        await _drain_worker_task(thread_task, cancel_event)
        raise


def shard_inventory_from_descriptors(descriptors: Iterable[Mapping[str, Any]]) -> tuple[tuple[str, str, str, int], ...]:
    """Project shard descriptors to exact sorted content-address tuples."""
    return tuple(
        sorted(
            (
                str(desc["shard_id"]),
                str(desc["input_sha256"]),
                str(desc["artifact_sha256"]),
                int(desc["artifact_byte_count"]),
            )
            for desc in descriptors
        )
    )


async def fetch_shard_inventory(
    connection: Any,
    table_ref: str,
    dataset_id: str,
) -> tuple[tuple[str, str, str, int], ...]:
    """Fetch exact ordered content-address tuples without reading payload_bytes."""
    inventory_tuples: list[tuple[str, str, str, int]] = []
    after_shard_id = ""
    while True:
        page_rows = await connection.all(
            f"""
            SELECT shard_id, input_sha256, artifact_sha256, artifact_byte_count
              FROM {table_ref}
             WHERE dataset_id=:dataset_id AND shard_id > :after_shard_id
             ORDER BY shard_id LIMIT {_HEADER_PAGE_SIZE};
            """,
            dataset_id=dataset_id,
            after_shard_id=after_shard_id,
        )
        if not page_rows:
            break
        for raw_entry in page_rows:
            entry_by_field = raw_entry._mapping if hasattr(raw_entry, "_mapping") else raw_entry
            inventory_tuples.append(
                (
                    str(entry_by_field["shard_id"]),
                    str(entry_by_field["input_sha256"]),
                    str(entry_by_field["artifact_sha256"]),
                    int(entry_by_field["artifact_byte_count"]),
                )
            )
        after_shard_id = inventory_tuples[-1][0]
        if len(page_rows) < _HEADER_PAGE_SIZE:
            break
    return tuple(inventory_tuples)


def load_and_spool_shards_batch_sync(
    proof_store: Any,
    dataset_id: str,
    raw_rows: list[Any],
    record_spool: Any,
    executor: ThreadPoolExecutor,
    cancel_event: threading.Event | None = None,
) -> list[dict[str, Any]]:
    """Decompress in byte-bounded sub-chunks, validate, and spool one page of durable shards."""
    descriptors: list[dict[str, Any]] = []
    for subchunk in _iter_compressed_subchunks(raw_rows):
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError()
        for row_by_field, uncompressed in decompress_and_verify_batch(proof_store, subchunk, executor=executor):
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError()
            record_lines, _decoded, descriptor_by_field, _simple = validate_uncompressed_shard(
                proof_store, row_by_field, uncompressed
            )
            for line in record_lines:
                record_spool.add(line)
            descriptors.append(_build_public_descriptor(dataset_id, row_by_field, descriptor_by_field))
    return descriptors


async def load_shards_pipelined(
    proof_store: Any,
    connection: Any,
    table_ref: str,
    dataset_id: str,
    record_spool: Any,
) -> list[dict[str, Any]]:
    """Overlap keyset page fetches with worker-thread decompression and single-pass validation."""
    query = (
        "SELECT shard_id, endpoint_id, acquisition_root_run_id, "
        "source_ids_json, resource_count, resource_counts_json, "
        "first_identity_json, last_identity_json, input_sha256, "
        "artifact_sha256, artifact_byte_count, payload_bytes "
        f"FROM {table_ref} "
        "WHERE dataset_id=:dataset_id AND shard_id > :after_shard_id "
        "ORDER BY shard_id LIMIT 128;"
    )
    descriptors: list[dict[str, Any]] = []
    after_shard_id = ""
    raw_rows = await connection.all(query, dataset_id=dataset_id, after_shard_id=after_shard_id)
    if not raw_rows:
        return descriptors
    with ThreadPoolExecutor(max_workers=_DECODE_WORKERS) as executor:
        while raw_rows:
            after_shard_id = str(proof_store._row_mapping(raw_rows[-1])["shard_id"])
            has_more = len(raw_rows) == 128
            cancel_event = threading.Event()
            process_task = asyncio.create_task(
                asyncio.to_thread(
                    load_and_spool_shards_batch_sync,
                    proof_store,
                    dataset_id,
                    raw_rows,
                    record_spool,
                    executor,
                    cancel_event,
                )
            )
            next_fetch = (
                connection.all(query, dataset_id=dataset_id, after_shard_id=after_shard_id) if has_more else None
            )
            raw_rows, batch_descriptors = await _await_pipelined_batch(next_fetch, process_task, cancel_event)
            descriptors.extend(batch_descriptors)
            await emit_stage2_progress(
                f"proof_merge:load:{len(descriptors)}",
                phase_key="proof_merge:load",
                counters_by_name={"proof_shards_loaded": len(descriptors)},
                logger=_LOGGER,
                log_message=f"Stage 2 proof_merge loading dataset_id={dataset_id} shards_loaded={len(descriptors)}",
            )
    return descriptors


async def match_precomputed_stored_proof(
    connection: Any,
    table_ref: str,
    schema: str,
    lineage: Any,
    options: Any,
) -> Any | None:
    """Reuse a precomputed stored proof only when lineage, contract, and locked shard inventory match exactly."""
    precomputed = _PRECOMPUTED_PROOF.get()
    if precomputed is None or options.proof_table is not None:
        return None
    if (
        precomputed.schema != schema
        or precomputed.dataset_id != lineage.dataset_id
        or precomputed.endpoint_id != lineage.endpoint_id
        or precomputed.acquisition_root_run_id != lineage.acquisition_root_run_id
        or precomputed.source_ids != tuple(lineage.source_ids)
        or precomputed.selected_resources != tuple(lineage.selected_resources)
        or precomputed.proof_resource_scope
        != (tuple(lineage.proof_resource_scope) if lineage.proof_resource_scope is not None else None)
        or precomputed.expected_resource_hash_contract != options.expected_resource_hash_contract
        or precomputed.expected_semantic_projection_as_of != options.expected_semantic_projection_as_of
    ):
        return None
    current_inventory = await fetch_shard_inventory(connection, table_ref, lineage.dataset_id)
    if current_inventory != precomputed.shard_inventory:
        return None
    return precomputed.proof


async def _fetch_public_shard_descriptors(
    proof_store: Any,
    connection: Any,
    table_ref: str,
    dataset_id: str,
) -> list[dict[str, Any]]:
    """Read ordered public shard descriptors without loading compressed payload bytes."""
    public_descriptors: list[dict[str, Any]] = []
    after_shard_id = ""
    while True:
        page_entries = await connection.all(
            "SELECT shard_id, endpoint_id, acquisition_root_run_id, "
            "source_ids_json, resource_count, resource_counts_json, "
            "first_identity_json, last_identity_json, input_sha256, "
            "artifact_sha256, artifact_byte_count "
            f"FROM {table_ref} "
            "WHERE dataset_id=:dataset_id AND shard_id > :after_shard_id "
            f"ORDER BY shard_id LIMIT {_HEADER_PAGE_SIZE};",
            dataset_id=dataset_id,
            after_shard_id=after_shard_id,
        )
        if not page_entries:
            return public_descriptors
        for raw_entry in page_entries:
            entry_by_field = proof_store._row_mapping(raw_entry)
            descriptor_by_field = {
                "dataset_id": dataset_id,
                "shard_id": entry_by_field["shard_id"],
                "endpoint_id": entry_by_field["endpoint_id"],
                "acquisition_root_run_id": entry_by_field["acquisition_root_run_id"],
                "source_ids_json": proof_store._decoded_json_field(entry_by_field, "source_ids_json"),
                "resource_count": entry_by_field["resource_count"],
                "resource_counts_json": proof_store._decoded_json_field(entry_by_field, "resource_counts_json"),
                "first_identity_json": proof_store._decoded_json_field(entry_by_field, "first_identity_json"),
                "last_identity_json": proof_store._decoded_json_field(entry_by_field, "last_identity_json"),
                "input_sha256": entry_by_field["input_sha256"],
                "artifact_sha256": entry_by_field["artifact_sha256"],
                "artifact_byte_count": entry_by_field["artifact_byte_count"],
            }
            public_descriptors.append(proof_store._public_shard_descriptor(descriptor_by_field))
        after_shard_id = str(public_descriptors[-1]["shard_id"])
        if len(page_entries) < _HEADER_PAGE_SIZE:
            return public_descriptors


async def verify_frozen_proof_descriptors(
    proof_store: Any,
    connection: Any,
    schema: str,
    lineage_by_field: Mapping[str, Any],
    expected_metadata: Any,
    options: Any,
) -> Any | None:
    """Verify frozen proof shard descriptors against sealed header metadata without decompressing payloads."""
    from db.plan_release_storage import storage_relation

    table_ref = (
        proof_store._proof_relation(schema)
        if options.proof_table is None
        else storage_relation(schema, options.proof_table)
    )
    dataset_id = str(lineage_by_field["dataset_id"])
    public_descriptors = await _fetch_public_shard_descriptors(proof_store, connection, table_ref, dataset_id)
    if not public_descriptors:
        raise proof_store.ProviderDirectoryProofStoreError("provider directory durable proof shards are missing")
    try:
        validated_by_field = proof_store.validate_stored_dataset_proof_metadata(
            expected_metadata,
            dataset_id=dataset_id,
            endpoint_id=lineage_by_field["endpoint_id"],
            acquisition_root_run_id=lineage_by_field["acquisition_root_run_id"],
            source_ids=lineage_by_field["source_ids"],
            selected_resources=lineage_by_field["selected_resources"],
            options=options,
        )
    except proof_store.ProviderDirectoryProofStoreError:
        return None
    if validated_by_field["shards"] != public_descriptors or validated_by_field != expected_metadata:
        return None
    return proof_store.ProviderDirectoryStoredProof(
        dataset_hash=validated_by_field["dataset_hash"],
        resource_count=validated_by_field["resource_count"],
        resource_hashes=dict(validated_by_field["resource_hashes"]),
        resource_counts=dict(validated_by_field["resource_counts"]),
        source_metrics=dict(validated_by_field["source_metrics"]),
        metadata=validated_by_field,
    )
