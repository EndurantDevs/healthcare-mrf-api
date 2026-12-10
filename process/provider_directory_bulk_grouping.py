# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Group a bulk export's prepared merged roles on local disk, so each merged role is staged once."""

from __future__ import annotations

import json
import os
import shutil
import zlib
from collections.abc import Iterable, Iterator
from compression import zstd
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import meteorjson as orjson

from process.provider_directory_role_merge import NATIVE_ROLES, RoleObservationUnion, finish_merged_roles

# 510 million source roles / 2048 = about 250 thousand per partition, few enough to reduce in memory.
PARTITIONS = 2048
# 510 million 20-byte native role commitments / 256 = about 40 MiB per bucket during verification.
NATIVE_ROLE_BUCKETS = 256
# A partition's buffer becomes one independent zstd frame at this size; larger frames compress repeats better.
FRAME_BYTES = 1 << 20
NATIVE_FRAME_BYTES = 256 << 10
# Bounds one writer's memory; reaching it flushes every buffer, so the cost stays one pass per cap.
BUFFER_CAP_BYTES = 256 << 20
NATIVE_BUFFER_CAP_BYTES = 64 << 20
_NATIVE_TOKEN_BYTES = 20
_ZSTD_LEVEL = 3


def partition_of(role_id: str, partitions: int = PARTITIONS) -> int:
    """Stable across processes and runs, unlike hash()."""
    return zlib.crc32(role_id.encode()) % partitions


def encoded_row(prepared_row: dict[str, Any]) -> bytes:
    """Source values keep their exact JSON: orjson would turn wide integers into floats and NaN into null."""
    try:
        # ASCII escapes keep a lone surrogate, which UTF-8 cannot encode.
        return json.dumps(prepared_row, allow_nan=False, separators=(",", ":")).encode() + b"\n"
    except ValueError as exc:
        raise ValueError("provider_directory_bulk_group_non_finite_number") from exc


def _write_atomically(path: Path, content: bytes) -> None:
    pending_path = path.with_name(path.name + ".pending")
    with open(pending_path, "wb") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(pending_path, path)
    _fsync_directory(path.parent)


def _fsync_directory(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _done_path(directory: Path, output_index: int) -> Path:
    return Path(directory) / f"{output_index}.done"


def is_grouped(directory: Path, output_index: int) -> bool:
    """Whether an output's group files are complete and durable."""
    return _done_path(directory, output_index).exists()


def mark_loaded(directory: Path, partition: int) -> None:
    """Record, after its commit, that a partition's merged roles are staged."""
    _write_atomically(Path(directory) / f"{partition}.loaded", b"")


def is_loaded(directory: Path, partition: int) -> bool:
    """Whether a partition's merged roles were staged and committed."""
    return (Path(directory) / f"{partition}.loaded").exists()


def discard(directory: Path) -> None:
    """Delete every group file and marker of one acquisition."""
    shutil.rmtree(directory, ignore_errors=True)


def _native_roles_verified_path(directory: Path) -> Path:
    return Path(directory) / "native_roles.verified"


def is_native_roles_verified(directory: Path) -> bool:
    """Whether cross-output native-role uniqueness has been verified for this export."""
    return _native_roles_verified_path(directory).exists()


def mark_native_roles_verified(directory: Path) -> None:
    """Record that every source role identity had one consistent content across all outputs."""
    _write_atomically(_native_roles_verified_path(directory), b"")


def discard_native_roles(directory: Path) -> None:
    """Delete temporary native-role commitment buckets after verification or cleanup."""
    shutil.rmtree(Path(directory) / "native_roles", ignore_errors=True)


def _encode_native_role_tokens(entries: Any) -> list[bytes]:
    if not isinstance(entries, list) or not entries:
        raise ValueError("provider_directory_bulk_group_native_roles_missing")
    tokens: list[bytes] = []
    for entry in entries:
        if type(entry) is not str or len(entry) != 40:
            raise ValueError("provider_directory_bulk_group_native_roles_invalid")
        try:
            raw = bytes.fromhex(entry)
        except ValueError as exc:
            raise ValueError("provider_directory_bulk_group_native_roles_invalid") from exc
        if len(raw) != _NATIVE_TOKEN_BYTES:
            raise ValueError("provider_directory_bulk_group_native_roles_invalid")
        tokens.append(raw)
    return tokens


def _extract_native_role_tokens_from_line(line: bytes) -> list[bytes]:
    try:
        parsed = orjson.loads(line)
    except orjson.JSONDecodeError:
        parsed = json.loads(line)
    payload_by_field = parsed.get("payload_json") if isinstance(parsed, dict) else None
    return _encode_native_role_tokens(
        payload_by_field.get(NATIVE_ROLES) if isinstance(payload_by_field, dict) else None
    )


class GroupWriter:
    """Write the prepared roles of ONE saved output into per-partition files; one writer per worker task."""

    def __init__(
        self,
        directory: Path,
        output_index: int,
        partitions: int = PARTITIONS,
        *,
        native_buckets: int = 0,
    ) -> None:
        self.directory = Path(directory)
        self.output_index = output_index
        self.partitions = partitions
        self.native_buckets = native_buckets
        self.output_directory = self.directory / str(output_index)
        self.native_directory = self.directory / "native_roles" / str(output_index)
        if is_grouped(self.directory, output_index):
            raise ValueError("provider_directory_bulk_group_output_already_grouped")
        # Frames are appended, so a crashed attempt's files must go before this one writes.
        shutil.rmtree(self.output_directory, ignore_errors=True)
        self.output_directory.mkdir(parents=True)
        if self.native_buckets > 0:
            shutil.rmtree(self.native_directory, ignore_errors=True)
            self.native_directory.mkdir(parents=True)
        self.buffer_by_partition: dict[int, bytearray] = {}
        self.written_partitions: set[int] = set()
        self.buffered_bytes = 0
        self.native_buffer_by_bucket: dict[int, bytearray] = {}
        self.written_native_buckets: set[int] = set()
        self.native_buffered_bytes = 0
        self.row_count = 0

    def write(self, prepared_rows: Iterable[dict[str, Any]]) -> None:
        """Buffer prepared rows by partition; full buffers become frames on disk."""
        for prepared_row in prepared_rows:
            partition = partition_of(prepared_row["resource_id"], self.partitions)
            self._buffer(partition, encoded_row(prepared_row))
            if self.native_buckets > 0:
                payload_by_field = prepared_row.get("payload_json")
                entries = payload_by_field.get(NATIVE_ROLES) if isinstance(payload_by_field, dict) else None
                self._buffer_native_tokens(_encode_native_role_tokens(entries))

    def write_encoded(self, role_ids: Iterable[str], encoded_lines: Iterable[bytes]) -> None:
        """Buffer lines already encoded as encoded_row does, each with the role id it groups under."""
        for role_id, line in zip(role_ids, encoded_lines, strict=True):
            self._buffer(partition_of(role_id, self.partitions), line)
            if self.native_buckets > 0:
                self._buffer_native_tokens(_extract_native_role_tokens_from_line(line))

    def _buffer(self, partition: int, line: bytes) -> None:
        buffer = self.buffer_by_partition.setdefault(partition, bytearray())
        buffer += line
        self.buffered_bytes += len(line)
        self.row_count += 1
        if len(buffer) >= FRAME_BYTES:
            self._flush(partition)
        if self.buffered_bytes >= BUFFER_CAP_BYTES:
            self._flush_all()

    def _buffer_native_tokens(self, tokens: list[bytes]) -> None:
        for token in tokens:
            bucket = token[0] % self.native_buckets
            buffer = self.native_buffer_by_bucket.setdefault(bucket, bytearray())
            buffer += token
            self.native_buffered_bytes += len(token)
            if len(buffer) >= NATIVE_FRAME_BYTES:
                self._flush_native_bucket(bucket)
        if self.native_buffered_bytes >= NATIVE_BUFFER_CAP_BYTES:
            self._flush_all_native_buckets()

    def _flush_all(self) -> None:
        for partition in list(self.buffer_by_partition):
            self._flush(partition)

    def _flush(self, partition: int) -> None:
        buffer = self.buffer_by_partition.pop(partition)
        # Open per frame: one handle per partition would exceed common open-file limits.
        with open(self.output_directory / f"{partition}.zst", "ab") as handle:
            handle.write(zstd.compress(bytes(buffer), _ZSTD_LEVEL))
        self.buffered_bytes -= len(buffer)
        self.written_partitions.add(partition)

    def _flush_all_native_buckets(self) -> None:
        for bucket in list(self.native_buffer_by_bucket):
            self._flush_native_bucket(bucket)

    def _flush_native_bucket(self, bucket: int) -> None:
        buffer = self.native_buffer_by_bucket.pop(bucket)
        with open(self.native_directory / f"{bucket}.zst", "ab") as handle:
            handle.write(zstd.compress(bytes(buffer), _ZSTD_LEVEL))
        self.native_buffered_bytes -= len(buffer)
        self.written_native_buckets.add(bucket)

    def finish(self, source_lines: int, fallback_counts_by_reason: dict[str, int] | None = None) -> None:
        """Make every frame durable, then mark the output grouped with the lines prepared by Python, by reason."""
        self._flush_all()
        for partition in self.written_partitions:
            with open(self.output_directory / f"{partition}.zst", "rb+") as handle:
                os.fsync(handle.fileno())
        _fsync_directory(self.output_directory)
        if self.native_buckets > 0:
            self._flush_all_native_buckets()
            for bucket in self.written_native_buckets:
                with open(self.native_directory / f"{bucket}.zst", "rb+") as handle:
                    os.fsync(handle.fileno())
            _fsync_directory(self.native_directory)
            _fsync_directory(self.native_directory.parent)
        marker_by_field: dict[str, Any] = {
            "rows": self.row_count,
            "source_lines": source_lines,
            "partitions": self.partitions,
            "fallbacks": fallback_counts_by_reason or {},
        }
        if self.native_buckets > 0:
            marker_by_field["native_buckets"] = self.native_buckets
        _write_atomically(_done_path(self.directory, self.output_index), orjson.dumps(marker_by_field))


def fallback_counts(directory: Path, output_indexes: Iterable[int]) -> dict[str, int]:
    """Lines the grouped outputs prepared with the Python chain instead of natively, by reason."""
    total_by_reason: dict[str, int] = {}
    for output_index in output_indexes:
        marker_by_field = orjson.loads(_done_path(directory, output_index).read_bytes())
        for reason, count in marker_by_field.get("fallbacks", {}).items():
            total_by_reason[reason] = total_by_reason.get(reason, 0) + count
    return total_by_reason


def _grouped_lines(directory: Path, output_index: int, partition: int, partitions: int) -> Iterator[bytes]:
    """Lines one fully grouped output holds for one partition."""

    if not is_grouped(directory, output_index):
        raise ValueError("provider_directory_bulk_group_output_not_grouped")
    if orjson.loads(_done_path(directory, output_index).read_bytes())["partitions"] != partitions:
        raise ValueError("provider_directory_bulk_group_partitions_changed")
    path = directory / str(output_index) / f"{partition}.zst"
    if path.exists():
        with zstd.open(path, "rb") as handle:
            yield from handle


def verify_native_role_bucket(
    directory: Path,
    bucket: int,
    output_indexes: Iterable[int],
    partitions: int = PARTITIONS,
    native_buckets: int = NATIVE_ROLE_BUCKETS,
) -> None:
    """Refuse any source role identity observed with two different contents across all outputs."""
    root = Path(directory)
    native_tokens: list[bytes] = []
    for output_index in output_indexes:
        if not is_grouped(root, output_index):
            raise ValueError("provider_directory_bulk_group_output_not_grouped")
        marker_by_field = orjson.loads(_done_path(root, output_index).read_bytes())
        if marker_by_field["partitions"] != partitions:
            raise ValueError("provider_directory_bulk_group_partitions_changed")
        if marker_by_field.get("native_buckets") != native_buckets:
            raise ValueError("provider_directory_bulk_group_native_buckets_changed")
        path = root / "native_roles" / str(output_index) / f"{bucket}.zst"
        if not path.exists():
            continue
        with zstd.open(path, "rb") as handle:
            bucket_bytes = handle.read()
        if len(bucket_bytes) % _NATIVE_TOKEN_BYTES != 0:
            raise ValueError("provider_directory_bulk_group_native_roles_invalid")
        native_tokens.extend(
            bucket_bytes[offset : offset + _NATIVE_TOKEN_BYTES]
            for offset in range(0, len(bucket_bytes), _NATIVE_TOKEN_BYTES)
        )
    native_tokens.sort()
    for index in range(1, len(native_tokens)):
        previous_token, next_token = native_tokens[index - 1], native_tokens[index]
        if previous_token[:12] == next_token[:12] and previous_token[12:] != next_token[12:]:
            raise ValueError("provider_directory_resource_payload_conflict")


@dataclass(frozen=True)
class CompactV2ProofScope:
    """Lineage metadata needed to build proof shards inside partition worker processes."""

    dataset_id: str
    endpoint_id: str
    acquisition_root_run_id: str
    source_ids: tuple[str, ...]


def reduce_partition(
    directory: Path,
    partition: int,
    output_indexes: Iterable[int],
    resource_hash_contract: str,
    partitions: int = PARTITIONS,
    *,
    strip_native_roles: bool = False,
) -> list[dict[str, Any]]:
    """One row per merged role of one partition, sorted by role id whatever the order of the outputs."""
    reduced_rows = _reduce_partition_hashed(
        directory,
        partition,
        output_indexes,
        resource_hash_contract,
        partitions,
        strip_native_roles=strip_native_roles,
    )
    if strip_native_roles:
        return [{**role_row, "payload_json": dict(role_row["payload_json"])} for role_row in reduced_rows]
    return reduced_rows


def _reduce_partition_hashed(
    directory: Path,
    partition: int,
    output_indexes: Iterable[int],
    resource_hash_contract: str,
    partitions: int = PARTITIONS,
    *,
    strip_native_roles: bool = False,
) -> list[dict[str, Any]]:
    root = Path(directory)
    if strip_native_roles and not is_native_roles_verified(root):
        raise ValueError("provider_directory_bulk_group_native_roles_unverified")
    template_row: dict[str, Any] | None = None
    union_by_role_id: dict[str, RoleObservationUnion] = {}
    for output_index in output_indexes:
        for line in _grouped_lines(root, output_index, partition, partitions):
            prepared_row = json.loads(line)
            observation_by_field = prepared_row.pop("payload_json")
            del prepared_row["resource_id"], prepared_row["payload_hash"]
            if template_row is None:
                template_row = prepared_row
            elif prepared_row != template_row:
                raise ValueError("provider_directory_bulk_group_dataset_changed")
            union = union_by_role_id.get(observation_by_field["resource_id"])
            if union is None:
                union_by_role_id[observation_by_field["resource_id"]] = RoleObservationUnion(observation_by_field)
            else:
                union.add(observation_by_field)
    payload_by_role_id = {role_id: union.merged_payload() for role_id, union in union_by_role_id.items()}
    if strip_native_roles:
        for payload_by_field in payload_by_role_id.values():
            commitments = payload_by_field.pop(NATIVE_ROLES, None)
            if not isinstance(commitments, list) or not commitments:
                raise ValueError("provider_directory_bulk_group_native_roles_missing")
    return finish_merged_roles(template_row or {}, payload_by_role_id, resource_hash_contract)


def reduce_partition_compact_v2(
    directory: Path,
    partition: int,
    output_indexes: Iterable[int],
    resource_hash_contract: str,
    partitions: int,
    *,
    batch_size: int,
    proof_scope: CompactV2ProofScope,
) -> list[tuple[list[dict[str, Any]], Any, tuple[dict[str, Any], bytes]]]:
    """Reduce one partition and pre-build compact-v2 segments and proof shards off the event loop."""
    from process.provider_directory_compact_v2 import prepare_v2_batch_rows
    from process.provider_directory_proof_store import build_dataset_proof_shard

    hashed_rows = _reduce_partition_hashed(
        directory, partition, output_indexes, resource_hash_contract, partitions, strip_native_roles=True
    )
    chunk_size = min(max(1, batch_size), 4096)
    prepared_batches: list[tuple[list[dict[str, Any]], Any, tuple[dict[str, Any], bytes]]] = []
    for offset in range(0, len(hashed_rows), chunk_size):
        hashed_chunk = hashed_rows[offset : offset + chunk_size]
        built_proof = build_dataset_proof_shard(
            hashed_chunk,
            dataset_id=proof_scope.dataset_id,
            endpoint_id=proof_scope.endpoint_id,
            acquisition_root_run_id=proof_scope.acquisition_root_run_id,
            source_ids=list(proof_scope.source_ids),
            resource_hash_contract=resource_hash_contract,
        )
        plain_rows = [{**role_row, "payload_json": dict(role_row["payload_json"])} for role_row in hashed_chunk]
        prepared_v2 = prepare_v2_batch_rows(proof_scope.dataset_id, plain_rows)
        prepared_batches.append((plain_rows, prepared_v2, built_proof))
    return prepared_batches
