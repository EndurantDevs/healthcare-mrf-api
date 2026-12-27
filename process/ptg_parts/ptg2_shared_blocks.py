# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Immutable shared PostgreSQL block publication for strict PTG V3 snapshots."""

from __future__ import annotations

import hashlib
import json
import os
import struct
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping, Sequence

from sqlalchemy import text

from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_layout_candidate import (
    acquire_layout_digest_lock,
    delete_layout_build_candidate,
    insert_layout_build_candidate,
    mark_layout_build_candidate_cleanup_pending,
    publish_layout_fingerprint,
)
from process.ptg_parts.ptg2_lifecycle_lock import (
    acquire_ptg2_source_lifecycle_lock,
)
from process.ptg_parts.ptg2_v4_stale_metadata_fence import (
    lock_writable_snapshot,
)

PTG2_V3_SHARED_GENERATION = "shared_blocks_v3"
PTG2_V4_SHARED_GENERATION = "shared_blocks_v4"
PTG2_SHARED_DENSE_WRITE_GENERATIONS = frozenset({PTG2_V3_SHARED_GENERATION, PTG2_V4_SHARED_GENERATION})
PTG2_V3_CLEANUP_GENERATIONS = (
    "shared_blocks_v1",
    "shared_blocks_v2",
    PTG2_V3_SHARED_GENERATION,
    "shared_blocks_v4",
)
PTG2_V3_COLD_LOOKUP_CONTRACT = "ptg_v3_cold_v2"
PTG2_V3_SHARED_BLOCK_LAYOUT = "dense_shared_blocks_v3"
PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS = "multiset_v1"
PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS = "source_multiset_v1"
PTG2_V3_SHARED_FORMAT_VERSION = 2
PTG2_V3_BUILD_LEASE_SECONDS_ENV = "HLTHPRT_PTG2_V3_BUILD_LEASE_SECONDS"
PTG2_V3_BLOCK_GC_GRACE_SECONDS_ENV = "HLTHPRT_PTG2_V3_BLOCK_GC_GRACE_SECONDS"
PTG2_V3_BUILD_LEASE_SECONDS_DEFAULT = 21_600
PTG2_V3_SEALED_LEASE_SECONDS_DEFAULT = 3_600
PTG2_V3_BLOCK_GC_GRACE_SECONDS_DEFAULT = 21_600
PTG2_V3_DENSE_LAYOUT_TABLES = (
    "ptg2_v3_graph_owner",
    "ptg2_v3_code",
    "ptg2_v3_provider_group",
    "ptg2_v3_provider_set",
    "ptg2_v3_price_attr",
    "ptg2_v3_npi_scope",
    "ptg2_v3_audit_occurrence",
    "ptg2_v3_source_audit_witness_part",
    "ptg2_v3_source_audit_witness",
)
_BLOCK_HASH_DOMAIN = b"PTG2V3BLOCK\x01"
_MAPPING_HASH_DOMAIN = b"PTG2V3MAP\x02"
_SEMANTIC_HASH_DOMAIN = b"PTG2V3SEMANTIC\x02"
_SUPPORT_HASH_DOMAIN = b"PTG2V3SUPPORT\x02"
_PG_BINARY_COPY_SIGNATURE = b"PGCOPY\n\xff\r\n\0"
_PG_BINARY_COPY_HEADER_SIZE = len(_PG_BINARY_COPY_SIGNATURE) + 8
_MAPPING_COPY_FIXED_RECORD_BYTES = 4 + 8 + 4 + 8 + 32
_MAPPING_COPY_MAX_KIND_BYTES = 64 * 4
_MAPPING_COPY_MAX_RECORD_BYTES = _MAPPING_COPY_FIXED_RECORD_BYTES + _MAPPING_COPY_MAX_KIND_BYTES


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _env_non_negative_seconds(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        return max(int(str(raw_value).strip()), 0)
    except ValueError:
        return default


def _lease_deadline(*, sealed: bool = False, sealed_lease_seconds: int | None = None) -> datetime:
    if sealed:
        lease_seconds = (
            PTG2_V3_SEALED_LEASE_SECONDS_DEFAULT if sealed_lease_seconds is None else max(int(sealed_lease_seconds), 0)
        )
        return _utcnow() + timedelta(seconds=lease_seconds)
    return _utcnow() + timedelta(
        seconds=_env_non_negative_seconds(
            PTG2_V3_BUILD_LEASE_SECONDS_ENV,
            PTG2_V3_BUILD_LEASE_SECONDS_DEFAULT,
        )
    )


def _length_prefixed(value: bytes) -> bytes:
    return struct.pack(">I", len(value)) + value


def shared_semantic_fingerprint(payload: Mapping[str, Any]) -> bytes:
    """Fingerprint every input and semantic option that can change output."""

    canonical = json.dumps(
        dict(payload),
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(_SEMANTIC_HASH_DOMAIN + canonical).digest()


def shared_support_digest(payload: Mapping[str, Any]) -> bytes:
    """Hash canonical relational dictionaries and physical layout metadata."""

    canonical = json.dumps(
        dict(payload),
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(_SUPPORT_HASH_DOMAIN + canonical).digest()


async def delete_shared_layout_dense_rows(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> None:
    """Delete dense immutable children before removing their layout owner."""

    schema = _quote_ident(schema_name)
    for table_name in PTG2_V3_DENSE_LAYOUT_TABLES:
        await session.execute(
            text(f"DELETE FROM {schema}.{_quote_ident(table_name)} WHERE snapshot_key = :snapshot_key"),
            {"snapshot_key": int(snapshot_key)},
        )


def shared_block_hash(
    *,
    format_version: int,
    object_kind: str,
    codec: str,
    payload: bytes,
) -> bytes:
    """Hash canonical stored bytes independently of snapshot ownership."""

    normalized_kind = str(object_kind or "").strip()
    normalized_codec = str(codec or "").strip().lower()
    if not normalized_kind or not normalized_codec:
        raise ValueError("shared PTG block kind and codec are required")
    if int(format_version) != PTG2_V3_SHARED_FORMAT_VERSION:
        raise ValueError(f"strict shared PTG blocks require durable format_version {PTG2_V3_SHARED_FORMAT_VERSION}")
    digest = hashlib.sha256()
    digest.update(_BLOCK_HASH_DOMAIN)
    digest.update(struct.pack(">H", int(format_version)))
    digest.update(_length_prefixed(normalized_kind.encode("utf-8")))
    digest.update(_length_prefixed(normalized_codec.encode("ascii")))
    digest.update(_length_prefixed(bytes(payload)))
    return digest.digest()


@dataclass(frozen=True)
class SharedBlock:
    object_kind: str
    block_key: int
    fragment_no: int
    entry_count: int
    codec: str
    raw_byte_count: int
    payload: bytes
    format_version: int = PTG2_V3_SHARED_FORMAT_VERSION

    def __post_init__(self) -> None:
        if not str(self.object_kind or "").strip():
            raise ValueError("shared PTG block object_kind is required")
        if int(self.fragment_no) < 0 or int(self.entry_count) < 0:
            raise ValueError("shared PTG block counts must be non-negative")
        if int(self.raw_byte_count) < 0:
            raise ValueError("shared PTG block raw_byte_count must be non-negative")
        if int(self.format_version) != PTG2_V3_SHARED_FORMAT_VERSION:
            raise ValueError(f"strict shared PTG blocks require durable format_version {PTG2_V3_SHARED_FORMAT_VERSION}")
        normalized_codec = str(self.codec or "").strip().lower()
        if normalized_codec not in {"none", "zlib"} or self.codec != normalized_codec:
            raise ValueError("shared PTG block codec must be none or zlib")
        if self.codec == "none" and int(self.raw_byte_count) != len(self.payload):
            raise ValueError("uncompressed shared PTG block size does not match payload")

    @property
    def block_hash(self) -> bytes:
        """Return the domain-separated content hash for this stored block."""

        return shared_block_hash(
            format_version=self.format_version,
            object_kind=self.object_kind,
            codec=self.codec,
            payload=self.payload,
        )

    @property
    def stored_byte_count(self) -> int:
        """Return the encoded payload size in bytes."""

        return len(self.payload)

    def reference(self) -> "SharedBlockReference":
        """Return the immutable mapping reference for this block."""

        return SharedBlockReference(
            object_kind=self.object_kind,
            block_key=int(self.block_key),
            fragment_no=int(self.fragment_no),
            entry_count=int(self.entry_count),
            block_hash=self.block_hash,
            raw_byte_count=int(self.raw_byte_count),
        )


@dataclass(frozen=True)
class SharedBlockReference:
    object_kind: str
    block_key: int
    fragment_no: int
    entry_count: int
    block_hash: bytes
    raw_byte_count: int


@dataclass(frozen=True)
class SharedMappingDigestSummary:
    mapping_digest: bytes
    mapping_count: int
    unique_block_count: int
    entry_count: int
    logical_byte_count: int
    canonical_byte_count: int
    object_kinds: tuple[str, ...]
    packed_mapping_digest: bytes | None = None
    packed_mapping_count: int = 0
    relational_mapping_digest: bytes | None = None
    relational_mapping_count: int = 0

    @property
    def object_kind_count(self) -> int:
        """Return the number of distinct object kinds in the mapping set."""

        return len(self.object_kinds)


@dataclass(frozen=True)
class SharedBlockBatchResult:
    references: tuple[SharedBlockReference, ...]
    unique_block_count: int
    mapping_count: int
    logical_byte_count: int


@dataclass(frozen=True)
class SharedLayoutReservation:
    snapshot_key: int
    reused: bool
    layout_manifest: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class SharedLayoutBuildOwnership:
    snapshot_key: int
    build_token: str


@dataclass(frozen=True)
class SealedSharedLayout:
    snapshot_key: int
    mapping_digest: bytes
    reused: bool


def _block_reference(block: SharedBlock | SharedBlockReference) -> SharedBlockReference:
    return block.reference() if isinstance(block, SharedBlock) else block


def shared_mapping_digest(blocks: Iterable[SharedBlock | SharedBlockReference]) -> bytes:
    """Return the deterministic digest sealed into one snapshot layout."""

    ordered = sorted(
        (_block_reference(block) for block in blocks),
        key=lambda block: (
            block.object_kind,
            int(block.block_key),
            int(block.fragment_no),
        ),
    )
    digest = hashlib.sha256()
    digest.update(_MAPPING_HASH_DOMAIN)
    previous_key: tuple[str, int, int] | None = None
    for block in ordered:
        mapping_key = (block.object_kind, int(block.block_key), int(block.fragment_no))
        if mapping_key == previous_key:
            raise ValueError(f"duplicate shared PTG mapping key: {mapping_key!r}")
        previous_key = mapping_key
        digest.update(_length_prefixed(block.object_kind.encode("utf-8")))
        digest.update(struct.pack(">q", int(block.block_key)))
        digest.update(struct.pack(">I", int(block.fragment_no)))
        digest.update(struct.pack(">Q", int(block.entry_count)))
        digest.update(block.block_hash)
    return digest.digest()


def _row_mapping(row: Any) -> dict[str, Any]:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, Mapping):
        return dict(row)
    return dict(row or {})


@dataclass(frozen=True)
class _ParsedSharedMappingDigest:
    mapping_digest: bytes
    mapping_count: int
    entry_count: int
    canonical_byte_count: int


class _SharedMappingBinaryCopyDigest:
    """Incrementally validate and hash one-field PostgreSQL binary COPY streams."""

    def __init__(self) -> None:
        self._digest = hashlib.sha256()
        self._digest.update(_MAPPING_HASH_DOMAIN)
        self._mapping_count = 0
        self._entry_count = 0
        self._canonical_byte_count = 0
        self._previous_key: tuple[str, int, int] | None = None
        self._buffer = bytearray()
        self._offset = 0
        self._state = "idle"
        self._expected_kind: str | None = None
        self._field_length: int | None = None
        self._copy_mapping_count = 0

    def begin_copy(self, object_kind: str) -> None:
        """Begin one authenticated mapping COPY stream for an object kind."""

        if self._state != "idle":
            raise RuntimeError("shared PTG mapping binary COPY is already active")
        normalized_kind = str(object_kind)
        if len(normalized_kind.encode("utf-8")) > _MAPPING_COPY_MAX_KIND_BYTES:
            raise RuntimeError("shared PTG mapping object_kind exceeds the durable schema")
        self._buffer.clear()
        self._offset = 0
        self._state = "header"
        self._expected_kind = normalized_kind
        self._field_length = None
        self._copy_mapping_count = 0

    def feed(self, chunk: bytes | bytearray | memoryview) -> None:
        """Consume and validate the next mapping COPY byte chunk."""

        if not chunk:
            return
        if self._state == "idle":
            raise RuntimeError("shared PTG mapping binary COPY received bytes while idle")
        if self._state == "complete":
            raise RuntimeError("shared PTG mapping binary COPY has bytes after its trailer")
        self._buffer.extend(chunk)
        while self._has_consumed_copy_state():
            continue
        self._compact_buffer()

    def _has_consumed_copy_state(self) -> bool:
        available = len(self._buffer) - self._offset
        if self._state == "header":
            return self._has_consumed_copy_header(available)
        if self._state == "row":
            return self._has_consumed_copy_row(available)
        if self._state == "field_length":
            return self._has_consumed_copy_field_length(available)
        if self._state == "field":
            return self._has_consumed_copy_field(available)
        raise AssertionError(f"unexpected shared mapping COPY state: {self._state}")

    def _has_consumed_copy_header(self, available: int) -> bool:
        if available < _PG_BINARY_COPY_HEADER_SIZE:
            return False
        signature = bytes(self._buffer[self._offset : self._offset + len(_PG_BINARY_COPY_SIGNATURE)])
        if signature != _PG_BINARY_COPY_SIGNATURE:
            raise RuntimeError("shared PTG mapping binary COPY has an invalid header signature")
        flags, extension_length = struct.unpack_from(
            ">Ii",
            self._buffer,
            self._offset + len(_PG_BINARY_COPY_SIGNATURE),
        )
        if flags != 0:
            raise RuntimeError("shared PTG mapping binary COPY uses unsupported header flags")
        if extension_length != 0:
            raise RuntimeError("shared PTG mapping binary COPY uses an unsupported header extension")
        self._offset += _PG_BINARY_COPY_HEADER_SIZE
        self._state = "row"
        return True

    def _has_consumed_copy_row(self, available: int) -> bool:
        if available < 2:
            return False
        field_count = struct.unpack_from(">h", self._buffer, self._offset)[0]
        self._offset += 2
        if field_count == -1:
            self._state = "complete"
            if len(self._buffer) != self._offset:
                raise RuntimeError("shared PTG mapping binary COPY has bytes after its trailer")
            return False
        if field_count != 1:
            raise RuntimeError("shared PTG mapping binary COPY rows must contain exactly one field")
        self._state = "field_length"
        return True

    def _has_consumed_copy_field_length(self, available: int) -> bool:
        if available < 4:
            return False
        field_length = struct.unpack_from(">i", self._buffer, self._offset)[0]
        self._offset += 4
        if field_length == -1:
            raise RuntimeError("shared PTG mapping binary COPY field must not be NULL")
        if not (_MAPPING_COPY_FIXED_RECORD_BYTES <= field_length <= _MAPPING_COPY_MAX_RECORD_BYTES):
            raise RuntimeError("shared PTG mapping binary COPY field has an invalid length")
        self._field_length = field_length
        self._state = "field"
        return True

    def _has_consumed_copy_field(self, available: int) -> bool:
        assert self._field_length is not None
        if available < self._field_length:
            return False
        field_end = self._offset + self._field_length
        record_bytes = bytes(self._buffer[self._offset : field_end])
        self._offset = field_end
        self._consume_mapping_record(record_bytes)
        self._field_length = None
        self._state = "row"
        return True

    def finish_copy(self) -> int:
        """Finish the active COPY stream and return its mapping count."""

        if self._state == "idle":
            raise RuntimeError("shared PTG mapping binary COPY is not active")
        if self._state != "complete":
            detail = "header" if self._state == "header" else "stream before trailer"
            raise RuntimeError(f"shared PTG mapping binary COPY has a truncated {detail}")
        if self._copy_mapping_count <= 0:
            raise RuntimeError("shared PTG mapping binary COPY contains no mappings")
        copy_mapping_count = self._copy_mapping_count
        self._buffer.clear()
        self._offset = 0
        self._state = "idle"
        self._expected_kind = None
        self._field_length = None
        self._copy_mapping_count = 0
        return copy_mapping_count

    def finish(self) -> _ParsedSharedMappingDigest:
        """Return the digest summary after every COPY stream is closed."""

        if self._state != "idle":
            raise RuntimeError("shared PTG mapping binary COPY is still active")
        return _ParsedSharedMappingDigest(
            mapping_digest=self._digest.copy().digest(),
            mapping_count=self._mapping_count,
            entry_count=self._entry_count,
            canonical_byte_count=self._canonical_byte_count,
        )

    def add_mapping(self, reference: SharedBlockReference) -> None:
        """Add one already-decoded canonical mapping record."""

        if self._state != "idle":
            raise RuntimeError("shared PTG mapping binary COPY is active")
        object_kind = str(reference.object_kind)
        kind_bytes = object_kind.encode("utf-8")
        block_hash = bytes(reference.block_hash)
        if not kind_bytes or len(kind_bytes) > _MAPPING_COPY_MAX_KIND_BYTES:
            raise RuntimeError("shared PTG mapping object_kind is invalid")
        if len(block_hash) != 32:
            raise RuntimeError("shared PTG mapping block_hash is invalid")
        block_key = int(reference.block_key)
        fragment_no = int(reference.fragment_no)
        entry_count = int(reference.entry_count)
        if min(block_key, fragment_no, entry_count) < 0:
            raise RuntimeError("shared PTG mapping contains a negative value")
        record_bytes = b"".join(
            (
                struct.pack(">I", len(kind_bytes)),
                kind_bytes,
                struct.pack(">q", block_key),
                struct.pack(">I", fragment_no),
                struct.pack(">Q", entry_count),
                block_hash,
            )
        )
        self._add_canonical_record(
            record_bytes,
            mapping_key=(object_kind, block_key, fragment_no),
            entry_count=entry_count,
        )

    def _consume_mapping_record(self, record_bytes: bytes) -> None:
        object_kind_length = struct.unpack_from(">I", record_bytes, 0)[0]
        if object_kind_length > _MAPPING_COPY_MAX_KIND_BYTES:
            raise RuntimeError("shared PTG mapping binary COPY object_kind length is invalid")
        expected_length = _MAPPING_COPY_FIXED_RECORD_BYTES + object_kind_length
        if len(record_bytes) != expected_length:
            raise RuntimeError("shared PTG mapping binary COPY record length does not match object_kind")
        kind_end = 4 + object_kind_length
        try:
            object_kind = record_bytes[4:kind_end].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise RuntimeError("shared PTG mapping binary COPY object_kind is not valid UTF-8") from exc
        if object_kind != self._expected_kind:
            raise RuntimeError("shared PTG mapping binary COPY returned an unexpected object_kind")
        block_key = struct.unpack_from(">q", record_bytes, kind_end)[0]
        fragment_no = struct.unpack_from(">i", record_bytes, kind_end + 8)[0]
        entry_count = struct.unpack_from(">q", record_bytes, kind_end + 12)[0]
        if block_key < 0 or fragment_no < 0 or entry_count < 0:
            raise RuntimeError("shared PTG mapping binary COPY contains a negative mapping value")
        self._add_canonical_record(
            record_bytes,
            mapping_key=(object_kind, block_key, fragment_no),
            entry_count=entry_count,
        )
        self._copy_mapping_count += 1

    def _add_canonical_record(
        self,
        record_bytes: bytes,
        *,
        mapping_key: tuple[str, int, int],
        entry_count: int,
    ) -> None:
        if self._previous_key is not None and mapping_key <= self._previous_key:
            qualifier = "duplicate" if mapping_key == self._previous_key else "out-of-order"
            raise RuntimeError(f"shared PTG mapping binary COPY contains a {qualifier} mapping key: {mapping_key!r}")
        self._previous_key = mapping_key
        self._digest.update(record_bytes)
        self._mapping_count += 1
        self._entry_count += entry_count
        self._canonical_byte_count += len(record_bytes)

    def _compact_buffer(self) -> None:
        if self._offset == 0:
            return
        if self._offset == len(self._buffer) or self._offset >= 65_536:
            del self._buffer[: self._offset]
            self._offset = 0


def _non_negative_mapping_aggregate(value: Any, *, name: str) -> int:
    try:
        normalized = int(value)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"shared PTG mapping summary has invalid {name}") from exc
    if normalized < 0:
        raise RuntimeError(f"shared PTG mapping summary has negative {name}")
    return normalized


async def _mapping_copy_from_query(session: Any) -> Any:
    connection_method = getattr(session, "connection", None)
    if not callable(connection_method):
        raise NotImplementedError(
            "shared PTG mapping summary requires a SQLAlchemy session with raw asyncpg COPY support"
        )
    connection = await connection_method()
    raw_connection_method = getattr(connection, "get_raw_connection", None)
    if not callable(raw_connection_method):
        raise NotImplementedError("shared PTG mapping summary requires raw asyncpg COPY support")
    raw_connection = await raw_connection_method()
    driver_connection = getattr(raw_connection, "driver_connection", raw_connection)
    copy_from_query = getattr(driver_connection, "copy_from_query", None)
    if not callable(copy_from_query):
        raise NotImplementedError("shared PTG mapping summary requires raw asyncpg copy_from_query support")
    return copy_from_query


def _validated_mapping_aggregate(
    aggregate_row: Any,
) -> tuple[str, tuple[int, int, int, int]]:
    row_map = _row_mapping(aggregate_row)
    raw_kind = row_map.get("object_kind")
    if not isinstance(raw_kind, str):
        raise RuntimeError("shared PTG mapping summary has invalid object_kind")
    count_by_name = {
        name: _non_negative_mapping_aggregate(row_map.get(name), name=name)
        for name in (
            "mapping_count",
            "unique_block_count",
            "resolved_mapping_count",
            "entry_count",
            "logical_byte_count",
        )
    }
    mapping_count = count_by_name["mapping_count"]
    if mapping_count <= 0:
        raise RuntimeError(f"shared PTG mapping summary has an empty object_kind group: {raw_kind!r}")
    if count_by_name["unique_block_count"] > mapping_count:
        raise RuntimeError(
            f"shared PTG mapping summary unique_block_count exceeds mapping_count for object_kind {raw_kind!r}"
        )
    if count_by_name["resolved_mapping_count"] != mapping_count:
        raise RuntimeError(
            "shared PTG mapping summary could not resolve every block_hash for "
            f"object_kind {raw_kind!r}: expected {mapping_count}, "
            f"resolved {count_by_name['resolved_mapping_count']}"
        )
    return raw_kind, (
        mapping_count,
        count_by_name["unique_block_count"],
        count_by_name["entry_count"],
        count_by_name["logical_byte_count"],
    )


async def _mapping_aggregates_by_kind(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
) -> dict[str, tuple[int, int, int, int]]:
    aggregate_result = await session.execute(
        text(
            f"""
            SELECT grouped.object_kind,
                   SUM(grouped.mapping_count)::bigint AS mapping_count,
                   COUNT(grouped.block_hash) AS unique_block_count,
                   COALESCE(SUM(grouped.mapping_count)
                     FILTER (WHERE block.block_hash IS NOT NULL), 0)::bigint
                     AS resolved_mapping_count,
                   COALESCE(SUM(grouped.entry_count), 0) AS entry_count,
                   COALESCE(SUM(grouped.mapping_count * block.raw_byte_count::numeric), 0)
                     AS logical_byte_count
              FROM (
                SELECT mapping.object_kind, mapping.block_hash,
                       COUNT(*) AS mapping_count,
                       SUM(mapping.entry_count) AS entry_count
                  FROM {schema}.ptg2_v3_snapshot_block AS mapping
                 WHERE mapping.snapshot_key = :snapshot_key
                 GROUP BY mapping.object_kind, mapping.block_hash
              ) AS grouped
              LEFT JOIN {schema}.ptg2_v3_block AS block
                ON block.block_hash = grouped.block_hash
             GROUP BY grouped.object_kind
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    aggregate_by_kind: dict[str, tuple[int, int, int, int]] = {}
    for aggregate_row in aggregate_result:
        raw_kind, aggregate_values = _validated_mapping_aggregate(aggregate_row)
        if raw_kind in aggregate_by_kind:
            raise RuntimeError(f"shared PTG mapping summary contains duplicate object_kind: {raw_kind!r}")
        aggregate_by_kind[raw_kind] = aggregate_values
    return aggregate_by_kind


def _validated_relational_mapping_summary(
    parsed: SharedMappingDigestSummary,
    *,
    aggregate_by_kind: Mapping[str, tuple[int, int, int, int]],
    object_kinds: tuple[str, ...],
) -> SharedMappingDigestSummary:
    expected_mapping_count = sum(values[0] for values in aggregate_by_kind.values())
    expected_entry_count = sum(values[2] for values in aggregate_by_kind.values())
    if parsed.mapping_count != expected_mapping_count:
        raise RuntimeError(
            "shared PTG mapping count changed during binary COPY: "
            f"expected {expected_mapping_count}, observed {parsed.mapping_count}"
        )
    if parsed.entry_count != expected_entry_count:
        raise RuntimeError(
            "shared PTG mapping entry_count changed during binary COPY: "
            f"expected {expected_entry_count}, observed {parsed.entry_count}"
        )
    return SharedMappingDigestSummary(
        mapping_digest=parsed.mapping_digest,
        mapping_count=parsed.mapping_count,
        unique_block_count=sum(values[1] for values in aggregate_by_kind.values()),
        entry_count=parsed.entry_count,
        logical_byte_count=sum(values[3] for values in aggregate_by_kind.values()),
        canonical_byte_count=parsed.canonical_byte_count,
        object_kinds=object_kinds,
    )


async def _summarize_relational_mappings(
    copy_from_query: Any,
    *,
    schema: str,
    snapshot_key: int,
    aggregate_by_kind: Mapping[str, tuple[int, int, int, int]],
) -> SharedMappingDigestSummary:
    object_kinds = tuple(sorted(aggregate_by_kind))
    copy_query = f"""
        SELECT pg_catalog.int4send(
                   pg_catalog.octet_length(
                       pg_catalog.convert_to(mapping.object_kind, 'UTF8')
                   )
               )
               || pg_catalog.convert_to(mapping.object_kind, 'UTF8')
               || pg_catalog.int8send(mapping.block_key)
               || pg_catalog.int4send(mapping.fragment_no)
               || pg_catalog.int8send(mapping.entry_count)
               || mapping.block_hash AS mapping_record
          FROM {schema}.ptg2_v3_snapshot_block AS mapping
         WHERE mapping.snapshot_key = $1::bigint
           AND mapping.object_kind = $2::text
         ORDER BY mapping.block_key, mapping.fragment_no
    """
    accumulator = _SharedMappingBinaryCopyDigest()

    async def _feed_copy(chunk: bytes) -> None:
        accumulator.feed(chunk)

    for object_kind in object_kinds:
        accumulator.begin_copy(object_kind)
        await copy_from_query(
            copy_query,
            int(snapshot_key),
            object_kind,
            output=_feed_copy,
            format="binary",
        )
        observed_count = accumulator.finish_copy()
        expected_count = aggregate_by_kind[object_kind][0]
        if observed_count != expected_count:
            raise RuntimeError(
                "shared PTG mapping count changed during binary COPY for "
                f"object_kind {object_kind!r}: expected {expected_count}, "
                f"observed {observed_count}"
            )
    return _validated_relational_mapping_summary(
        accumulator.finish(),
        aggregate_by_kind=aggregate_by_kind,
        object_kinds=object_kinds,
    )


async def summarize_shared_snapshot_mappings(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> SharedMappingDigestSummary:
    """Stream an exact mapping digest and bounded aggregates on the caller's session."""

    copy_from_query = await _mapping_copy_from_query(session)
    schema = _quote_ident(schema_name)
    aggregate_by_kind = await _mapping_aggregates_by_kind(
        session,
        schema=schema,
        snapshot_key=int(snapshot_key),
    )

    from process.ptg_parts.ptg2_v4_finalizer_mapping_summary import (
        load_packed_finalizer_root,
        summarize_hybrid_finalizer_mappings,
    )

    packed_root = await load_packed_finalizer_root(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    if packed_root is not None:
        return await summarize_hybrid_finalizer_mappings(
            session,
            schema=schema,
            snapshot_key=int(snapshot_key),
            root_by_name=packed_root,
            aggregate_by_object_kind=aggregate_by_kind,
            copy_from_query=copy_from_query,
        )

    return await _summarize_relational_mappings(
        copy_from_query,
        schema=schema,
        snapshot_key=int(snapshot_key),
        aggregate_by_kind=aggregate_by_kind,
    )


async def summarize_native_v4_finalizer_mappings(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> Any:
    """Read immutable packed evidence without decoding every V4 coordinate."""

    copy_from_query = await _mapping_copy_from_query(session)
    schema = _quote_ident(schema_name)
    aggregate_by_kind = await _mapping_aggregates_by_kind(
        session,
        schema=schema,
        snapshot_key=int(snapshot_key),
    )
    from process.ptg_parts.ptg2_v4_finalizer_mapping_summary import (
        load_packed_finalizer_root,
        summarize_native_finalizer_mapping_receipts,
    )

    packed_root = await load_packed_finalizer_root(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    if packed_root is None:
        raise RuntimeError("packed finalizer native root is missing")
    return await summarize_native_finalizer_mapping_receipts(
        session,
        schema=schema,
        snapshot_key=int(snapshot_key),
        root_by_name=packed_root,
        aggregate_by_object_kind=aggregate_by_kind,
        copy_from_query=copy_from_query,
    )


def _advisory_lock_key(digest: bytes) -> int:
    if len(digest) != 32:
        raise ValueError("shared PTG digest must contain 32 bytes")
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


async def _queue_snapshot_blocks_for_gc(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> None:
    schema = _quote_ident(schema_name)
    grace_seconds = _env_non_negative_seconds(
        PTG2_V3_BLOCK_GC_GRACE_SECONDS_ENV,
        PTG2_V3_BLOCK_GC_GRACE_SECONDS_DEFAULT,
    )
    await session.execute(
        text(
            f"""
            INSERT INTO {schema}.ptg2_v3_gc_candidate AS candidate
                (block_hash, eligible_at, queued_at)
            SELECT DISTINCT mapping.block_hash,
                   transaction_timestamp()
                       + (:grace_seconds * INTERVAL '1 second'),
                   transaction_timestamp()
              FROM {schema}.ptg2_v3_snapshot_block AS mapping
             WHERE mapping.snapshot_key = :snapshot_key
            ON CONFLICT (block_hash) DO UPDATE
                SET eligible_at = GREATEST(candidate.eligible_at, EXCLUDED.eligible_at)
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "grace_seconds": grace_seconds,
        },
    )


async def _is_shared_layout_bound(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> bool:
    schema = _quote_ident(schema_name)
    binding_result = await session.execute(
        text(
            f"""
            SELECT 1
              FROM {schema}.ptg2_v3_snapshot_binding
             WHERE snapshot_key = :snapshot_key
             LIMIT 1
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    return binding_result.scalar() is not None


async def _is_shared_layout_build_owned(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
) -> bool:
    schema = _quote_ident(schema_name)
    owner_result = await session.execute(
        text(
            f"""
            SELECT snapshot_key
              FROM {schema}.ptg2_v3_snapshot_layout
             WHERE snapshot_key = :snapshot_key
               AND generation = :generation
               AND state = 'building'
               AND build_token = :build_token
             FOR UPDATE
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "generation": PTG2_V3_SHARED_GENERATION,
            "build_token": str(build_token),
        },
    )
    return owner_result.scalar() is not None


async def is_shared_layout_build_abandoned(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
) -> bool:
    """Remove only the caller's unpublished building layout after failure."""

    schema = _quote_ident(schema_name)
    if not await _is_shared_layout_build_owned(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        build_token=build_token,
    ):
        return False
    if await _is_shared_layout_bound(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
    ):
        raise RuntimeError("refusing to abandon a bound shared PTG layout")
    await _queue_snapshot_blocks_for_gc(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    await delete_shared_layout_dense_rows(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    delete_result = await session.execute(
        text(
            f"""
            DELETE FROM {schema}.ptg2_v3_snapshot_layout
             WHERE snapshot_key = :snapshot_key
               AND generation = :generation
               AND state = 'building'
               AND build_token = :build_token
            RETURNING snapshot_key
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "generation": PTG2_V3_SHARED_GENERATION,
            "build_token": str(build_token),
        },
    )
    if delete_result.scalar() is None:
        raise RuntimeError("shared PTG layout ownership changed during abandonment")
    return True


async def lock_shared_layout_for_dense_write(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
    expected_generation: str = PTG2_V3_SHARED_GENERATION,
) -> None:
    """Fence GC for one explicitly selected compatible physical generation."""

    schema = _quote_ident(schema_name)
    generation = str(expected_generation or "").strip().lower()
    if generation not in PTG2_SHARED_DENSE_WRITE_GENERATIONS:
        raise ValueError("unsupported shared PTG dense-write generation")
    ownership_result = await session.execute(
        text(
            f"""
            SELECT snapshot_key
              FROM {schema}.ptg2_v3_snapshot_layout
             WHERE snapshot_key = :snapshot_key
               AND generation = :generation
               AND state = 'building'
               AND build_token = :build_token
             FOR KEY SHARE
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "generation": generation,
            "build_token": str(build_token),
        },
    )
    if ownership_result.scalar() is None:
        raise RuntimeError("shared PTG dense write lost its build ownership")


async def touch_shared_layout_build(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
) -> None:
    """Extend ownership of a live build at bounded publication checkpoints."""

    schema = _quote_ident(schema_name)
    heartbeat_result = await session.execute(
        text(
            f"""
            UPDATE {schema}.ptg2_v3_snapshot_layout
               SET heartbeat_at = :heartbeat_at,
                   lease_until = :lease_until
             WHERE snapshot_key = :snapshot_key
               AND generation = :generation
               AND state = 'building'
               AND build_token = :build_token
            RETURNING snapshot_key
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "generation": PTG2_V3_SHARED_GENERATION,
            "build_token": str(build_token),
            "heartbeat_at": _utcnow(),
            "lease_until": _lease_deadline(),
        },
    )
    if heartbeat_result.scalar() is None:
        raise RuntimeError("shared PTG build heartbeat lost ownership of the reserved layout")


async def _reused_v3_layout_reservation(
    session: Any,
    *,
    schema_name: str,
    schema: str,
    fingerprint: bytes,
    existing: Mapping[str, Any],
) -> SharedLayoutReservation | None:
    """Validate and refresh one sealed V3 layout, retiring corrupt fingerprints."""

    snapshot_key = int(existing["snapshot_key"])
    manifest_by_field = dict(existing.get("layout_manifest") or {})
    from process.ptg_parts.ptg2_shared_audit import (
        is_reusable_layout_audit_valid,
    )

    if not await is_reusable_layout_audit_valid(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        layout_manifest=manifest_by_field,
        semantic_fingerprint=fingerprint,
    ):
        return None
    await session.execute(
        text(
            f"""
            UPDATE {schema}.ptg2_v3_snapshot_layout
               SET heartbeat_at = :heartbeat_at,
                   lease_until = :lease_until
             WHERE snapshot_key = :snapshot_key
               AND state = 'sealed'
               AND generation = :generation
            """
        ),
        {
            "snapshot_key": snapshot_key,
            "generation": PTG2_V3_SHARED_GENERATION,
            "heartbeat_at": _utcnow(),
            "lease_until": _lease_deadline(sealed=True),
        },
    )
    return SharedLayoutReservation(snapshot_key, True, manifest_by_field)


async def _matching_shared_layout(
    session: Any,
    *,
    schema_name: str,
    schema: str,
    fingerprint: bytes,
    build_token: str,
) -> SharedLayoutReservation | None:
    """Return a valid reusable sealed V3 layout or matching private build."""

    existing_result = await session.execute(
        text(
            f"""
            SELECT layout.snapshot_key, layout.state, layout.generation,
                   layout.build_token, layout.layout_manifest
              FROM {schema}.ptg2_v3_layout_fingerprint fingerprint
              JOIN {schema}.ptg2_v3_snapshot_layout layout
                ON layout.snapshot_key = fingerprint.snapshot_key
             WHERE fingerprint.semantic_fingerprint = :semantic_fingerprint
             LIMIT 1
            """
        ),
        {"semantic_fingerprint": fingerprint},
    )
    existing_row = existing_result.first()
    if existing_row is not None:
        existing = _row_mapping(existing_row)
        if existing.get("state") == "sealed" and existing.get("generation") == PTG2_V3_SHARED_GENERATION:
            return await _reused_v3_layout_reservation(
                session,
                schema_name=schema_name,
                schema=schema,
                fingerprint=fingerprint,
                existing=existing,
            )
        if (
            existing.get("state") == "building"
            and existing.get("generation") == PTG2_V3_SHARED_GENERATION
            and existing.get("build_token") == str(build_token)
        ):
            return SharedLayoutReservation(int(existing["snapshot_key"]), False, None)
    return None


async def _matching_layout_candidate(
    session: Any,
    *,
    schema: str,
    fingerprint: bytes,
    build_token: str,
) -> SharedLayoutReservation | None:
    candidate_result = await session.execute(
        text(
            f"""
            SELECT layout.snapshot_key
              FROM {schema}.ptg2_layout_build_candidate AS candidate
              JOIN {schema}.ptg2_v3_snapshot_layout AS layout
                ON layout.snapshot_key = candidate.snapshot_key
             WHERE candidate.semantic_fingerprint = :semantic_fingerprint
               AND candidate.cleanup_pending_at IS NULL
               AND layout.generation = :generation
               AND layout.state = 'building'
               AND layout.build_token = :build_token
             LIMIT 1
             FOR UPDATE OF layout
            """
        ),
        {
            "semantic_fingerprint": fingerprint,
            "generation": PTG2_V3_SHARED_GENERATION,
            "build_token": str(build_token),
        },
    )
    existing_candidate_key = candidate_result.scalar()
    if existing_candidate_key is not None:
        return SharedLayoutReservation(int(existing_candidate_key), False, None)
    return None


async def _create_shared_layout_reservation(
    session: Any,
    *,
    schema: str,
    schema_name: str,
    fingerprint: bytes,
    build_token: str,
    storage_shard_id: int,
) -> SharedLayoutReservation:
    reservation_result = await session.execute(
        text(
            f"""
            INSERT INTO {schema}.ptg2_v3_snapshot_layout
                (storage_shard_id, build_token, generation, state, logical_byte_count,
                 created_at, heartbeat_at, lease_until)
            VALUES
                (:storage_shard_id, :build_token, :generation, 'building', 0,
                 :created_at, :heartbeat_at, :lease_until)
            RETURNING snapshot_key
            """
        ),
        {
            "storage_shard_id": int(storage_shard_id),
            "build_token": str(build_token),
            "generation": PTG2_V3_SHARED_GENERATION,
            "created_at": _utcnow(),
            "heartbeat_at": _utcnow(),
            "lease_until": _lease_deadline(),
        },
    )
    snapshot_key = reservation_result.scalar()
    if snapshot_key is None:
        raise RuntimeError("shared PTG layout reservation did not return a key")
    await insert_layout_build_candidate(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
        semantic_fingerprint=fingerprint,
    )
    return SharedLayoutReservation(int(snapshot_key), False, None)


async def reserve_shared_layout(
    session: Any,
    *,
    schema_name: str,
    semantic_fingerprint: bytes,
    build_token: str,
    storage_shard_id: int = 0,
) -> SharedLayoutReservation:
    """Reuse a sealed semantic match or reserve one immutable build layout."""

    schema = _quote_ident(schema_name)
    fingerprint = bytes(semantic_fingerprint)
    await acquire_ptg2_source_lifecycle_lock(
        session,
        source_key=f"layout_{build_token}",
    )
    reservation = await _matching_shared_layout(
        session,
        schema_name=schema_name,
        schema=schema,
        fingerprint=fingerprint,
        build_token=build_token,
    )
    if reservation is not None:
        return reservation
    reservation = await _matching_layout_candidate(
        session,
        schema=schema,
        fingerprint=fingerprint,
        build_token=build_token,
    )
    if reservation is not None:
        return reservation
    return await _create_shared_layout_reservation(
        session,
        schema=schema,
        schema_name=schema_name,
        fingerprint=fingerprint,
        build_token=build_token,
        storage_shard_id=int(storage_shard_id),
    )


def _block_insert_rows(blocks: Sequence[SharedBlock]) -> list[dict[str, Any]]:
    created_at = _utcnow()
    return [
        {
            "block_hash": block.block_hash,
            "format_version": int(block.format_version),
            "object_kind": block.object_kind,
            "codec": block.codec,
            "entry_count": int(block.entry_count),
            "raw_byte_count": int(block.raw_byte_count),
            "stored_byte_count": block.stored_byte_count,
            "payload": block.payload,
            "created_at": created_at,
        }
        for block in blocks
    ]


def _unique_block_rows(
    blocks: Sequence[SharedBlock],
) -> dict[bytes, dict[str, Any]]:
    block_rows_by_hash: dict[bytes, dict[str, Any]] = {}
    for block_row in _block_insert_rows(blocks):
        existing = block_rows_by_hash.get(block_row["block_hash"])
        if existing is not None and any(
            existing[field_name] != block_row[field_name]
            for field_name in (
                "format_version",
                "object_kind",
                "codec",
                "entry_count",
                "raw_byte_count",
                "stored_byte_count",
                "payload",
            )
        ):
            raise ValueError("shared PTG content hash has inconsistent block metadata")
        block_rows_by_hash[block_row["block_hash"]] = block_row
    return block_rows_by_hash


async def _insert_and_validate_block_rows(
    session: Any,
    *,
    schema: str,
    block_rows_by_hash: Mapping[bytes, Mapping[str, Any]],
) -> None:
    await session.execute(
        text(
            f"""
            INSERT INTO {schema}.ptg2_v3_block
                (block_hash, format_version, object_kind, codec, entry_count,
                 raw_byte_count, stored_byte_count, payload, created_at)
            VALUES
                (:block_hash, :format_version, :object_kind, :codec, :entry_count,
                 :raw_byte_count, :stored_byte_count, :payload, :created_at)
            ON CONFLICT (block_hash) DO NOTHING
            """
        ),
        list(block_rows_by_hash.values()),
    )
    stored_result = await session.execute(
        text(
            f"""
            SELECT block_hash, format_version, object_kind, codec, entry_count,
                   raw_byte_count, stored_byte_count
              FROM {schema}.ptg2_v3_block
             WHERE block_hash = ANY(CAST(:block_hashes AS bytea[]))
            """
        ),
        {"block_hashes": list(block_rows_by_hash)},
    )
    observed_hashes: set[bytes] = set()
    for stored_row in stored_result:
        stored = _row_mapping(stored_row)
        block_hash = bytes(stored["block_hash"])
        expected = block_rows_by_hash.get(block_hash)
        if expected is None:
            raise RuntimeError("shared PTG block query returned an unexpected hash")
        observed_hashes.add(block_hash)
        for field_name in (
            "format_version",
            "object_kind",
            "codec",
            "entry_count",
            "raw_byte_count",
            "stored_byte_count",
        ):
            if stored[field_name] != expected[field_name]:
                raise RuntimeError(f"shared PTG block hash metadata mismatch: {field_name}")
    if observed_hashes != set(block_rows_by_hash):
        raise RuntimeError("shared PTG block insert did not retain every requested hash")


def _mapping_insert_rows(
    blocks: Sequence[SharedBlock],
    *,
    snapshot_key: int,
) -> list[dict[str, Any]]:
    return [
        {
            "snapshot_key": int(snapshot_key),
            "object_kind": block.object_kind,
            "block_key": int(block.block_key),
            "fragment_no": int(block.fragment_no),
            "entry_count": int(block.entry_count),
            "block_hash": block.block_hash,
        }
        for block in blocks
    ]


async def _insert_mapping_rows(
    session: Any,
    *,
    schema: str,
    mapping_rows: Sequence[Mapping[str, Any]],
) -> None:
    await session.execute(
        text(
            f"""
            INSERT INTO {schema}.ptg2_v3_snapshot_block
                (snapshot_key, object_kind, block_key, fragment_no, entry_count, block_hash)
            VALUES
                (:snapshot_key, :object_kind, :block_key, :fragment_no, :entry_count, :block_hash)
            ON CONFLICT (snapshot_key, object_kind, block_key, fragment_no) DO NOTHING
            """
        ),
        mapping_rows,
    )


async def insert_shared_blocks(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    blocks: Sequence[SharedBlock],
) -> SharedBlockBatchResult:
    """Insert immutable payloads and snapshot mappings in one transaction."""

    if not blocks:
        return SharedBlockBatchResult((), 0, 0, 0)
    shared_mapping_digest(blocks)
    schema = _quote_ident(schema_name)
    block_rows_by_hash = _unique_block_rows(blocks)
    await _insert_and_validate_block_rows(
        session,
        schema=schema,
        block_rows_by_hash=block_rows_by_hash,
    )
    mapping_rows = _mapping_insert_rows(blocks, snapshot_key=int(snapshot_key))
    await _insert_mapping_rows(
        session,
        schema=schema,
        mapping_rows=mapping_rows,
    )
    references = tuple(block.reference() for block in blocks)
    return SharedBlockBatchResult(
        references=references,
        unique_block_count=len(block_rows_by_hash),
        mapping_count=len(mapping_rows),
        logical_byte_count=sum(reference.raw_byte_count for reference in references),
    )


async def seal_shared_layout(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
    expected_summary: SharedMappingDigestSummary,
    support_digest: bytes,
    layout_manifest: Mapping[str, Any],
) -> SealedSharedLayout:
    """Recheck the bounded authoritative summary and atomically seal the layout."""

    normalized_support_digest = bytes(support_digest)
    if len(normalized_support_digest) != 32:
        raise ValueError("shared PTG support digest must contain 32 bytes")
    normalized_layout_manifest = json.loads(
        json.dumps(
            dict(layout_manifest),
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
    )
    schema = _quote_ident(schema_name)
    await acquire_ptg2_source_lifecycle_lock(
        session,
        source_key=f"layout_{build_token}",
    )
    owner_result = await session.execute(
        text(
            f"""
            SELECT snapshot_key
              FROM {schema}.ptg2_v3_snapshot_layout
             WHERE snapshot_key = :snapshot_key
               AND generation = :generation
               AND state = 'building'
               AND build_token = :build_token
             FOR UPDATE
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "generation": PTG2_V3_SHARED_GENERATION,
            "build_token": str(build_token),
        },
    )
    if owner_result.scalar() is None:
        raise RuntimeError("shared PTG seal lost ownership of its building layout")
    observed_summary = await summarize_shared_snapshot_mappings(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    for field_name in (
        "mapping_digest",
        "mapping_count",
        "unique_block_count",
        "entry_count",
        "logical_byte_count",
        "canonical_byte_count",
        "object_kinds",
    ):
        expected_value = getattr(expected_summary, field_name)
        observed_value = getattr(observed_summary, field_name)
        if observed_value != expected_value:
            raise RuntimeError(
                "shared PTG mapping summary mismatch for "
                f"{field_name}: expected {expected_value!r}, observed {observed_value!r}"
            )
    expected_digest = bytes(expected_summary.mapping_digest)
    if len(expected_digest) != 32:
        raise RuntimeError("shared PTG mapping summary digest must contain 32 bytes")
    await acquire_layout_digest_lock(
        session,
        digest=expected_digest,
        purpose="mapping digest",
    )
    reusable_result = await session.execute(
        text(
            f"""
            SELECT snapshot_key
              FROM {schema}.ptg2_v3_snapshot_layout
             WHERE generation = :generation
               AND state = 'sealed'
               AND mapping_digest = :mapping_digest
               AND support_digest = :support_digest
               AND snapshot_key <> :snapshot_key
             LIMIT 1
            """
        ),
        {
            "generation": PTG2_V3_SHARED_GENERATION,
            "mapping_digest": expected_digest,
            "support_digest": normalized_support_digest,
            "snapshot_key": int(snapshot_key),
        },
    )
    reusable_snapshot_key = reusable_result.scalar()
    if reusable_snapshot_key is not None:
        await session.execute(
            text(
                f"""
                UPDATE {schema}.ptg2_v3_snapshot_layout
                   SET heartbeat_at = :heartbeat_at,
                       lease_until = :lease_until
                 WHERE snapshot_key = :snapshot_key
                   AND state = 'sealed'
                   AND generation = :generation
                """
            ),
            {
                "snapshot_key": int(reusable_snapshot_key),
                "generation": PTG2_V3_SHARED_GENERATION,
                "heartbeat_at": _utcnow(),
                "lease_until": _lease_deadline(sealed=True),
            },
        )
        canonical_snapshot_key = await publish_layout_fingerprint(
            session,
            schema_name=schema_name,
            snapshot_key=int(snapshot_key),
            canonical_snapshot_key=int(reusable_snapshot_key),
            generation=PTG2_V3_SHARED_GENERATION,
            mapping_digest=expected_digest,
            support_digest=normalized_support_digest,
        )
        await mark_layout_build_candidate_cleanup_pending(
            session,
            schema_name=schema_name,
            snapshot_key=int(snapshot_key),
            canonical_snapshot_key=int(canonical_snapshot_key),
        )
        return SealedSharedLayout(
            int(canonical_snapshot_key),
            expected_digest,
            True,
        )
    update_result = await session.execute(
        text(
            f"""
            UPDATE {schema}.ptg2_v3_snapshot_layout
               SET state = 'sealed', mapping_digest = :mapping_digest,
                   support_digest = :support_digest,
                   layout_manifest = CAST(:layout_manifest AS jsonb),
                   logical_byte_count = :logical_byte_count,
                   heartbeat_at = :heartbeat_at,
                   lease_until = :lease_until,
                   published_at = :published_at
             WHERE snapshot_key = :snapshot_key
               AND state = 'building'
               AND generation = :generation
               AND build_token = :build_token
            RETURNING snapshot_key
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "mapping_digest": expected_digest,
            "support_digest": normalized_support_digest,
            "layout_manifest": json.dumps(
                normalized_layout_manifest,
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
            ),
            "logical_byte_count": int(expected_summary.logical_byte_count),
            "heartbeat_at": _utcnow(),
            "lease_until": _lease_deadline(sealed=True),
            "published_at": _utcnow(),
            "generation": PTG2_V3_SHARED_GENERATION,
            "build_token": str(build_token),
        },
    )
    if update_result.scalar() is None:
        raise RuntimeError("shared PTG layout was not in the expected building generation")
    canonical_snapshot_key = await publish_layout_fingerprint(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
        canonical_snapshot_key=int(snapshot_key),
        generation=PTG2_V3_SHARED_GENERATION,
        mapping_digest=expected_digest,
        support_digest=normalized_support_digest,
    )
    await delete_layout_build_candidate(
        session,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    return SealedSharedLayout(
        int(canonical_snapshot_key),
        expected_digest,
        canonical_snapshot_key != int(snapshot_key),
    )


async def _has_inserted_v3_snapshot_binding(
    session: Any,
    *,
    schema: str,
    snapshot_id: str,
    snapshot_key: int,
) -> bool:
    v3_binding_result = await session.execute(
        text(
            f"""
            INSERT INTO {schema}.ptg2_v3_snapshot_binding
                (snapshot_id, snapshot_key, created_at)
            SELECT :snapshot_id, layout.snapshot_key, :created_at
              FROM {schema}.ptg2_v3_snapshot_layout AS layout
             WHERE layout.snapshot_key = :snapshot_key
               AND layout.state = 'sealed'
               AND layout.generation = :generation
            ON CONFLICT (snapshot_id) DO NOTHING
            RETURNING snapshot_id
            """
        ),
        {
            "snapshot_id": str(snapshot_id),
            "snapshot_key": int(snapshot_key),
            "generation": PTG2_V3_SHARED_GENERATION,
            "created_at": _utcnow(),
        },
    )
    return v3_binding_result.scalar() is not None


async def _existing_snapshot_binding_key(
    session: Any,
    *,
    schema: str,
    snapshot_id: str,
) -> int | None:
    existing_result = await session.execute(
        text(
            f"""
            SELECT snapshot_key
              FROM {schema}.ptg2_v3_snapshot_binding
             WHERE snapshot_id = :snapshot_id
            """
        ),
        {"snapshot_id": str(snapshot_id)},
    )
    existing_snapshot_key = existing_result.scalar()
    return int(existing_snapshot_key) if existing_snapshot_key is not None else None


async def _require_v4_layout_for_binding(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
) -> None:
    layout_result = await session.execute(
        text(
            f"""
            SELECT layout.mapping_digest
              FROM {schema}.ptg2_v3_snapshot_layout AS layout
              JOIN {schema}.ptg2_v4_snapshot_map_root AS root
                ON root.snapshot_key = layout.snapshot_key
               AND root.state = 'complete'
               AND root.map_digest = layout.mapping_digest
             WHERE layout.snapshot_key = :snapshot_key
               AND layout.state = 'sealed'
               AND layout.generation = :generation
             FOR KEY SHARE OF layout, root
            """
        ),
        {
            "snapshot_key": int(snapshot_key),
            "generation": PTG2_V4_SHARED_GENERATION,
        },
    )
    if layout_result.scalar() is None:
        raise RuntimeError("logical PTG snapshot requires a complete V4 map root")


async def _has_inserted_v4_snapshot_binding(
    session: Any,
    *,
    schema: str,
    snapshot_id: str,
    snapshot_key: int,
) -> bool:
    v4_binding_result = await session.execute(
        text(
            f"""
            INSERT INTO {schema}.ptg2_v3_snapshot_binding
                (snapshot_id, snapshot_key, created_at)
            VALUES (:snapshot_id, :snapshot_key, :created_at)
            ON CONFLICT (snapshot_id) DO NOTHING
            RETURNING snapshot_id
            """
        ),
        {
            "snapshot_id": str(snapshot_id),
            "snapshot_key": int(snapshot_key),
            "created_at": _utcnow(),
        },
    )
    return v4_binding_result.scalar() is not None


async def bind_snapshot_to_shared_layout(
    session: Any,
    *,
    schema_name: str,
    snapshot_id: str,
    snapshot_key: int,
) -> None:
    """Bind one logical snapshot to a sealed V3 or complete-map V4 layout."""

    await lock_writable_snapshot(
        session,
        None,
        schema_name=schema_name,
        snapshot_id=str(snapshot_id),
    )
    schema = _quote_ident(schema_name)
    if await _has_inserted_v3_snapshot_binding(
        session,
        schema=schema,
        snapshot_id=snapshot_id,
        snapshot_key=int(snapshot_key),
    ):
        return
    existing_snapshot_key = await _existing_snapshot_binding_key(
        session,
        schema=schema,
        snapshot_id=snapshot_id,
    )
    if existing_snapshot_key is not None:
        if existing_snapshot_key == int(snapshot_key):
            return
        raise RuntimeError("logical PTG snapshot is already bound to another layout")
    await _require_v4_layout_for_binding(
        session,
        schema=schema,
        snapshot_key=int(snapshot_key),
    )
    if await _has_inserted_v4_snapshot_binding(
        session,
        schema=schema,
        snapshot_id=snapshot_id,
        snapshot_key=int(snapshot_key),
    ):
        return
    retry_snapshot_key = await _existing_snapshot_binding_key(
        session,
        schema=schema,
        snapshot_id=snapshot_id,
    )
    if retry_snapshot_key == int(snapshot_key):
        return
    raise RuntimeError("logical PTG snapshot is bound to another layout or physical layout is not sealed")


def _validate_authoritative_mapping_summary(
    summary: SharedMappingDigestSummary,
    *lane_publications: Any,
) -> None:
    """Cross-check bounded lane aggregates against the authoritative mapping set."""

    lane_kinds: list[str] = []
    expected_mapping_count = 0
    expected_unique_block_count = 0
    expected_logical_byte_count = 0
    for publication in lane_publications:
        publication_kinds = tuple(publication.object_kinds)
        if publication_kinds != tuple(sorted(set(publication_kinds))):
            raise RuntimeError("strict V3 publication lane returned invalid object kinds")
        duplicate_kinds = set(lane_kinds).intersection(publication_kinds)
        if duplicate_kinds:
            raise RuntimeError(f"strict V3 publication lanes overlap object kinds: {sorted(duplicate_kinds)}")
        lane_kinds.extend(publication_kinds)
        expected_mapping_count += int(publication.mapping_count)
        expected_unique_block_count += int(publication.unique_block_count)
        expected_logical_byte_count += int(publication.logical_byte_count)

    expected_kinds = tuple(sorted(lane_kinds))
    expected_by_field = {
        "object_kinds": expected_kinds,
        "mapping_count": expected_mapping_count,
        "unique_block_count": expected_unique_block_count,
        "logical_byte_count": expected_logical_byte_count,
    }
    for field_name, expected_value in expected_by_field.items():
        observed_value = getattr(summary, field_name)
        if observed_value != expected_value:
            raise RuntimeError(
                "strict V3 authoritative mapping summary disagrees with publication "
                f"lanes for {field_name}: expected {expected_value!r}, "
                f"observed {observed_value!r}"
            )
