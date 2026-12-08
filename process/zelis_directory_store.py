# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable WAL SQLite partition store and atomic M5 manifest store for Zelis."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import zlib
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory
from process.zelis_directory_contract import (
    ADAPTER_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    ZelisDirectoryError,
    ZelisProviderEntry,
    ZelisState,
    require,
)

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS states (
        state_id INTEGER PRIMARY KEY,
        state_code TEXT NOT NULL UNIQUE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS counties_loaded (
        state_id INTEGER PRIMARY KEY,
        county_count INTEGER NOT NULL,
        loaded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS counties (
        state_id INTEGER NOT NULL,
        county_name TEXT NOT NULL,
        PRIMARY KEY (state_id, county_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS partitions (
        partition_key TEXT PRIMARY KEY,
        network_slug TEXT NOT NULL,
        search_kind TEXT NOT NULL,
        state_code TEXT NOT NULL,
        county TEXT NOT NULL,
        name_prefix TEXT NOT NULL,
        depth INTEGER NOT NULL,
        status TEXT NOT NULL,
        row_count INTEGER NOT NULL,
        response_sha256 TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_zelis_partitions_status
        ON partitions(status, depth, partition_key)
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_rows (
        network_slug TEXT NOT NULL,
        search_kind TEXT NOT NULL,
        row_hash TEXT NOT NULL,
        state_code TEXT NOT NULL,
        entry_json TEXT NOT NULL,
        PRIMARY KEY (network_slug, search_kind, state_code, row_hash)
    )
    """,
)


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def atomic_write_bytes(file_path: Path, raw_bytes: bytes) -> None:
    """Write bytes atomically with fsync and 0640 permissions."""
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".zelis-", dir=file_path.parent)
    try:
        with os.fdopen(fd, "wb") as output_handle:
            output_handle.write(raw_bytes)
            output_handle.flush()
            os.fsync(output_handle.fileno())
            os.fchmod(output_handle.fileno(), 0o640)
        os.replace(temp_name, file_path)
        parent_fd = os.open(file_path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated Zelis directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "zelis_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "zelis_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise ZelisDirectoryError("zelis_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class ZelisPartition:
    """One adaptive search partition unit tracked in SQLite."""

    partition_key: str
    network_slug: str
    search_kind: str
    state_code: str
    county: str
    name_prefix: str
    depth: int


def make_partition_key(network_slug: str, search_kind: str, state_code: str, county: str, name_prefix: str) -> str:
    """Construct a deterministic key for a search partition."""
    return canonical_json([network_slug, search_kind, state_code, county, name_prefix])


@dataclass(frozen=True)
class CompletedZelisCapture:
    """Immutable verified normalized M5 output ready for isolated candidate COPY."""

    path: Path
    manifest_by_field: dict[str, Any]
    capture_id: str

    @property
    def proof(self) -> dict[str, Any]:
        """Return a shallow copy of the verified completion manifest."""
        return dict(self.manifest_by_field)

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return verified normalized resource counts keyed by FHIR resource family."""
        return dict(self.manifest_by_field["resource_counts"])

    def _validate_family_meta(self, family: str, meta_by_field: dict[str, Any]) -> tuple[Path, int, str]:
        expected_count = meta_by_field.get("count")
        expected_sha256 = meta_by_field.get("sha256")
        filename = meta_by_field.get("filename")
        require(
            type(expected_count) is int
            and expected_count >= 0
            and type(expected_sha256) is str
            and _SHA256_RE.fullmatch(expected_sha256) is not None
            and filename == f"{family}.ndjson.gz",
            "zelis_directory_manifest_invalid",
        )
        family_path = self.path / "normalized" / filename
        require(family_path.is_file(), "zelis_directory_normalized_output_missing")
        return family_path, expected_count, expected_sha256

    def iter_resources(self):
        """Stream normalized resources in canonical (resourceType, id) order while verifying SHA-256."""
        outputs_by_family = self.manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "zelis_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            family_path, expected_count, expected_sha256 = self._validate_family_meta(family, outputs_by_family[family])
            actual_sha256 = hashlib.sha256()
            emitted_count = 0
            previous_id: str | None = None
            with gzip.open(family_path, "rb") as stream_handle:
                for line_bytes in stream_handle:
                    actual_sha256.update(line_bytes)
                    resource_map = strict_json(line_bytes.decode("utf-8"))
                    require(
                        type(resource_map) is dict
                        and resource_map.get("resourceType") == family
                        and type(resource_map.get("id")) is str,
                        "zelis_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "zelis_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "zelis_directory_normalized_output_changed",
            )


class ZelisCaptureStore:
    """Source-wide file lock, resumable WAL SQLite checkpointing, and manifest verification."""

    def __init__(self, root: Path | str, root_run_id: str, plan_identity: str, *, require_retained: bool = False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "zelis_directory_capture_identity_invalid")
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise ZelisDirectoryError("zelis_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.plan_identity = plan_identity
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id, plan_identity]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.db_path = self.path / "capture.sqlite"
        self.normalized_dir = self.path / "normalized"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained
        self.has_existing_checkpoint = False
        self.connection: sqlite3.Connection | None = None

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock and open SQLite if present or allowed."""
        require(self._lock.try_acquire(blocking=False) is not None, "zelis_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or self.db_path.is_file()
                require(has_retained, "zelis_directory_retained_capture_required")
            _directory(self.path)
            self._open_db()
        except Exception:
            self.close()
            self._lock.release()
            raise

    def close(self) -> None:
        """Close the SQLite connection cleanly."""
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def release_lock(self) -> None:
        """Close SQLite and release the source-wide acquisition lock."""
        self.close()
        self._lock.release()

    def _open_db(self) -> None:
        connection = sqlite3.connect(str(self.db_path), timeout=30.0)
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=NORMAL")
            connection.execute("PRAGMA cache_size=-32768")
            with connection:
                for statement in _SCHEMA_STATEMENTS:
                    connection.execute(statement)
                existing_id = connection.execute("SELECT value FROM meta WHERE key = 'capture_id'").fetchone()
                if existing_id is None:
                    require(
                        not self._require_retained or self.complete_path.is_file(),
                        "zelis_directory_retained_capture_required",
                    )
                    self.has_existing_checkpoint = False
                    connection.executemany(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)",
                        [
                            ("adapter_id", ADAPTER_ID),
                            ("source_id", SOURCE_ID),
                            ("root_run_id", self.root_run_id),
                            ("capture_id", self.capture_id),
                            ("plan_identity", self.plan_identity),
                            ("capture_complete", "0"),
                            ("origin_requests", "0"),
                        ],
                    )
                else:
                    require(existing_id[0] == self.capture_id, "zelis_directory_capture_identity_changed")
                    self.has_existing_checkpoint = True
        except Exception:
            connection.close()
            raise
        self.connection = connection

    def get_meta(self, key: str, default: str = "") -> str:
        """Read a metadata value from SQLite."""
        assert self.connection is not None
        fetched = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return str(fetched[0]) if fetched is not None else default

    def set_meta(self, key: str, text_val: str) -> None:
        """Persist a metadata value atomically in SQLite."""
        assert self.connection is not None
        with self.connection:
            self.connection.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)", (key, text_val))

    def _is_raw_checkpoint_complete(self) -> bool:
        if not self.has_existing_checkpoint or self.connection is None:
            return False
        if self.get_meta("capture_complete") != "1":
            return False
        return self.partition_summary()["partitions_pending"] == 0

    def _load_manifest_header(self) -> dict[str, Any]:
        manifest_by_field = strict_json(self.complete_path.read_text(encoding="utf-8"))
        require(
            type(manifest_by_field) is dict
            and manifest_by_field.get("adapter_id") == ADAPTER_ID
            and manifest_by_field.get("source_id") == SOURCE_ID
            and manifest_by_field.get("root_run_id") == self.root_run_id
            and manifest_by_field.get("capture_id") == self.capture_id
            and manifest_by_field.get("normalized_output_only") is True,
            "zelis_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        counts_by_family = manifest_by_field.get("resource_counts")
        raw_sha256 = manifest_by_field.get("raw_sha256")
        capture_sha256 = manifest_by_field.get("capture_sha256")
        require(
            type(outputs_by_family) is dict
            and set(outputs_by_family) == set(RESOURCE_TYPES)
            and all(type(outputs_by_family[family]) is dict for family in RESOURCE_TYPES)
            and type(counts_by_family) is dict
            and set(counts_by_family) == set(RESOURCE_TYPES)
            and type(raw_sha256) is str
            and _SHA256_RE.fullmatch(raw_sha256) is not None
            and type(capture_sha256) is str
            and _SHA256_RE.fullmatch(capture_sha256) is not None,
            "zelis_directory_manifest_invalid",
        )
        return manifest_by_field

    def _verify_normalized_outputs(self, manifest_by_field: dict[str, Any]) -> None:
        outputs_by_family = manifest_by_field["outputs_by_family"]
        counts_by_family = manifest_by_field["resource_counts"]
        expected_capture_sha256 = hashlib.sha256(
            canonical_json(
                {
                    "adapter_id": ADAPTER_ID,
                    "raw_sha256": manifest_by_field["raw_sha256"],
                    "outputs_by_family": {
                        family: {
                            "count": outputs_by_family[family].get("count"),
                            "sha256": outputs_by_family[family].get("sha256"),
                        }
                        for family in RESOURCE_TYPES
                    },
                }
            ).encode("utf-8")
        ).hexdigest()
        require(
            manifest_by_field["capture_sha256"] == expected_capture_sha256
            and all(counts_by_family[family] == outputs_by_family[family].get("count") for family in RESOURCE_TYPES),
            "zelis_directory_manifest_invalid",
        )
        completed = CompletedZelisCapture(
            path=self.path, manifest_by_field=manifest_by_field, capture_id=self.capture_id
        )
        deque(completed.iter_resources(), maxlen=0)

    def load_complete(self) -> dict[str, Any] | None:
        """Load and verify a completed normalized manifest and family contents if present on retry."""
        if not self.complete_path.is_file():
            return None
        is_raw_complete = self._is_raw_checkpoint_complete()
        try:
            manifest_by_field = self._load_manifest_header()
        except (OSError, UnicodeDecodeError, ValueError) as error:
            if isinstance(error, ZelisDirectoryError):
                raise
            raise ZelisDirectoryError("zelis_directory_manifest_invalid") from error
        if is_raw_complete:
            require(manifest_by_field["raw_sha256"] == self.raw_digest(), "zelis_directory_raw_checkpoint_changed")
        try:
            self._verify_normalized_outputs(manifest_by_field)
            return manifest_by_field
        except (OSError, EOFError, zlib.error, UnicodeDecodeError, ValueError) as error:
            if is_raw_complete:
                self.complete_path.unlink(missing_ok=True)
                return None
            if isinstance(error, ZelisDirectoryError):
                raise
            raise ZelisDirectoryError("zelis_directory_normalized_output_changed") from error

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Commit the verified completion manifest atomically."""
        atomic_write_bytes(self.complete_path, (canonical_json(manifest_by_field) + "\n").encode("utf-8"))

    def load_states(self) -> tuple[ZelisState, ...]:
        """Return previously discovered states from SQLite, if any."""
        assert self.connection is not None
        fetched = self.connection.execute("SELECT state_id, state_code FROM states ORDER BY state_code").fetchall()
        return tuple(ZelisState(state_id=int(sid), state_code=str(code)) for sid, code in fetched)

    def save_states(self, states: tuple[ZelisState, ...]) -> None:
        """Persist discovered states idempotently."""
        assert self.connection is not None
        with self.connection:
            self.connection.executemany(
                "INSERT OR IGNORE INTO states(state_id, state_code) VALUES(?, ?)",
                [(state.state_id, state.state_code) for state in states],
            )

    def has_counties_loaded(self, state_id: int) -> bool:
        """Return whether counties for state_id were already fetched and saved."""
        assert self.connection is not None
        fetched = self.connection.execute("SELECT 1 FROM counties_loaded WHERE state_id = ?", (state_id,)).fetchone()
        return fetched is not None

    def load_counties(self, state_id: int) -> tuple[str, ...]:
        """Return cached counties for state_id."""
        assert self.connection is not None
        fetched = self.connection.execute(
            "SELECT county_name FROM counties WHERE state_id = ? ORDER BY county_name", (state_id,)
        ).fetchall()
        return tuple(str(entry[0]) for entry in fetched)

    def save_counties(self, state_id: int, county_names: tuple[str, ...]) -> None:
        """Persist counties for state_id idempotently."""
        assert self.connection is not None
        with self.connection:
            self.connection.executemany(
                "INSERT OR IGNORE INTO counties(state_id, county_name) VALUES(?, ?)",
                [(state_id, county_name) for county_name in county_names],
            )
            self.connection.execute(
                "INSERT OR REPLACE INTO counties_loaded(state_id, county_count, loaded_at) VALUES(?, ?, ?)",
                (state_id, len(county_names), _utc_now()),
            )

    def enqueue_partitions(self, partitions: list[ZelisPartition]) -> int:
        """Insert pending partitions idempotently and return how many were newly added."""
        if not partitions:
            return 0
        assert self.connection is not None
        now = _utc_now()
        with self.connection:
            before = self.connection.total_changes
            self.connection.executemany(
                "INSERT OR IGNORE INTO partitions("
                "partition_key, network_slug, search_kind, state_code, county, name_prefix, "
                "depth, status, row_count, response_sha256, updated_at"
                ") VALUES(?, ?, ?, ?, ?, ?, ?, 'pending', 0, '', ?)",
                [
                    (
                        part.partition_key,
                        part.network_slug,
                        part.search_kind,
                        part.state_code,
                        part.county,
                        part.name_prefix,
                        part.depth,
                        now,
                    )
                    for part in partitions
                ],
            )
            return self.connection.total_changes - before

    def pending_partitions(self) -> list[ZelisPartition]:
        """Return all remaining pending partitions in deterministic order."""
        assert self.connection is not None
        fetched = self.connection.execute(
            "SELECT partition_key, network_slug, search_kind, state_code, county, name_prefix, depth "
            "FROM partitions WHERE status = 'pending' ORDER BY depth, partition_key"
        ).fetchall()
        return [
            ZelisPartition(
                partition_key=str(pk),
                network_slug=str(slug),
                search_kind=str(kind),
                state_code=str(state),
                county=str(county),
                name_prefix=str(prefix),
                depth=int(depth),
            )
            for pk, slug, kind, state, county, prefix, depth in fetched
        ]

    def record_partition_outcome(
        self,
        partition: ZelisPartition,
        entries: list[ZelisProviderEntry],
        *,
        status: str,
        response_sha256: str,
        child_partitions: list[ZelisPartition],
    ) -> None:
        """Atomically persist captured rows, mark partition status, and enqueue any subdivisions."""
        assert self.connection is not None
        now = _utc_now()
        row_tuples = []
        for entry in entries:
            effective_state = (entry.state or partition.state_code).strip().upper()
            encoded = canonical_json(entry.to_storage_dict())
            row_hash = hashlib.sha256(f"{effective_state}|{encoded}".encode("utf-8")).hexdigest()[:32]
            row_tuples.append((partition.network_slug, partition.search_kind, row_hash, effective_state, encoded))
        with self.connection:
            if row_tuples:
                self.connection.executemany(
                    "INSERT OR IGNORE INTO raw_rows(network_slug, search_kind, row_hash, state_code, entry_json) "
                    "VALUES(?, ?, ?, ?, ?)",
                    row_tuples,
                )
            self.connection.execute(
                "UPDATE partitions SET status = ?, row_count = ?, response_sha256 = ?, updated_at = ? "
                "WHERE partition_key = ?",
                (status, len(entries), response_sha256, now, partition.partition_key),
            )
            if child_partitions:
                self.connection.executemany(
                    "INSERT OR IGNORE INTO partitions("
                    "partition_key, network_slug, search_kind, state_code, county, name_prefix, "
                    "depth, status, row_count, response_sha256, updated_at"
                    ") VALUES(?, ?, ?, ?, ?, ?, ?, 'pending', 0, '', ?)",
                    [
                        (
                            child.partition_key,
                            child.network_slug,
                            child.search_kind,
                            child.state_code,
                            child.county,
                            child.name_prefix,
                            child.depth,
                            now,
                        )
                        for child in child_partitions
                    ],
                )

    def partition_summary(self) -> dict[str, int]:
        """Return bounded partition and captured row counts from SQLite."""
        assert self.connection is not None
        counts_by_status = dict(
            self.connection.execute("SELECT status, count(*) FROM partitions GROUP BY status").fetchall()
        )
        raw_count = int(self.connection.execute("SELECT count(*) FROM raw_rows").fetchone()[0])
        capped_leaves = int(
            self.connection.execute(
                "SELECT count(*) FROM partitions WHERE status = 'complete' AND row_count >= 200"
            ).fetchone()[0]
        )
        return {
            "partitions_pending": int(counts_by_status.get("pending", 0)),
            "partitions_complete": int(counts_by_status.get("complete", 0)),
            "partitions_split": int(counts_by_status.get("split", 0)),
            "capped_leaf_partitions": capped_leaves,
            "deduped_raw_rows": raw_count,
        }

    def raw_digest(self) -> str:
        """Compute a deterministic SHA-256 digest over all captured raw payloads and partition receipts."""
        assert self.connection is not None
        digest = hashlib.sha256()
        for pk, status, sha in self.connection.execute(
            "SELECT partition_key, status, response_sha256 FROM partitions ORDER BY partition_key"
        ):
            digest.update(f"P|{pk}|{status}|{sha}\n".encode("utf-8"))
        for slug, kind, state_code, row_hash, entry_json in self.connection.execute(
            "SELECT network_slug, search_kind, state_code, row_hash, entry_json "
            "FROM raw_rows ORDER BY network_slug, search_kind, state_code, row_hash"
        ):
            payload_sha256 = hashlib.sha256(f"{state_code}|{entry_json}".encode("utf-8")).hexdigest()
            require(payload_sha256[:32] == row_hash, "zelis_directory_raw_checkpoint_changed")
            digest.update(f"R|{slug}|{kind}|{state_code}|{payload_sha256}\n".encode("utf-8"))
        return digest.hexdigest()

    def iter_raw_entries(self):
        """Stream all deduplicated (network_slug, search_kind, state_code, entry_dict) records in order."""
        assert self.connection is not None
        cursor = self.connection.execute(
            "SELECT network_slug, search_kind, state_code, entry_json "
            "FROM raw_rows ORDER BY network_slug, search_kind, state_code, row_hash"
        )
        for network_slug, search_kind, state_code, entry_json in cursor:
            yield str(network_slug), str(search_kind), str(state_code), json.loads(entry_json)
