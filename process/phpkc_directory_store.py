# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable SQLite checkpointing, source lock, and atomic artifact storage for PHP KC."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.phpkc_directory_contract import (
    ADAPTER_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    PhpkcDirectoryError,
    require,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
    meta_key TEXT PRIMARY KEY,
    meta_text TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slices (
    slice_key TEXT PRIMARY KEY,
    directory_id TEXT NOT NULL,
    provider_type_id TEXT NOT NULL,
    specialty_id TEXT NOT NULL,
    name_prefix TEXT NOT NULL,
    anchor_id TEXT NOT NULL,
    status TEXT NOT NULL,
    entry_count INTEGER NOT NULL DEFAULT 0,
    response_sha256 TEXT,
    completed_at TEXT
);
CREATE TABLE IF NOT EXISTS raw_entries (
    directory_id TEXT NOT NULL,
    entry_sha256 TEXT NOT NULL,
    entry_json TEXT NOT NULL,
    PRIMARY KEY (directory_id, entry_sha256)
);
"""


@dataclass(frozen=True)
class PhpkcSliceSpec:
    """One resumable ProviderSearchX query partition."""

    slice_key: str
    directory_id: str
    provider_type_id: str
    specialty_id: str
    name_prefix: str
    anchor_id: str


def make_slice_key(directory_id: str, specialty_id: str, name_prefix: str, anchor_id: str) -> str:
    """Construct a deterministic slice key for SQLite checkpointing."""
    return f"{directory_id}|{anchor_id}|{specialty_id or '*'}|{name_prefix or '*'}"


def compute_capture_sha256(raw_sha256: str, outputs_by_family: dict[str, dict[str, Any]]) -> str:
    """Compute the canonical aggregate SHA-256 binding adapter, raw digest, and family outputs."""
    return hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": raw_sha256,
                "outputs_by_family": {
                    family: {
                        "count": outputs_by_family[family]["count"],
                        "sha256": outputs_by_family[family]["sha256"],
                    }
                    for family in RESOURCE_TYPES
                },
            }
        ).encode("utf-8")
    ).hexdigest()


def atomic_write_bytes(file_path: Path, raw_bytes: bytes, *, is_immutable: bool = False) -> None:
    """Write bytes atomically with fsync on file and parent directory."""
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".phpkc-", dir=file_path.parent)
    try:
        with os.fdopen(fd, "wb") as output_handle:
            output_handle.write(raw_bytes)
            output_handle.flush()
            os.fsync(output_handle.fileno())
            os.fchmod(output_handle.fileno(), 0o640)
        if is_immutable:
            try:
                os.link(temp_name, file_path)
            except FileExistsError:
                require(file_path.read_bytes() == raw_bytes, "phpkc_directory_retained_evidence_changed")
        else:
            os.replace(temp_name, file_path)
        parent_fd = os.open(file_path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated PHP KC directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "phpkc_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "phpkc_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise PhpkcDirectoryError("phpkc_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class CompletedPhpkcCapture:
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

    def _validate_family_meta(self, family: str, meta_by_field: Any) -> tuple[int, str, Path]:
        require(type(meta_by_field) is dict, "phpkc_directory_manifest_invalid")
        expected_count = meta_by_field.get("count")
        expected_sha256 = meta_by_field.get("sha256")
        filename = meta_by_field.get("filename")
        require(
            type(expected_count) is int
            and expected_count >= 0
            and type(expected_sha256) is str
            and _SHA256_RE.fullmatch(expected_sha256) is not None
            and filename == f"{family}.ndjson.gz",
            "phpkc_directory_manifest_invalid",
        )
        family_path = self.path / "normalized" / filename
        require(family_path.is_file(), "phpkc_directory_normalized_output_missing")
        return expected_count, expected_sha256, family_path

    def iter_resources(self):
        """Stream normalized resources in canonical (resourceType, id) order while verifying SHA-256."""
        outputs_by_family = self.manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "phpkc_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            expected_count, expected_sha256, family_path = self._validate_family_meta(family, outputs_by_family[family])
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
                        "phpkc_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "phpkc_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "phpkc_directory_normalized_output_changed",
            )


class PhpkcCaptureStore:
    """Source-wide file lock, resumable SQLite capture DB, and normalized manifest store."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "phpkc_directory_capture_identity_invalid")
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise PhpkcDirectoryError("phpkc_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.db_path = self.path / "capture.sqlite3"
        self.normalized_dir = self.path / "normalized"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained
        self._conn: sqlite3.Connection | None = None

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock for this run."""
        require(self._lock.try_acquire(blocking=False) is not None, "phpkc_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or self.db_path.is_file()
                require(has_retained, "phpkc_directory_retained_capture_required")
            _directory(self.path)
        except Exception:
            self._lock.release()
            raise

    def release_lock(self) -> None:
        """Close any open SQLite connection and release the source lock."""
        self.close_db()
        self._lock.release()

    def open_db(self) -> sqlite3.Connection:
        """Open and initialize the WAL-mode SQLite checkpoint database."""
        if self._conn is not None:
            return self._conn
        is_existing = self.db_path.is_file()
        require(is_existing or not self._require_retained, "phpkc_directory_retained_capture_required")
        try:
            conn = sqlite3.connect(str(self.db_path), timeout=30.0)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.executescript(_SCHEMA_SQL)
        except sqlite3.DatabaseError as error:
            raise PhpkcDirectoryError("phpkc_directory_raw_corrupted") from error
        self._conn = conn
        stored_adapter = self.get_meta("adapter_id")
        if stored_adapter is None:
            require(not self._require_retained, "phpkc_directory_retained_capture_required")
            self._write_initial_meta()
        else:
            require(
                stored_adapter == ADAPTER_ID
                and self.get_meta("source_id") == SOURCE_ID
                and self.get_meta("root_run_id") == self.root_run_id
                and self.get_meta("capture_id") == self.capture_id,
                "phpkc_directory_retained_evidence_changed",
            )
        return conn

    def _write_initial_meta(self) -> None:
        conn = self._require_conn()
        with conn:
            conn.executemany(
                "INSERT OR REPLACE INTO meta(meta_key, meta_text) VALUES (?, ?)",
                [
                    ("adapter_id", ADAPTER_ID),
                    ("source_id", SOURCE_ID),
                    ("root_run_id", self.root_run_id),
                    ("capture_id", self.capture_id),
                    ("raw_complete", "0"),
                ],
            )

    def close_db(self) -> None:
        """Close the checkpoint SQLite connection if open."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            return self.open_db()
        return self._conn

    def get_meta(self, meta_key: str) -> str | None:
        """Read one metadata string value from the checkpoint database."""
        conn = self._require_conn()
        found = conn.execute("SELECT meta_text FROM meta WHERE meta_key = ?", (meta_key,)).fetchone()
        return found[0] if found is not None else None

    def set_meta(self, meta_key: str, meta_text: str) -> None:
        """Upsert one metadata string value in the checkpoint database."""
        conn = self._require_conn()
        with conn:
            conn.execute("INSERT OR REPLACE INTO meta(meta_key, meta_text) VALUES (?, ?)", (meta_key, meta_text))

    def is_raw_complete(self) -> bool:
        """Return True when all search slices finished and raw capture is sealed."""
        return self.get_meta("raw_complete") == "1"

    def mark_raw_complete(self, raw_sha256: str, origin_requests: int) -> None:
        """Seal raw capture completion inside SQLite for zero-fetch retries."""
        conn = self._require_conn()
        with conn:
            conn.executemany(
                "INSERT OR REPLACE INTO meta(meta_key, meta_text) VALUES (?, ?)",
                [
                    ("raw_complete", "1"),
                    ("raw_sha256", raw_sha256),
                    ("raw_origin_requests", str(origin_requests)),
                    ("raw_completed_at", datetime.now(UTC).isoformat()),
                ],
            )

    def enqueue_slices(self, slice_specs: list[PhpkcSliceSpec]) -> int:
        """Insert newly planned slices without overwriting completed or subdivided slices."""
        if not slice_specs:
            return 0
        conn = self._require_conn()
        before_changes = conn.total_changes
        with conn:
            conn.executemany(
                "INSERT OR IGNORE INTO slices("
                "slice_key, directory_id, provider_type_id, specialty_id, name_prefix, anchor_id, status"
                ") VALUES (?, ?, ?, ?, ?, ?, 'pending')",
                [
                    (
                        spec.slice_key,
                        spec.directory_id,
                        spec.provider_type_id,
                        spec.specialty_id,
                        spec.name_prefix,
                        spec.anchor_id,
                    )
                    for spec in slice_specs
                ],
            )
        return conn.total_changes - before_changes

    def pending_slices(self) -> list[PhpkcSliceSpec]:
        """Return all pending search slices in deterministic key order."""
        conn = self._require_conn()
        fetched = conn.execute(
            "SELECT slice_key, directory_id, provider_type_id, specialty_id, name_prefix, anchor_id "
            "FROM slices WHERE status = 'pending' ORDER BY slice_key"
        ).fetchall()
        return [PhpkcSliceSpec(*entry) for entry in fetched]

    def record_slice_done(
        self,
        slice_spec: PhpkcSliceSpec,
        validated_entries: list[dict[str, Any]],
        response_sha256: str,
    ) -> int:
        """Persist deduplicated raw entries for one slice and mark the slice done atomically."""
        conn = self._require_conn()
        encoded_entries = [
            (
                slice_spec.directory_id,
                hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
                encoded,
            )
            for encoded in (canonical_json(entry_by_field) for entry_by_field in validated_entries)
        ]
        completed_at = datetime.now(UTC).isoformat()
        with conn:
            if encoded_entries:
                conn.executemany(
                    "INSERT OR IGNORE INTO raw_entries(directory_id, entry_sha256, entry_json) VALUES (?, ?, ?)",
                    encoded_entries,
                )
            conn.execute(
                "UPDATE slices SET status = 'done', entry_count = ?, response_sha256 = ?, completed_at = ? "
                "WHERE slice_key = ?",
                (len(validated_entries), response_sha256, completed_at, slice_spec.slice_key),
            )
        return len(encoded_entries)

    def mark_slice_subdivided(self, slice_key: str, child_specs: list[PhpkcSliceSpec]) -> None:
        """Mark an oversized slice as subdivided and atomically enqueue its child prefix slices."""
        conn = self._require_conn()
        completed_at = datetime.now(UTC).isoformat()
        with conn:
            conn.executemany(
                "INSERT OR IGNORE INTO slices("
                "slice_key, directory_id, provider_type_id, specialty_id, name_prefix, anchor_id, status"
                ") VALUES (?, ?, ?, ?, ?, ?, 'pending')",
                [
                    (
                        spec.slice_key,
                        spec.directory_id,
                        spec.provider_type_id,
                        spec.specialty_id,
                        spec.name_prefix,
                        spec.anchor_id,
                    )
                    for spec in child_specs
                ],
            )
            conn.execute(
                "UPDATE slices SET status = 'subdivided', completed_at = ? WHERE slice_key = ?",
                (completed_at, slice_key),
            )

    def slice_progress_counts(self) -> dict[str, int]:
        """Return bounded counts of slices by status and deduplicated raw entries."""
        conn = self._require_conn()
        counts_by_status = {"pending": 0, "done": 0, "subdivided": 0}
        for status_name, count_val in conn.execute("SELECT status, count(*) FROM slices GROUP BY status"):
            counts_by_status[str(status_name)] = int(count_val)
        raw_total = conn.execute("SELECT count(*) FROM raw_entries").fetchone()[0]
        counts_by_status["raw_entries"] = int(raw_total)
        return counts_by_status

    def compute_raw_digest(self) -> str:
        """Compute a deterministic SHA-256 over all verified deduplicated captured raw entries."""
        conn = self._require_conn()
        digest = hashlib.sha256()
        for directory_id, entry_sha256, entry_json in conn.execute(
            "SELECT directory_id, entry_sha256, entry_json FROM raw_entries ORDER BY directory_id, entry_sha256"
        ):
            require(
                type(entry_sha256) is str
                and type(entry_json) is str
                and hashlib.sha256(entry_json.encode("utf-8")).hexdigest() == entry_sha256,
                "phpkc_directory_raw_corrupted",
            )
            digest.update(f"{directory_id}:{entry_sha256}\n".encode("utf-8"))
        return digest.hexdigest()

    def iter_raw_entries(self):
        """Yield (directory_id, decoded_entry_dict) in deterministic canonical order."""
        conn = self._require_conn()
        cursor = conn.execute("SELECT directory_id, entry_json FROM raw_entries ORDER BY directory_id, entry_sha256")
        for directory_id, entry_json in cursor:
            yield directory_id, json.loads(entry_json)

    def load_complete(self) -> dict[str, Any] | None:
        """Load and verify a completed normalized manifest if present on retry."""
        if not self.complete_path.is_file():
            return None
        manifest_by_field = strict_json(self.complete_path.read_text(encoding="utf-8"))
        raw_sha256 = manifest_by_field.get("raw_sha256") if type(manifest_by_field) is dict else None
        capture_sha256 = manifest_by_field.get("capture_sha256") if type(manifest_by_field) is dict else None
        require(
            type(manifest_by_field) is dict
            and manifest_by_field.get("adapter_id") == ADAPTER_ID
            and manifest_by_field.get("source_id") == SOURCE_ID
            and manifest_by_field.get("root_run_id") == self.root_run_id
            and manifest_by_field.get("capture_id") == self.capture_id
            and manifest_by_field.get("normalized_output_only") is True
            and type(raw_sha256) is str
            and _SHA256_RE.fullmatch(raw_sha256) is not None
            and type(capture_sha256) is str
            and _SHA256_RE.fullmatch(capture_sha256) is not None,
            "phpkc_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "phpkc_directory_manifest_invalid",
        )
        expected_counts_by_family: dict[str, int] = {}
        for family in RESOURCE_TYPES:
            meta_by_field = outputs_by_family[family]
            require(
                type(meta_by_field) is dict
                and type(meta_by_field.get("count")) is int
                and meta_by_field["count"] >= 0
                and type(meta_by_field.get("sha256")) is str
                and _SHA256_RE.fullmatch(meta_by_field["sha256"]) is not None
                and meta_by_field.get("filename") == f"{family}.ndjson.gz",
                "phpkc_directory_manifest_invalid",
            )
            family_path = self.normalized_dir / f"{family}.ndjson.gz"
            require(family_path.is_file(), "phpkc_directory_normalized_output_missing")
            expected_counts_by_family[family] = meta_by_field["count"]
        require(
            manifest_by_field.get("resource_counts") == expected_counts_by_family
            and capture_sha256 == compute_capture_sha256(raw_sha256, outputs_by_family),
            "phpkc_directory_manifest_invalid",
        )
        return manifest_by_field

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Commit the verified completion manifest atomically."""
        atomic_write_bytes(
            self.complete_path,
            (canonical_json(manifest_by_field) + "\n").encode("utf-8"),
        )
