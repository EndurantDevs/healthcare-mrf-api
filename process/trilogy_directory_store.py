# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable WAL SQLite checkpointing and atomic retained M5 artifact storage for Trilogy."""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import os
import re
import sqlite3
import tempfile
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.trilogy_directory_contract import (
    ADAPTER_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TrilogyDirectoryError,
    TrilogyProviderEntry,
    TrilogyProviderPage,
    TrilogySearchSlice,
    require,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_EXPECTED_TABLES = frozenset({"meta", "discovered_tabs", "slices", "slice_pages", "raw_entries"})
_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE discovered_tabs (
        tab_key TEXT PRIMARY KEY,
        owner_id TEXT NOT NULL,
        query_type TEXT NOT NULL,
        first_select TEXT NOT NULL,
        option_count INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        fetched_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE slices (
        slice_key TEXT PRIMARY KEY,
        owner_id TEXT NOT NULL,
        query_type TEXT NOT NULL,
        first_select TEXT NOT NULL,
        second_select TEXT NOT NULL,
        status TEXT NOT NULL,
        records_total INTEGER NOT NULL DEFAULT 0,
        records_filtered INTEGER NOT NULL DEFAULT 0,
        next_start INTEGER NOT NULL DEFAULT 0,
        pages_fetched INTEGER NOT NULL DEFAULT 0,
        rows_fetched INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE slice_pages (
        slice_key TEXT NOT NULL,
        start_offset INTEGER NOT NULL,
        row_count INTEGER NOT NULL,
        records_filtered INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        fetched_at TEXT NOT NULL,
        PRIMARY KEY (slice_key, start_offset)
    )
    """,
    """
    CREATE TABLE raw_entries (
        slice_key TEXT NOT NULL,
        owner_id TEXT NOT NULL,
        entry_key TEXT NOT NULL,
        second_select TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        PRIMARY KEY (slice_key, entry_key)
    )
    """,
)


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _atomic_write_bytes(file_path: Path, raw_bytes: bytes) -> None:
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".trilogy-", dir=file_path.parent)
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
    """Return the dedicated Trilogy directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "trilogy_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "trilogy_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise TrilogyDirectoryError("trilogy_directory_artifact_root_invalid") from error


def _entry_dedupe_key(entry: TrilogyProviderEntry, payload_json: str | None = None) -> str:
    serialized = canonical_json(asdict(entry)) if payload_json is None else payload_json
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:32]


def _decode_raw_entry(payload_text: str) -> TrilogyProviderEntry:
    decoded_by_field = json.loads(payload_text)
    decoded_by_field["specialties"] = tuple(decoded_by_field.get("specialties") or ())
    return TrilogyProviderEntry(**decoded_by_field)


def _configure_sqlite(connection: sqlite3.Connection) -> None:
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA temp_store=DEFAULT")
    connection.execute("PRAGMA cache_size=-32768")


def _is_initialized_sqlite(connection: sqlite3.Connection) -> bool:
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "trilogy_directory_sqlite_schema_invalid")
    return True


class TrilogyCheckpointDB:
    """Durable WAL SQLite checkpoint for resumable multi-network Trilogy capture."""

    def __init__(self, db_path: Path, capture_identity: dict[str, Any], *, is_retained_required: bool = False):
        has_existing = db_path.is_file()
        require(not is_retained_required or has_existing, "trilogy_directory_retained_capture_required")
        _directory(db_path.parent)
        self.db_path = db_path
        self.connection = sqlite3.connect(str(db_path), timeout=30.0)
        try:
            _configure_sqlite(self.connection)
            if not _is_initialized_sqlite(self.connection):
                require(not is_retained_required, "trilogy_directory_retained_capture_required")
                with self.connection:
                    self.connection.execute("BEGIN IMMEDIATE")
                    for statement in _SCHEMA_STATEMENTS:
                        self.connection.execute(statement)
                    self.connection.execute(
                        "INSERT INTO meta(key, value) VALUES(?, ?)",
                        ("capture_identity", canonical_json(capture_identity)),
                    )
            else:
                stored = self.get_meta("capture_identity")
                require(stored == capture_identity, "trilogy_directory_capture_identity_changed")
        except Exception:
            self.connection.close()
            raise

    def close(self) -> None:
        """Flush WAL checkpoint and close the SQLite handle cleanly."""
        with contextlib.suppress(sqlite3.Error):
            self.connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.connection.close()

    def get_meta(self, key: str) -> Any:
        """Read one JSON-encoded metadata entry or return None if absent."""
        found = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return None if found is None else json.loads(found[0])

    def set_meta(self, key: str, metadata_val: Any) -> None:
        """Persist one JSON-encoded metadata entry atomically."""
        with self.connection:
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, canonical_json(metadata_val)),
            )

    def completed_tab_keys(self) -> set[str]:
        """Return all already-discovered autocomplete tab keys."""
        cursor = self.connection.execute("SELECT tab_key FROM discovered_tabs")
        return {str(found[0]) for found in cursor.fetchall()}

    def record_discovered_tab(
        self,
        tab_key: str,
        *,
        owner_id: str,
        query_type: str,
        first_select: str,
        slices: tuple[TrilogySearchSlice, ...],
        sha256_hex: str,
    ) -> None:
        """Persist one autocomplete response and register all discovered slices idempotently."""
        now_iso = _utc_now()
        slice_tuples = [
            (
                search_slice.slice_key,
                search_slice.owner_id,
                search_slice.query_type,
                search_slice.first_select,
                search_slice.second_select,
                "pending",
                now_iso,
            )
            for search_slice in slices
        ]
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO discovered_tabs(tab_key, owner_id, query_type, first_select, option_count, sha256, fetched_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(tab_key) DO UPDATE SET
                    option_count=excluded.option_count,
                    sha256=excluded.sha256,
                    fetched_at=excluded.fetched_at
                """,
                (tab_key, owner_id, query_type, first_select, len(slices), sha256_hex, now_iso),
            )
            self.connection.executemany(
                """
                INSERT OR IGNORE INTO slices(
                    slice_key, owner_id, query_type, first_select, second_select, status, updated_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                """,
                slice_tuples,
            )

    def pending_slices(self) -> list[tuple[TrilogySearchSlice, int, int]]:
        """Return incomplete slices along with their resume start offset and pages fetched."""
        cursor = self.connection.execute(
            """
            SELECT slice_key, owner_id, query_type, first_select, second_select, next_start, pages_fetched
            FROM slices
            WHERE status != 'complete'
            ORDER BY owner_id, query_type, first_select, second_select
            """
        )
        pending_list: list[tuple[TrilogySearchSlice, int, int]] = []
        for cols in cursor.fetchall():
            search_slice = TrilogySearchSlice(
                slice_key=cols[0],
                owner_id=cols[1],
                query_type=cols[2],
                first_select=cols[3],
                second_select=cols[4],
            )
            pending_list.append((search_slice, int(cols[5]), int(cols[6])))
        return pending_list

    def reset_incomplete_slice(self, slice_key: str) -> None:
        """Clear partial pages and rows from an incomplete slice before recapturing from offset 0."""
        with self.connection:
            self.connection.execute("DELETE FROM slice_pages WHERE slice_key = ?", (slice_key,))
            self.connection.execute("DELETE FROM raw_entries WHERE slice_key = ?", (slice_key,))
            self.connection.execute(
                "UPDATE slices SET status='pending', records_total=0, records_filtered=0, "
                "next_start=0, pages_fetched=0, rows_fetched=0, updated_at=? "
                "WHERE slice_key = ? AND status != 'complete'",
                (_utc_now(), slice_key),
            )

    def record_slice_page(
        self,
        search_slice: TrilogySearchSlice,
        *,
        start_offset: int,
        page: TrilogyProviderPage,
        sha256_hex: str,
        is_complete: bool,
    ) -> None:
        """Atomically persist one DataTables page, its entries, and the slice cursor."""
        now_iso = _utc_now()
        next_start = start_offset + len(page.entries)
        status = "complete" if is_complete else "in_progress"
        entry_tuples = []
        for entry in page.entries:
            payload_json = canonical_json(asdict(entry))
            entry_tuples.append(
                (
                    search_slice.slice_key,
                    entry.owner_id,
                    _entry_dedupe_key(entry, payload_json),
                    entry.second_select,
                    payload_json,
                )
            )
        with self.connection:
            self.connection.execute(
                "INSERT INTO slice_pages(slice_key, start_offset, row_count, records_filtered, sha256, fetched_at) "
                "VALUES(?, ?, ?, ?, ?, ?) ON CONFLICT(slice_key, start_offset) DO UPDATE SET "
                "row_count=excluded.row_count, records_filtered=excluded.records_filtered, "
                "sha256=excluded.sha256, fetched_at=excluded.fetched_at",
                (search_slice.slice_key, start_offset, len(page.entries), page.records_filtered, sha256_hex, now_iso),
            )
            if entry_tuples:
                self.connection.executemany(
                    "INSERT OR REPLACE INTO raw_entries(slice_key, owner_id, entry_key, second_select, payload_json) "
                    "VALUES(?, ?, ?, ?, ?)",
                    entry_tuples,
                )
            self.connection.execute(
                "UPDATE slices SET status=?, records_total=?, records_filtered=?, next_start=?, "
                "pages_fetched=pages_fetched+1, rows_fetched=rows_fetched+?, updated_at=? WHERE slice_key=?",
                (
                    status,
                    page.records_total,
                    page.records_filtered,
                    next_start,
                    len(page.entries),
                    now_iso,
                    search_slice.slice_key,
                ),
            )

    def iter_raw_entries(self):
        """Stream all persisted TrilogyProviderEntry objects in deterministic order."""
        cursor = self.connection.execute("SELECT payload_json FROM raw_entries ORDER BY owner_id, entry_key, slice_key")
        for (payload_text,) in cursor:
            yield _decode_raw_entry(payload_text)

    def summary_stats(self) -> dict[str, Any]:
        """Compute bounded enumeration counts and a deterministic SHA-256 over all captured pages."""
        slice_counts = self.connection.execute(
            "SELECT COUNT(*), SUM(CASE WHEN status = 'complete' THEN 1 ELSE 0 END), "
            "COALESCE(SUM(pages_fetched), 0), COALESCE(SUM(rows_fetched), 0) FROM slices"
        ).fetchone()
        raw_entry_count = int(self.connection.execute("SELECT COUNT(*) FROM raw_entries").fetchone()[0])
        owners_found = self.connection.execute(
            "SELECT owner_id, COUNT(*) FROM raw_entries GROUP BY owner_id ORDER BY owner_id"
        ).fetchall()
        digest = hashlib.sha256()
        for tab_key, tab_sha in self.connection.execute("SELECT tab_key, sha256 FROM discovered_tabs ORDER BY tab_key"):
            digest.update(f"tab:{tab_key}:{tab_sha}\n".encode("utf-8"))
        for slice_key, start_offset, page_sha in self.connection.execute(
            "SELECT slice_key, start_offset, sha256 FROM slice_pages ORDER BY slice_key, start_offset"
        ):
            digest.update(f"page:{slice_key}:{start_offset}:{page_sha}\n".encode("utf-8"))
        return {
            "total_slices": int(slice_counts[0] or 0),
            "completed_slices": int(slice_counts[1] or 0),
            "pages_fetched": int(slice_counts[2] or 0),
            "rows_fetched": int(slice_counts[3] or 0),
            "raw_entry_count": raw_entry_count,
            "raw_entries_by_owner": {str(owner): int(cnt) for owner, cnt in owners_found},
            "raw_sha256": digest.hexdigest(),
        }


@dataclass(frozen=True)
class CompletedTrilogyCapture:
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

    def iter_resources(self):
        """Stream normalized resources in canonical (resourceType, id) order while verifying SHA-256."""
        outputs_by_family = self.manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "trilogy_directory_manifest_invalid",
        )
        normalized_dir = self.path / "normalized"
        for family in RESOURCE_TYPES:
            meta_by_field = outputs_by_family[family]
            expected_count = meta_by_field.get("count")
            expected_sha256 = meta_by_field.get("sha256")
            filename = meta_by_field.get("filename")
            require(
                type(expected_count) is int
                and expected_count >= 0
                and type(expected_sha256) is str
                and _SHA256_RE.fullmatch(expected_sha256) is not None
                and filename == f"{family}.ndjson.gz",
                "trilogy_directory_manifest_invalid",
            )
            family_path = normalized_dir / filename
            require(family_path.is_file(), "trilogy_directory_normalized_output_missing")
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
                        "trilogy_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "trilogy_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "trilogy_directory_normalized_output_changed",
            )


class TrilogyCaptureStore:
    """Source-wide file lock, SQLite checkpoint location, and verified manifest store."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(
            type(root_run_id) is str and 0 < len(root_run_id) <= 256,
            "trilogy_directory_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise TrilogyDirectoryError("trilogy_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.sqlite_path = self.path / "capture.sqlite"
        self.normalized_dir = self.path / "normalized"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock for this run."""
        require(self._lock.try_acquire(blocking=False) is not None, "trilogy_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or self.sqlite_path.is_file()
                require(has_retained, "trilogy_directory_retained_capture_required")
            _directory(self.path)
        except Exception:
            self._lock.release()
            raise

    def release_lock(self) -> None:
        """Release the source-wide acquisition lock."""
        self._lock.release()

    def load_complete(self) -> dict[str, Any] | None:
        """Load and verify a completed normalized manifest if present on retry."""
        if not self.complete_path.is_file():
            return None
        manifest_by_field = strict_json(self.complete_path.read_text(encoding="utf-8"))
        require(
            type(manifest_by_field) is dict
            and manifest_by_field.get("adapter_id") == ADAPTER_ID
            and manifest_by_field.get("source_id") == SOURCE_ID
            and manifest_by_field.get("root_run_id") == self.root_run_id
            and manifest_by_field.get("capture_id") == self.capture_id
            and manifest_by_field.get("normalized_output_only") is True,
            "trilogy_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "trilogy_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            family_path = self.normalized_dir / f"{family}.ndjson.gz"
            require(family_path.is_file(), "trilogy_directory_normalized_output_missing")
        return manifest_by_field

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Commit the verified completion manifest atomically."""
        _atomic_write_bytes(
            self.complete_path,
            (canonical_json(manifest_by_field) + "\n").encode("utf-8"),
        )
