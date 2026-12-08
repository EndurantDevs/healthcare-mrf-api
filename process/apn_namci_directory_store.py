# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable SQLite checkpoint store and verified normalized M5 archive for APN (NAMCI)."""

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

from process.apn_namci_directory_contract import (
    ADAPTER_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    ApnNamciDirectoryError,
    NamciFormSpec,
    NamciProfile,
    NamciSearchRow,
    NamciSearchSlice,
    require,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS forms (
    kind TEXT PRIMARY KEY,
    form_json TEXT NOT NULL,
    html_sha256 TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slices (
    slice_key TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    status TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0,
    subdivided INTEGER NOT NULL DEFAULT 0,
    html_sha256 TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS discovered_records (
    kind TEXT NOT NULL,
    record_id TEXT NOT NULL,
    display_name TEXT NOT NULL,
    practice_name TEXT NOT NULL,
    locations_json TEXT NOT NULL,
    specialty TEXT NOT NULL,
    profile_path TEXT NOT NULL,
    PRIMARY KEY (kind, record_id)
);
CREATE TABLE IF NOT EXISTS profiles (
    kind TEXT NOT NULL,
    record_id TEXT NOT NULL,
    status TEXT NOT NULL,
    profile_json TEXT,
    html_sha256 TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (kind, record_id)
);
CREATE TABLE IF NOT EXISTS meta (
    meta_key TEXT PRIMARY KEY,
    meta_value TEXT NOT NULL
);
"""


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _atomic_write_bytes(file_path: Path, raw_bytes: bytes) -> None:
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".apn-namci-", dir=file_path.parent)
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
    """Return the dedicated APN NAMCI directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "apn_namci_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "apn_namci_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise ApnNamciDirectoryError("apn_namci_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class CompletedApnNamciCapture:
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
            "apn_namci_directory_manifest_invalid",
        )
        normalized_dir = self.path / "normalized"
        for family in RESOURCE_TYPES:
            yield from _iter_verified_family_file(normalized_dir, family, outputs_by_family[family])


def _iter_verified_family_file(normalized_dir: Path, family: str, meta_by_field: dict[str, Any]):
    expected_count = meta_by_field.get("count")
    expected_sha256 = meta_by_field.get("sha256")
    filename = meta_by_field.get("filename")
    require(
        type(expected_count) is int
        and expected_count >= 0
        and type(expected_sha256) is str
        and _SHA256_RE.fullmatch(expected_sha256) is not None
        and filename == f"{family}.ndjson.gz",
        "apn_namci_directory_manifest_invalid",
    )
    family_path = normalized_dir / filename
    require(family_path.is_file(), "apn_namci_directory_normalized_output_missing")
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
                "apn_namci_directory_normalized_output_invalid",
            )
            resource_id = resource_map["id"]
            require(previous_id is None or previous_id < resource_id, "apn_namci_directory_normalized_order_invalid")
            previous_id = resource_id
            emitted_count += 1
            yield resource_map
    require(
        emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
        "apn_namci_directory_normalized_output_changed",
    )


class ApnNamciCaptureStore:
    """Source-wide file lock, resumable SQLite capture checkpoint, and normalized manifest store."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(
            type(root_run_id) is str and 0 < len(root_run_id) <= 256,
            "apn_namci_directory_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise ApnNamciDirectoryError("apn_namci_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.db_path = self.path / "state.sqlite"
        self.normalized_dir = self.path / "normalized"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained
        self._conn: sqlite3.Connection | None = None

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock and open the SQLite checkpoint store."""
        require(self._lock.try_acquire(blocking=False) is not None, "apn_namci_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or self.db_path.is_file()
                require(has_retained, "apn_namci_directory_retained_capture_required")
            _directory(self.path)
            self._open_db()
            if self._require_retained and not self.complete_path.is_file():
                require(self.is_raw_complete(), "apn_namci_directory_retained_capture_required")
        except Exception:
            self.close()
            self._lock.release()
            raise

    def close(self) -> None:
        """Close the SQLite checkpoint connection if open."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def release_lock(self) -> None:
        """Close SQLite state and release the source-wide acquisition lock."""
        self.close()
        self._lock.release()

    def _open_db(self) -> None:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript(_SCHEMA_SQL)
        conn.commit()
        self._conn = conn

    def _db(self) -> sqlite3.Connection:
        require(self._conn is not None, "apn_namci_directory_store_closed")
        return self._conn

    def _get_meta(self, meta_key: str) -> str | None:
        cur = self._db().execute("SELECT meta_value FROM meta WHERE meta_key = ?", (meta_key,))
        fetched = cur.fetchone()
        return str(fetched[0]) if fetched is not None else None

    def _set_meta(self, meta_key: str, meta_value: str) -> None:
        self._db().execute(
            "INSERT INTO meta (meta_key, meta_value) VALUES (?, ?) "
            "ON CONFLICT(meta_key) DO UPDATE SET meta_value = excluded.meta_value",
            (meta_key, meta_value),
        )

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
            "apn_namci_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "apn_namci_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            require(
                (self.normalized_dir / f"{family}.ndjson.gz").is_file(), "apn_namci_directory_normalized_output_missing"
            )
        return manifest_by_field

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Commit the verified completion manifest atomically."""
        _atomic_write_bytes(self.complete_path, (canonical_json(manifest_by_field) + "\n").encode("utf-8"))

    def is_raw_complete(self) -> bool:
        """Return whether the raw discovery and profile sweep has completed and committed."""
        return self._get_meta("raw_complete") == "1"

    def compute_raw_sha256(self) -> str:
        """Compute a deterministic SHA-256 digest over all retained forms, slices, records, and profiles."""
        digest = hashlib.sha256()
        conn = self._db()
        for form_row in conn.execute("SELECT kind, html_sha256 FROM forms ORDER BY kind"):
            digest.update(f"form|{form_row[0]}|{form_row[1]}\n".encode("utf-8"))
        for slice_row in conn.execute(
            "SELECT slice_key, row_count, html_sha256 FROM slices WHERE status = 'done' ORDER BY slice_key"
        ):
            digest.update(f"slice|{slice_row[0]}|{slice_row[1]}|{slice_row[2]}\n".encode("utf-8"))
        for rec_row in conn.execute(
            "SELECT kind, record_id, display_name, practice_name, locations_json, specialty "
            "FROM discovered_records ORDER BY kind, record_id"
        ):
            digest.update((canonical_json(list(rec_row)) + "\n").encode("utf-8"))
        for prof_row in conn.execute(
            "SELECT kind, record_id, status, profile_json, html_sha256 FROM profiles ORDER BY kind, record_id"
        ):
            digest.update((canonical_json(list(prof_row)) + "\n").encode("utf-8"))
        return digest.hexdigest()

    def mark_raw_complete(self, *, origin_requests: int) -> dict[str, Any]:
        """Seal the retained raw SQLite capture with its verified SHA-256 receipt."""
        raw_sha256 = self.compute_raw_sha256()
        prior_requests = int(self._get_meta("origin_requests") or "0")
        total_requests = prior_requests + origin_requests
        receipt_by_field = {
            "raw_sha256": raw_sha256,
            "origin_requests": total_requests,
            "captured_at": _utc_now(),
        }
        self._set_meta("origin_requests", str(total_requests))
        self._set_meta("raw_sha256", raw_sha256)
        self._set_meta("raw_receipt_json", canonical_json(receipt_by_field))
        self._set_meta("raw_complete", "1")
        self._db().commit()
        return receipt_by_field

    def verify_retained_raw_receipt(self) -> dict[str, Any]:
        """Verify the retained SQLite raw capture digest before zero-fetch replay."""
        raw_receipt_text = self._get_meta("raw_receipt_json")
        require(bool(raw_receipt_text), "apn_namci_directory_raw_receipt_invalid")
        receipt_by_field = strict_json(raw_receipt_text)
        expected_sha256 = receipt_by_field.get("raw_sha256") if type(receipt_by_field) is dict else None
        require(
            type(expected_sha256) is str and _SHA256_RE.fullmatch(expected_sha256) is not None,
            "apn_namci_directory_raw_receipt_invalid",
        )
        require(self.compute_raw_sha256() == expected_sha256, "apn_namci_directory_raw_digest_mismatch")
        return receipt_by_field

    def record_origin_requests(self, delta: int) -> None:
        """Persist cumulative origin request counts across resumable runs."""
        if delta <= 0:
            return
        prior = int(self._get_meta("origin_requests") or "0")
        self._set_meta("origin_requests", str(prior + delta))
        self._db().commit()

    def read_form(self, kind: str) -> NamciFormSpec | None:
        """Return a previously checkpointed search form spec if present."""
        fetched = self._db().execute("SELECT form_json FROM forms WHERE kind = ?", (kind,)).fetchone()
        if fetched is None:
            return None
        return NamciFormSpec.from_dict(json.loads(fetched[0]))

    def write_form(self, form_spec: NamciFormSpec, html_sha256: str) -> None:
        """Persist a parsed search form spec to SQLite."""
        self._db().execute(
            "INSERT INTO forms (kind, form_json, html_sha256, fetched_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(kind) DO UPDATE SET form_json = excluded.form_json, "
            "html_sha256 = excluded.html_sha256, fetched_at = excluded.fetched_at",
            (form_spec.kind, canonical_json(form_spec.to_dict()), html_sha256, _utc_now()),
        )
        self._db().commit()

    def enqueue_slices(self, slices: tuple[NamciSearchSlice, ...]) -> int:
        """Insert pending search slices idempotently without disturbing completed slices."""
        if not slices:
            return 0
        now_iso = _utc_now()
        conn = self._db()
        before = conn.total_changes
        conn.executemany(
            "INSERT OR IGNORE INTO slices (slice_key, kind, spec_json, status, row_count, subdivided, updated_at) "
            "VALUES (?, ?, ?, 'pending', 0, 0, ?)",
            [(sl.slice_key, sl.kind, canonical_json(sl.to_dict()), now_iso) for sl in slices],
        )
        conn.commit()
        return conn.total_changes - before

    def pending_slices(self) -> list[NamciSearchSlice]:
        """Return all pending search slices in deterministic order."""
        fetched = (
            self._db().execute("SELECT spec_json FROM slices WHERE status = 'pending' ORDER BY slice_key").fetchall()
        )
        return [NamciSearchSlice.from_dict(json.loads(entry[0])) for entry in fetched]

    def commit_slice_outcome(
        self,
        search_slice: NamciSearchSlice,
        discovered_rows: tuple[NamciSearchRow, ...],
        html_sha256: str,
        *,
        child_slices: tuple[NamciSearchSlice, ...] = (),
    ) -> None:
        """Atomically persist discovered records, mark the slice done, and enqueue subdivisions."""
        now_iso = _utc_now()
        conn = self._db()
        conn.executemany(
            "INSERT INTO discovered_records "
            "(kind, record_id, display_name, practice_name, locations_json, specialty, profile_path) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(kind, record_id) DO UPDATE SET "
            "display_name = CASE WHEN discovered_records.display_name = '' THEN excluded.display_name ELSE discovered_records.display_name END, "
            "practice_name = CASE WHEN discovered_records.practice_name = '' THEN excluded.practice_name ELSE discovered_records.practice_name END, "
            "profile_path = CASE WHEN discovered_records.profile_path = '' THEN excluded.profile_path ELSE discovered_records.profile_path END",
            [
                (
                    entry.kind,
                    entry.record_id,
                    entry.display_name,
                    entry.practice_name,
                    canonical_json(list(entry.locations)),
                    entry.specialty,
                    entry.profile_path,
                )
                for entry in discovered_rows
            ],
        )
        if child_slices:
            conn.executemany(
                "INSERT OR IGNORE INTO slices (slice_key, kind, spec_json, status, row_count, subdivided, updated_at) "
                "VALUES (?, ?, ?, 'pending', 0, 0, ?)",
                [(child.slice_key, child.kind, canonical_json(child.to_dict()), now_iso) for child in child_slices],
            )
        conn.execute(
            "UPDATE slices SET status = 'done', row_count = ?, subdivided = ?, html_sha256 = ?, updated_at = ? "
            "WHERE slice_key = ?",
            (len(discovered_rows), int(bool(child_slices)), html_sha256, now_iso, search_slice.slice_key),
        )
        conn.commit()

    def pending_profile_targets(self) -> list[tuple[str, str, str]]:
        """Return (kind, record_id, profile_path) for discovered records not yet fetched."""
        fetched = (
            self._db()
            .execute(
                "SELECT d.kind, d.record_id, d.profile_path "
                "FROM discovered_records d "
                "LEFT JOIN profiles p ON p.kind = d.kind AND p.record_id = d.record_id "
                "WHERE p.record_id IS NULL AND d.profile_path != '' "
                "ORDER BY d.kind, d.record_id"
            )
            .fetchall()
        )
        return [(str(entry[0]), str(entry[1]), str(entry[2])) for entry in fetched]

    def commit_profiles(self, profile_batch: list[tuple[NamciProfile, str]]) -> None:
        """Atomically persist a batch of fetched provider or facility profiles."""
        if not profile_batch:
            return
        now_iso = _utc_now()
        conn = self._db()
        conn.executemany(
            "INSERT INTO profiles (kind, record_id, status, profile_json, html_sha256, updated_at) "
            "VALUES (?, ?, 'done', ?, ?, ?) "
            "ON CONFLICT(kind, record_id) DO UPDATE SET "
            "status = 'done', profile_json = excluded.profile_json, "
            "html_sha256 = excluded.html_sha256, updated_at = excluded.updated_at",
            [
                (profile.kind, profile.record_id, canonical_json(profile.to_dict()), html_sha256, now_iso)
                for profile, html_sha256 in profile_batch
            ],
        )
        conn.commit()

    def read_all_discovered(self) -> list[NamciSearchRow]:
        """Return all discovered provider and facility rows in deterministic order."""
        fetched = (
            self._db()
            .execute(
                "SELECT kind, record_id, display_name, practice_name, locations_json, specialty, profile_path "
                "FROM discovered_records ORDER BY kind, record_id"
            )
            .fetchall()
        )
        return [
            NamciSearchRow(
                kind=str(entry[0]),
                record_id=str(entry[1]),
                display_name=str(entry[2]),
                practice_name=str(entry[3]),
                locations=tuple(json.loads(entry[4])),
                specialty=str(entry[5]),
                profile_path=str(entry[6]),
            )
            for entry in fetched
        ]

    def read_all_profiles(self) -> dict[tuple[str, str], NamciProfile]:
        """Return all persisted profile pages keyed by (kind, record_id)."""
        fetched = (
            self._db()
            .execute(
                "SELECT kind, record_id, profile_json FROM profiles WHERE status = 'done' ORDER BY kind, record_id"
            )
            .fetchall()
        )
        return {(str(entry[0]), str(entry[1])): NamciProfile.from_dict(json.loads(entry[2])) for entry in fetched}

    def discovery_telemetry(self) -> dict[str, int]:
        """Return bounded slice, provider, and facility discovery counts for completion proofs."""
        conn = self._db()
        slices_done = int(conn.execute("SELECT COUNT(*) FROM slices WHERE status = 'done'").fetchone()[0])
        slices_subdivided = int(conn.execute("SELECT COUNT(*) FROM slices WHERE subdivided = 1").fetchone()[0])
        provider_count = int(
            conn.execute("SELECT COUNT(*) FROM discovered_records WHERE kind = 'provider'").fetchone()[0]
        )
        facility_count = int(
            conn.execute("SELECT COUNT(*) FROM discovered_records WHERE kind = 'facility'").fetchone()[0]
        )
        profiles_done = int(conn.execute("SELECT COUNT(*) FROM profiles WHERE status = 'done'").fetchone()[0])
        return {
            "slices_completed": slices_done,
            "slices_subdivided": slices_subdivided,
            "discovered_providers": provider_count,
            "discovered_facilities": facility_count,
            "profiles_fetched": profiles_done,
        }
