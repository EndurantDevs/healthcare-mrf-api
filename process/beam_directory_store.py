# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite request cache and atomic checkpoints for one Beam Benefits capture."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import zlib
from datetime import UTC, datetime
from pathlib import Path

from process.beam_directory_contract import (
    ADAPTER_ID,
    SOURCE_ID,
    BeamDirectoryError,
    request_key,
    require,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory


def _atomic_file(path, raw, *, immutable=False):
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=".beam-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
            os.fchmod(output.fileno(), 0o640)
        if immutable:
            try:
                os.link(temporary, path)
            except FileExistsError:
                require(path.read_bytes() == raw, "beam_retained_evidence_changed")
        else:
            os.replace(temporary, path)
        parent_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def configured_root():
    """Return the dedicated directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "beam_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "beam_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise BeamDirectoryError("beam_artifact_root_invalid") from error


def _configure_sqlite(connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA busy_timeout=10000")
    connection.execute("PRAGMA cache_size=-32768")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS responses (
            request_key TEXT PRIMARY KEY,
            url TEXT NOT NULL,
            http_status INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            byte_count INTEGER NOT NULL,
            observed_at TEXT NOT NULL,
            body_zlib BLOB NOT NULL
        ) WITHOUT ROWID
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        ) WITHOUT ROWID
        """
    )
    connection.commit()


class BeamCaptureStore:
    """Source-wide acquisition lock, compressed response cache, and immutable capture outputs."""

    def __init__(self, root, root_run_id, *, universe_sha256, require_retained=False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "beam_capture_identity_invalid")
        require(type(universe_sha256) is str and len(universe_sha256) == 64, "beam_capture_identity_invalid")
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise BeamDirectoryError("beam_artifact_root_invalid") from error
        self.capture_id = hashlib.sha256(canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode()).hexdigest()
        self.path = self.root / self.capture_id
        self.universe_sha256 = universe_sha256
        self._expected_identity = canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "source_id": SOURCE_ID,
                "root_run_id": root_run_id,
                "capture_id": self.capture_id,
                "universe_sha256": universe_sha256,
            }
        ).encode()
        self._require_retained = require_retained
        self._db: sqlite3.Connection | None = None

    def acquire(self):
        """Acquire source-wide exclusive lock and open or initialize the capture store."""
        require(self._lock.try_acquire(blocking=False) is not None, "beam_source_capture_already_active")
        try:
            identity_path = self.path / "identity.json"
            if self._require_retained:
                require(
                    identity_path.is_file() and identity_path.read_bytes() == self._expected_identity,
                    "beam_retained_capture_required",
                )
            else:
                _atomic_file(identity_path, self._expected_identity, immutable=True)
            _directory(self.path)
            db_path = self.path / "capture.sqlite3"
            if self._require_retained:
                require(db_path.is_file(), "beam_retained_capture_required")
            self._db = sqlite3.connect(db_path)
            _configure_sqlite(self._db)
        except Exception:
            self.release()
            raise

    def release(self):
        """Close SQLite connection and release the source-wide acquisition lock."""
        if self._db is not None:
            self._db.close()
            self._db = None
        self._lock.release()

    def lookup(self, url):
        """Return verified cached (decoded, metadata) for an exact URL, or None."""
        require(self._db is not None, "beam_store_not_open")
        key = request_key(url)
        row = self._db.execute(
            "SELECT url, http_status, sha256, byte_count, observed_at, body_zlib FROM responses WHERE request_key = ?",
            (key,),
        ).fetchone()
        if row is None:
            return None
        stored_url, http_status, sha256, byte_count, observed_at, body_zlib = row
        require(stored_url == url, "beam_request_identity_mismatch")
        raw = zlib.decompress(body_zlib)
        require(len(raw) == byte_count and hashlib.sha256(raw).hexdigest() == sha256, "beam_response_digest_mismatch")
        decoded = strict_json(raw)
        return decoded, {
            "request_key": key,
            "url": stored_url,
            "http_status": http_status,
            "sha256": sha256,
            "byte_count": byte_count,
            "observed_at": observed_at,
        }

    def retain(self, raw, provenance):
        """Persist exact source bytes compressed in SQLite before advancing the planner."""
        require(self._db is not None, "beam_store_not_open")
        digest = hashlib.sha256(raw).hexdigest()
        require(
            digest == provenance["sha256"] and len(raw) == provenance["byte_count"], "beam_response_digest_mismatch"
        )
        key = request_key(provenance["url"])
        require(key == provenance["request_key"], "beam_request_identity_mismatch")
        compressed = zlib.compress(raw, level=1)
        with self._db:
            self._db.execute(
                """
                INSERT OR IGNORE INTO responses
                (request_key, url, http_status, sha256, byte_count, observed_at, body_zlib)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    provenance["url"],
                    provenance["http_status"],
                    digest,
                    len(raw),
                    provenance["observed_at"],
                    compressed,
                ),
            )

    def cached_request_count(self):
        """Return total retained responses in this capture root."""
        require(self._db is not None, "beam_store_not_open")
        return int(self._db.execute("SELECT COUNT(*) FROM responses").fetchone()[0])

    def write_normalized(self, family, resources):
        """Write one sorted normalized NDJSON family atomically and return its descriptor."""
        normalized_dir = _directory(self.path / "normalized")
        lines = bytearray()
        for resource in resources:
            lines.extend(canonical_json(resource).encode())
            lines.append(10)
        raw = bytes(lines)
        digest = hashlib.sha256(raw).hexdigest()
        filename = f"{family}-{digest}.ndjson"
        _atomic_file(normalized_dir / filename, raw, immutable=True)
        return {"filename": filename, "sha256": digest, "count": len(resources), "byte_count": len(raw)}

    def write_complete(self, manifest):
        """Record immutable completion manifest after all normalized outputs are fsynced."""
        _atomic_file(self.path / "complete.json", canonical_json(manifest).encode(), immutable=True)

    def load_complete(self):
        """Load the immutable completion manifest if this capture already finished."""
        path = self.path / "complete.json"
        return strict_json(path.read_bytes()) if path.exists() else None

    async def pause(self, boundary, cooldowns):
        """Persist source-wide rate-limit / retry boundary across worker restarts."""
        candidate = datetime.fromisoformat(boundary)
        require(candidate.tzinfo is not None, "beam_cooldown_invalid")
        path = self.root / "http-pause.json"
        if path.exists():
            previous = strict_json(path.read_bytes())
            candidate = max(candidate, datetime.fromisoformat(previous["not_before"]))
        _atomic_file(path, canonical_json({"not_before": candidate.isoformat(), "cooldowns": cooldowns}).encode())

    def pause_state(self):
        """Return active future pause boundary, if any."""
        path = self.root / "http-pause.json"
        if not path.exists():
            return None
        value = strict_json(path.read_bytes())
        boundary = datetime.fromisoformat(value["not_before"])
        require(boundary.tzinfo is not None, "beam_cooldown_invalid")
        return value if boundary > datetime.now(UTC) else None
