# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite HTML cache and atomic checkpoints for one Principal Dental capture."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import zlib
from datetime import UTC, datetime
from pathlib import Path

from process.principal_directory_contract import (
    ADAPTER_ID,
    SOURCE_ID,
    PrincipalDirectoryError,
    decode_html_bytes,
    request_key,
    require,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory


def _atomic_file(path: Path, raw_bytes: bytes, *, immutable: bool = False) -> None:
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=".principal-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(raw_bytes)
            output.flush()
            os.fsync(output.fileno())
            os.fchmod(output.fileno(), 0o640)
        if immutable:
            try:
                os.link(temporary, path)
            except FileExistsError:
                require(path.read_bytes() == raw_bytes, "principal_retained_evidence_changed")
        else:
            os.replace(temporary, path)
        parent_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "principal_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "principal_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise PrincipalDirectoryError("principal_artifact_root_invalid") from error


def _configure_sqlite(connection: sqlite3.Connection) -> None:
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


class PrincipalCaptureStore:
    """Source-wide acquisition lock, compressed HTML cache, and immutable capture outputs."""

    def __init__(self, root: Path | str, root_run_id: str, *, universe_sha256: str, require_retained: bool = False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "principal_capture_identity_invalid")
        require(type(universe_sha256) is str and len(universe_sha256) == 64, "principal_capture_identity_invalid")
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise PrincipalDirectoryError("principal_artifact_root_invalid") from error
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
        ).encode("utf-8")
        self._require_retained = require_retained
        self._db: sqlite3.Connection | None = None

    def acquire(self) -> None:
        """Acquire source-wide exclusive lock and open or initialize the capture store."""
        require(self._lock.try_acquire(blocking=False) is not None, "principal_source_capture_already_active")
        try:
            identity_path = self.path / "identity.json"
            if self._require_retained:
                require(
                    identity_path.is_file() and identity_path.read_bytes() == self._expected_identity,
                    "principal_retained_capture_required",
                )
            else:
                _atomic_file(identity_path, self._expected_identity, immutable=True)
            _directory(self.path)
            db_path = self.path / "capture.sqlite3"
            if self._require_retained:
                require(db_path.is_file(), "principal_retained_capture_required")
            self._db = sqlite3.connect(db_path)
            _configure_sqlite(self._db)
        except Exception:
            self.release()
            raise

    def release(self) -> None:
        """Close SQLite connection and release the source-wide acquisition lock."""
        if self._db is not None:
            self._db.close()
            self._db = None
        self._lock.release()

    def lookup(self, signature: str) -> tuple[str, dict] | None:
        """Return verified cached (html_text, metadata_by_field) for an exact signature, or None."""
        require(self._db is not None, "principal_store_not_open")
        key = request_key(signature)
        fetched = self._db.execute(
            "SELECT url, http_status, sha256, byte_count, observed_at, body_zlib FROM responses WHERE request_key = ?",
            (key,),
        ).fetchone()
        if fetched is None:
            return None
        stored_url, http_status, sha256, byte_count, observed_at, body_zlib = fetched
        require(stored_url == signature, "principal_request_identity_mismatch")
        raw_bytes = zlib.decompress(body_zlib)
        require(
            len(raw_bytes) == byte_count and hashlib.sha256(raw_bytes).hexdigest() == sha256,
            "principal_response_digest_mismatch",
        )
        return decode_html_bytes(raw_bytes), {
            "request_key": key,
            "url": stored_url,
            "http_status": http_status,
            "sha256": sha256,
            "byte_count": byte_count,
            "observed_at": observed_at,
        }

    def retain(self, raw_bytes: bytes, provenance_by_field: dict) -> None:
        """Persist exact source bytes compressed in SQLite before advancing the planner."""
        require(self._db is not None, "principal_store_not_open")
        digest = hashlib.sha256(raw_bytes).hexdigest()
        require(
            digest == provenance_by_field["sha256"] and len(raw_bytes) == provenance_by_field["byte_count"],
            "principal_response_digest_mismatch",
        )
        key = request_key(provenance_by_field["url"])
        require(key == provenance_by_field["request_key"], "principal_request_identity_mismatch")
        compressed = zlib.compress(raw_bytes, level=1)
        with self._db:
            self._db.execute(
                """
                INSERT OR IGNORE INTO responses
                (request_key, url, http_status, sha256, byte_count, observed_at, body_zlib)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    provenance_by_field["url"],
                    provenance_by_field["http_status"],
                    digest,
                    len(raw_bytes),
                    provenance_by_field["observed_at"],
                    compressed,
                ),
            )

    def cached_request_count(self) -> int:
        """Return total retained responses in this capture root."""
        require(self._db is not None, "principal_store_not_open")
        return int(self._db.execute("SELECT COUNT(*) FROM responses").fetchone()[0])

    def write_normalized(self, family: str, resources) -> dict:
        """Write one sorted normalized NDJSON family atomically and return its descriptor."""
        normalized_dir = _directory(self.path / "normalized")
        lines = bytearray()
        count = 0
        for resource in resources:
            lines.extend(canonical_json(resource).encode("utf-8"))
            lines.append(10)
            count += 1
        raw_bytes = bytes(lines)
        digest = hashlib.sha256(raw_bytes).hexdigest()
        filename = f"{family}-{digest}.ndjson"
        _atomic_file(normalized_dir / filename, raw_bytes, immutable=True)
        return {"filename": filename, "sha256": digest, "count": count, "byte_count": len(raw_bytes)}

    def write_complete(self, manifest_by_field: dict) -> None:
        """Record immutable completion manifest after all normalized outputs are fsynced."""
        _atomic_file(self.path / "complete.json", canonical_json(manifest_by_field).encode("utf-8"), immutable=True)

    def load_complete(self) -> dict | None:
        """Load the immutable completion manifest if this capture already finished."""
        path = self.path / "complete.json"
        return strict_json(path.read_bytes()) if path.exists() else None

    async def pause(self, boundary: str, cooldowns) -> None:
        """Persist source-wide rate-limit / retry boundary across worker restarts."""
        candidate = datetime.fromisoformat(boundary)
        require(candidate.tzinfo is not None, "principal_cooldown_invalid")
        path = self.root / "http-pause.json"
        if path.exists():
            previous = strict_json(path.read_bytes())
            candidate = max(candidate, datetime.fromisoformat(previous["not_before"]))
        _atomic_file(
            path,
            canonical_json({"not_before": candidate.isoformat(), "cooldowns": cooldowns}).encode("utf-8"),
        )

    def pause_state(self) -> dict | None:
        """Return active future pause boundary, if any."""
        path = self.root / "http-pause.json"
        if not path.exists():
            return None
        state_by_field = strict_json(path.read_bytes())
        boundary = datetime.fromisoformat(state_by_field["not_before"])
        require(boundary.tzinfo is not None, "principal_cooldown_invalid")
        return state_by_field if boundary > datetime.now(UTC) else None
