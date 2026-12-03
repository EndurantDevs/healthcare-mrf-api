# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite request cache and atomic outputs for United Concordia Dental capture."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import zlib
from datetime import UTC, datetime
from pathlib import Path

from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.united_concordia_dental_directory_contract import (
    ADAPTER_ID,
    SOURCE_ID,
    CountyPageQuery,
    UnitedConcordiaDirectoryError,
    counties_request_key,
    require,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory


def _atomic_file(path: Path, raw: bytes, *, immutable: bool = False):
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=".ucci-", dir=path.parent)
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
                require(path.read_bytes() == raw, "ucci_dental_retained_evidence_changed")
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
    require(bool(configured), "ucci_dental_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "ucci_dental_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise UnitedConcordiaDirectoryError("ucci_dental_artifact_root_invalid") from error


def _configure_sqlite(connection: sqlite3.Connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA busy_timeout=10000")
    connection.execute("PRAGMA cache_size=-32768")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS responses (
            request_key TEXT PRIMARY KEY,
            request_kind TEXT NOT NULL,
            network_key TEXT NOT NULL,
            state TEXT NOT NULL,
            county TEXT NOT NULL,
            first_row INTEGER NOT NULL,
            last_row INTEGER NOT NULL,
            http_status INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            byte_count INTEGER NOT NULL,
            observed_at TEXT NOT NULL,
            body_zlib BLOB NOT NULL
        ) WITHOUT ROWID
        """
    )
    connection.commit()


_COMMIT_BATCH_SIZE = 32


class UnitedConcordiaCaptureStore:
    """Source-wide acquisition lock, compressed response cache, and immutable outputs."""

    def __init__(self, root, root_run_id: str, *, universe_sha256: str, require_retained: bool = False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "ucci_dental_capture_identity_invalid")
        require(type(universe_sha256) is str and len(universe_sha256) == 64, "ucci_dental_capture_identity_invalid")
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise UnitedConcordiaDirectoryError("ucci_dental_artifact_root_invalid") from error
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
        self._pending_writes = 0

    def acquire(self):
        """Acquire source-wide exclusive lock and open or initialize capture storage."""
        require(self._lock.try_acquire(blocking=False) is not None, "ucci_dental_capture_already_active")
        try:
            identity_path = self.path / "identity.json"
            if self._require_retained:
                require(
                    identity_path.is_file() and identity_path.read_bytes() == self._expected_identity,
                    "ucci_dental_retained_capture_required",
                )
            else:
                _atomic_file(identity_path, self._expected_identity, immutable=True)
            _directory(self.path)
            db_path = self.path / "capture.sqlite3"
            if self._require_retained:
                require(db_path.is_file(), "ucci_dental_retained_capture_required")
            self._db = sqlite3.connect(db_path)
            _configure_sqlite(self._db)
        except Exception:
            self.release()
            raise

    def flush(self):
        """Commit any buffered retained SQLite responses."""
        if self._db is not None and self._pending_writes > 0:
            self._db.commit()
            self._pending_writes = 0

    def release(self):
        """Flush pending writes, close SQLite connection, and release the acquisition lock."""
        try:
            if self._db is not None:
                try:
                    self.flush()
                finally:
                    self._db.close()
                    self._db = None
        finally:
            self._lock.release()

    def _lookup_row(self, key: str, expected_tuple: tuple):
        require(self._db is not None, "ucci_dental_store_not_open")
        row = self._db.execute(
            """
            SELECT request_kind, network_key, state, county, first_row, last_row,
                   http_status, sha256, byte_count, observed_at, body_zlib
            FROM responses WHERE request_key = ?
            """,
            (key,),
        ).fetchone()
        if row is None:
            return None
        kind, net_key, st, cnty, first_r, last_r, status, sha256, byte_count, observed_at, body_zlib = row
        require((kind, net_key, st, cnty, first_r, last_r) == expected_tuple, "ucci_dental_request_identity_mismatch")
        raw = zlib.decompress(body_zlib)
        require(len(raw) == byte_count and hashlib.sha256(raw).hexdigest() == sha256, "ucci_dental_digest_mismatch")
        return strict_json(raw), {
            "request_key": key,
            "http_status": status,
            "sha256": sha256,
            "byte_count": byte_count,
            "observed_at": observed_at,
        }

    def lookup_counties(self, state: str):
        """Return verified cached (decoded, metadata) for a state's counties, or None."""
        return self._lookup_row(counties_request_key(state), ("counties", "", state, "", 0, 0))

    def lookup_page(self, query: CountyPageQuery):
        """Return verified cached (decoded, metadata) for an exact county page, or None."""
        return self._lookup_row(
            query.key(),
            ("results", query.network_key, query.state, query.county, query.first, query.last),
        )

    def delete_county_slice(self, network_key: str, state: str, county: str):
        """Remove cached result pages for an inconsistent county slice before retry."""
        require(self._db is not None, "ucci_dental_store_not_open")
        self._db.execute(
            """
            DELETE FROM responses
            WHERE request_kind = 'results' AND network_key = ? AND state = ? AND county = ?
            """,
            (network_key, state, county),
        )
        self._db.commit()
        self._pending_writes = 0

    def retain(self, raw: bytes, provenance: dict, *, commit: bool = True):
        """Persist exact raw JSON bytes compressed in SQLite before advancing capture."""
        require(self._db is not None, "ucci_dental_store_not_open")
        digest = hashlib.sha256(raw).hexdigest()
        require(
            digest == provenance["sha256"] and len(raw) == provenance["byte_count"],
            "ucci_dental_digest_mismatch",
        )
        compressed = zlib.compress(raw, level=1)
        self._db.execute(
            """
            INSERT OR IGNORE INTO responses
            (request_key, request_kind, network_key, state, county, first_row, last_row,
             http_status, sha256, byte_count, observed_at, body_zlib)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                provenance["request_key"],
                provenance["request_kind"],
                provenance["network_key"],
                provenance["state"],
                provenance["county"],
                provenance["first_row"],
                provenance["last_row"],
                provenance["http_status"],
                digest,
                len(raw),
                provenance["observed_at"],
                compressed,
            ),
        )
        self._pending_writes += 1
        if commit or self._pending_writes >= _COMMIT_BATCH_SIZE:
            self.flush()

    def write_normalized_stream(self, family: str, resources) -> dict:
        """Stream sorted normalized FHIR resources directly to an immutable NDJSON file."""
        normalized_dir = _directory(self.path / "normalized")
        digest = hashlib.sha256()
        count = 0
        byte_count = 0
        fd, temporary = tempfile.mkstemp(prefix=f".ucci-{family}-", dir=normalized_dir)
        try:
            with os.fdopen(fd, "wb") as output:
                for resource in resources:
                    line = canonical_json(resource).encode() + b"\n"
                    output.write(line)
                    digest.update(line)
                    count += 1
                    byte_count += len(line)
                output.flush()
                os.fsync(output.fileno())
                os.fchmod(output.fileno(), 0o640)
            hex_digest = digest.hexdigest()
            filename = f"{family}-{hex_digest}.ndjson"
            output_path = normalized_dir / filename
            try:
                os.link(temporary, output_path)
            except FileExistsError:
                require(
                    hashlib.sha256(output_path.read_bytes()).hexdigest() == hex_digest,
                    "ucci_dental_retained_evidence_changed",
                )
            parent_fd = os.open(normalized_dir, os.O_RDONLY)
            try:
                os.fsync(parent_fd)
            finally:
                os.close(parent_fd)
        finally:
            Path(temporary).unlink(missing_ok=True)
        return {"filename": filename, "sha256": hex_digest, "count": count, "byte_count": byte_count}

    def write_complete(self, manifest: dict):
        """Record immutable completion manifest after all normalized outputs are fsynced."""
        self.flush()
        _atomic_file(self.path / "complete.json", canonical_json(manifest).encode(), immutable=True)

    def load_complete(self):
        """Load the immutable completion manifest if this capture already finished."""
        path = self.path / "complete.json"
        return strict_json(path.read_bytes()) if path.exists() else None

    async def pause(self, boundary: str, cooldowns):
        """Persist source-wide rate-limit boundary across worker restarts."""
        self.flush()
        candidate = datetime.fromisoformat(boundary)
        require(candidate.tzinfo is not None, "ucci_dental_cooldown_invalid")
        path = self.root / "http-pause.json"
        if path.exists():
            previous = strict_json(path.read_bytes())
            candidate = max(candidate, datetime.fromisoformat(previous["not_before"]))
        _atomic_file(path, canonical_json({"not_before": candidate.isoformat(), "cooldowns": cooldowns}).encode())

    def pause_state(self):
        """Return stored pause boundary and proxy cooldowns while active or carrying cooldowns."""
        path = self.root / "http-pause.json"
        if not path.exists():
            return None
        value = strict_json(path.read_bytes())
        boundary = datetime.fromisoformat(value["not_before"])
        require(boundary.tzinfo is not None, "ucci_dental_cooldown_invalid")
        if boundary > datetime.now(UTC) or value.get("cooldowns"):
            return value
        return None
