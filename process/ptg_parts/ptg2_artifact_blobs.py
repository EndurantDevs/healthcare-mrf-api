# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL-owned PTG2 binary artifact storage.

PostgreSQL is the durable and serving source for these bytes. Files are only
transient publish inputs unless local retention is explicitly enabled.
"""

from __future__ import annotations

import datetime
import json
import os
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from sqlalchemy import text

from db.connection import db
from process.ptg_parts.artifacts import resolve_ptg2_artifact_dir, sha256_file
from process.ptg_parts.canonical import semantic_hash
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_artifact_blob_stream import (
    _row_mapping,
    stream_artifact_chunks,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_v4_stale_metadata_fence import (
    lock_writable_snapshot,
)

PTG2_ARTIFACT_DB_URI_PREFIX = "db://ptg2_artifact/"
PTG2_ARTIFACT_DB_STORE_ENV = "HLTHPRT_PTG2_ARTIFACT_DB_STORE"
PTG2_ARTIFACT_DB_RETAIN_LOCAL_CACHE_ENV = "HLTHPRT_PTG2_ARTIFACT_DB_RETAIN_LOCAL_CACHE"
PTG2_ARTIFACT_DB_COMPRESSION_LEVEL_ENV = "HLTHPRT_PTG2_ARTIFACT_DB_COMPRESSION_LEVEL"
PTG2_ARTIFACT_DB_CACHE_DIR_ENV = "HLTHPRT_PTG2_ARTIFACT_DB_CACHE_DIR"
_DEFAULT_CHUNK_BYTES = 8 * 1024 * 1024


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC).replace(tzinfo=None)


def _is_env_flag_enabled(name: str, default: bool) -> bool:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    return str(raw_value).strip().lower() not in {"0", "false", "no", "off"}


def is_artifact_db_store_enabled() -> bool:
    """Return whether PTG2 artifacts should be persisted as PostgreSQL blobs."""
    return _is_env_flag_enabled(PTG2_ARTIFACT_DB_STORE_ENV, True)


ptg2_artifact_db_store_enabled = is_artifact_db_store_enabled


def should_retain_artifact_cache() -> bool:
    """Return whether PostgreSQL-backed artifacts retain a local file cache."""
    return _is_env_flag_enabled(
        PTG2_ARTIFACT_DB_RETAIN_LOCAL_CACHE_ENV,
        False,
    )


ptg2_artifact_db_retain_local_cache = should_retain_artifact_cache


def _artifact_db_chunk_bytes(chunk_bytes: int | None = None) -> int:
    target_bytes = _DEFAULT_CHUNK_BYTES if chunk_bytes is None else chunk_bytes
    if isinstance(target_bytes, bool) or not isinstance(target_bytes, int):
        return _DEFAULT_CHUNK_BYTES
    return max(target_bytes, 1024 * 1024)


def _artifact_db_compression_level() -> int:
    try:
        return min(max(int(os.getenv(PTG2_ARTIFACT_DB_COMPRESSION_LEVEL_ENV, "6")), 0), 9)
    except ValueError:
        return 6


def ptg2_db_artifact_uri(artifact_id: str) -> str:
    """Return the database storage URI for an artifact identifier."""
    return f"{PTG2_ARTIFACT_DB_URI_PREFIX}{artifact_id}"


def ptg2_artifact_id_from_uri(uri: str) -> str | None:
    """Extract a valid artifact identifier from a PTG2 database URI."""
    text_value = str(uri or "").strip()
    if not text_value.startswith(PTG2_ARTIFACT_DB_URI_PREFIX):
        return None
    artifact_id = text_value[len(PTG2_ARTIFACT_DB_URI_PREFIX) :].strip()
    if not artifact_id or "/" in artifact_id or ".." in artifact_id:
        return None
    return artifact_id


ptg2_artifact_id_from_db_uri = ptg2_artifact_id_from_uri


async def delete_ptg2_artifacts_for_snapshot(
    snapshot_id: str,
    *,
    schema_name: str | None = None,
    import_run_id: str | None = None,
) -> None:
    """Delete PostgreSQL-owned artifacts for one unpublished snapshot."""

    snapshot_id = str(snapshot_id or "").strip()
    if not snapshot_id:
        return
    schema = resolve_ptg2_schema(schema_name)
    qualified_chunks = f"{_quote_ident(schema)}.ptg2_artifact_blob_chunk"
    qualified_manifest = f"{_quote_ident(schema)}.ptg2_artifact_manifest"
    async with db.transaction() as session:
        await lock_writable_snapshot(
            session,
            db,
            schema_name=schema,
            snapshot_id=snapshot_id,
            internal_run_id=import_run_id,
        )
        await session.execute(
            text(
                f"""
                DELETE FROM {qualified_chunks}
                 WHERE artifact_id IN (
                    SELECT artifact_id
                      FROM {qualified_manifest}
                     WHERE snapshot_id = :snapshot_id
                 )
                """
            ),
            {"snapshot_id": snapshot_id},
        )
        await session.execute(
            text(f"DELETE FROM {qualified_manifest} WHERE snapshot_id = :snapshot_id"),
            {"snapshot_id": snapshot_id},
        )


def _artifact_id_for(
    *,
    snapshot_id: str | None,
    artifact_kind: str,
    name: str,
    sha256: str,
    byte_count: int,
) -> str:
    return semantic_hash(
        {
            "kind": artifact_kind,
            "name": name,
            "snapshot_id": snapshot_id,
            "sha256": sha256,
            "byte_count": int(byte_count),
        },
        domain="ptg2_artifact_blob",
    )[:32]


def _json_param(value: Mapping[str, Any]) -> str:
    return json.dumps(dict(value), sort_keys=True, default=str, separators=(",", ":"))


@dataclass(frozen=True)
class _ArtifactUpload:
    path: Path
    sha256: str
    byte_count: int
    artifact_id: str
    chunk_size: int
    compression_level: int
    compression: str
    storage_uri: str
    schema: str
    qualified_chunks: str
    qualified_manifest: str
    metadata_map: dict[str, Any]


def _artifact_upload_input(
    path: str | Path,
    metadata: Mapping[str, Any] | None,
    name: str | None,
    artifact_kind: str,
) -> tuple[Path, dict[str, Any], str | None, int | None]:
    artifact_path = Path(path)
    artifact_entry_map = dict(metadata or {})
    artifact_entry_map.setdefault("name", name or artifact_kind)
    artifact_entry_map.setdefault("path", str(artifact_path))
    if not artifact_path.exists() or artifact_path.stat().st_size <= 0:
        return artifact_path, artifact_entry_map, None, None
    artifact_sha, byte_count = sha256_file(artifact_path)
    expected_sha = str(artifact_entry_map.get("sha256") or artifact_sha)
    expected_byte_count = int(artifact_entry_map.get("byte_count") or byte_count)
    if expected_sha != artifact_sha:
        raise ValueError(f"artifact checksum changed before PostgreSQL upload: {artifact_path}")
    if expected_byte_count != byte_count:
        raise ValueError(f"artifact byte_count changed before PostgreSQL upload: {artifact_path}")
    return artifact_path, artifact_entry_map, artifact_sha, byte_count


def _prepare_artifact_upload(
    artifact_path: Path,
    artifact_entry_map: dict[str, Any],
    *,
    snapshot_id: str | None,
    artifact_kind: str,
    name: str | None,
    schema_name: str | None,
    artifact_sha: str,
    byte_count: int,
) -> _ArtifactUpload:
    schema = resolve_ptg2_schema(schema_name)
    artifact_name = str(artifact_entry_map.get("name") or name or artifact_kind)
    artifact_id = _artifact_id_for(
        snapshot_id=snapshot_id,
        artifact_kind=artifact_kind,
        name=artifact_name,
        sha256=artifact_sha,
        byte_count=byte_count,
    )
    requested_chunk_bytes = artifact_entry_map.get("chunk_bytes")
    chunk_size = (
        _artifact_db_chunk_bytes() if requested_chunk_bytes is None else max(int(requested_chunk_bytes), 1024 * 1024)
    )
    compression_level = _artifact_db_compression_level()
    compression = "zlib" if compression_level > 0 else "none"
    storage_uri = ptg2_db_artifact_uri(artifact_id)
    metadata_map = {
        **artifact_entry_map,
        "storage": "postgresql_chunks_v1",
        "storage_uri": storage_uri,
        "chunk_bytes": chunk_size,
        "compression": compression,
        "compression_level": compression_level,
    }
    return _ArtifactUpload(
        artifact_path,
        artifact_sha,
        byte_count,
        artifact_id,
        chunk_size,
        compression_level,
        compression,
        storage_uri,
        schema,
        f"{_quote_ident(schema)}.ptg2_artifact_blob_chunk",
        f"{_quote_ident(schema)}.ptg2_artifact_manifest",
        metadata_map,
    )


async def _replace_artifact_chunks(session: Any, upload: _ArtifactUpload) -> None:
    await session.execute(
        text(f"DELETE FROM {upload.qualified_chunks} WHERE artifact_id = :artifact_id"),
        {"artifact_id": upload.artifact_id},
    )
    chunk_no = 0
    with upload.path.open("rb") as artifact_file:
        for raw_chunk in iter(lambda: artifact_file.read(upload.chunk_size), b""):
            stored_chunk_bytes = (
                zlib.compress(raw_chunk, upload.compression_level) if upload.compression == "zlib" else raw_chunk
            )
            await session.execute(
                text(
                    f"""
                    INSERT INTO {upload.qualified_chunks}
                        (artifact_id, chunk_no, compression, payload, raw_byte_count, byte_count, created_at)
                    VALUES
                        (:artifact_id, :chunk_no, :compression, :payload, :raw_byte_count, :byte_count, :created_at)
                    """
                ),
                {
                    "artifact_id": upload.artifact_id,
                    "chunk_no": chunk_no,
                    "compression": upload.compression,
                    "payload": stored_chunk_bytes,
                    "raw_byte_count": len(raw_chunk),
                    "byte_count": len(stored_chunk_bytes),
                    "created_at": _utcnow(),
                },
            )
            chunk_no += 1


async def _upsert_artifact_manifest(
    session: Any,
    upload: _ArtifactUpload,
    *,
    snapshot_id: str | None,
    import_run_id: str | None,
    artifact_kind: str,
) -> None:
    await session.execute(
        text(
            f"""
            INSERT INTO {upload.qualified_manifest}
                (artifact_id, snapshot_id, import_run_id, artifact_kind, storage_uri, sha256, byte_count, payload, created_at)
            VALUES
                (:artifact_id, :snapshot_id, :import_run_id, :artifact_kind, :storage_uri, :sha256, :byte_count,
                 CAST(:payload AS json), :created_at)
            ON CONFLICT (artifact_id) DO UPDATE SET
                snapshot_id = EXCLUDED.snapshot_id,
                import_run_id = EXCLUDED.import_run_id,
                artifact_kind = EXCLUDED.artifact_kind,
                storage_uri = EXCLUDED.storage_uri,
                sha256 = EXCLUDED.sha256,
                byte_count = EXCLUDED.byte_count,
                payload = EXCLUDED.payload,
                created_at = EXCLUDED.created_at
            """
        ),
        {
            "artifact_id": upload.artifact_id,
            "snapshot_id": snapshot_id,
            "import_run_id": import_run_id,
            "artifact_kind": artifact_kind,
            "storage_uri": upload.storage_uri,
            "sha256": upload.sha256,
            "byte_count": upload.byte_count,
            "payload": _json_param(upload.metadata_map),
            "created_at": _utcnow(),
        },
    )


async def _persist_artifact_upload(
    upload: _ArtifactUpload,
    *,
    snapshot_id: str | None,
    import_run_id: str | None,
    artifact_kind: str,
) -> None:
    async with db.transaction() as session:
        if snapshot_id or import_run_id:
            await lock_writable_snapshot(
                session,
                db,
                schema_name=upload.schema,
                snapshot_id=snapshot_id or "",
                internal_run_id=import_run_id,
            )
        await _replace_artifact_chunks(session, upload)
        await _upsert_artifact_manifest(
            session,
            upload,
            snapshot_id=snapshot_id,
            import_run_id=import_run_id,
            artifact_kind=artifact_kind,
        )


async def store_ptg2_artifact_file(
    path: str | Path,
    *,
    snapshot_id: str | None,
    artifact_kind: str,
    name: str | None = None,
    import_run_id: str | None = None,
    schema_name: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    retain_local_cache: bool | None = None,
) -> dict[str, Any]:
    """Store an artifact file in PostgreSQL chunks and return manifest metadata."""

    artifact_path, artifact_entry_map, artifact_sha, byte_count = _artifact_upload_input(
        path, metadata, name, artifact_kind
    )
    if artifact_sha is None or byte_count is None:
        return artifact_entry_map
    if retain_local_cache is None:
        retain_local_cache = ptg2_artifact_db_retain_local_cache()
    if not retain_local_cache:
        artifact_entry_map.pop("path", None)
        artifact_entry_map.pop("cache_path", None)
    upload = _prepare_artifact_upload(
        artifact_path,
        artifact_entry_map,
        snapshot_id=snapshot_id,
        artifact_kind=artifact_kind,
        name=name,
        schema_name=schema_name,
        artifact_sha=artifact_sha,
        byte_count=byte_count,
    )
    await _persist_artifact_upload(
        upload,
        snapshot_id=snapshot_id,
        import_run_id=import_run_id,
        artifact_kind=artifact_kind,
    )
    artifact_entry_map.update(
        {
            "artifact_id": upload.artifact_id,
            "storage": "postgresql_chunks_v1",
            "storage_uri": upload.storage_uri,
            "sha256": artifact_sha,
            "byte_count": byte_count,
            "chunk_bytes": upload.chunk_size,
            "compression": upload.compression,
        }
    )
    if not retain_local_cache:
        artifact_path.unlink(missing_ok=True)
    return artifact_entry_map


store_ptg2_artifact_file_in_db = store_ptg2_artifact_file


def _artifact_cache_root() -> Path:
    configured = os.getenv(PTG2_ARTIFACT_DB_CACHE_DIR_ENV)
    root = Path(configured) if configured else resolve_ptg2_artifact_dir() / "db-cache"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _artifact_cache_path(artifact_id: str, metadata: Mapping[str, Any] | None) -> Path:
    entry = metadata or {}
    raw_path = str(entry.get("path") or "").strip()
    file_name = Path(raw_path).name if raw_path else ""
    if not file_name:
        name = str(entry.get("name") or "artifact").strip() or "artifact"
        suffix = str(entry.get("suffix") or ".bin").strip() or ".bin"
        if not suffix.startswith("."):
            suffix = f".{suffix}"
        file_name = f"{name}_{artifact_id}{suffix}"
    return _artifact_cache_root() / artifact_id[:2] / artifact_id[2:4] / file_name


def _is_cached_file_valid(
    path: Path,
    metadata: Mapping[str, Any] | None,
) -> bool:
    if not path.exists() or not path.is_file():
        return False
    expected_byte_count = (metadata or {}).get("byte_count")
    expected_sha = str((metadata or {}).get("sha256") or "").strip()
    try:
        if isinstance(expected_byte_count, int) and path.stat().st_size != expected_byte_count:
            return False
        if expected_sha:
            actual_sha, _byte_count = sha256_file(path)
            return actual_sha == expected_sha
        return True
    except OSError:
        return False


async def materialize_ptg2_artifact_from_db(
    session,
    storage_uri: str,
    *,
    schema_name: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> Path:
    """Hydrate a PostgreSQL-owned artifact into a verified local cache file."""

    artifact_id = ptg2_artifact_id_from_db_uri(storage_uri)
    if not artifact_id:
        raise ValueError(f"unsupported PTG2 artifact storage uri: {storage_uri!r}")
    cache_path = _artifact_cache_path(artifact_id, metadata)
    if _is_cached_file_valid(cache_path, metadata):
        return cache_path

    schema = resolve_ptg2_schema(schema_name)
    qualified_chunks = f"{_quote_ident(schema)}.ptg2_artifact_blob_chunk"
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = cache_path.with_name(f"{cache_path.name}.tmp.{os.getpid()}")
    try:
        digest, total_raw_bytes, chunk_count = await stream_artifact_chunks(
            session,
            qualified_chunks,
            artifact_id,
            tmp_path,
        )
        actual_sha = digest.hexdigest()
        if chunk_count <= 0:
            raise FileNotFoundError(f"PTG2 artifact has no PostgreSQL chunks: {artifact_id}")
        expected_byte_count = (metadata or {}).get("byte_count")
        if isinstance(expected_byte_count, int) and total_raw_bytes != expected_byte_count:
            raise ValueError(
                f"artifact byte_count mismatch for {artifact_id}: expected {expected_byte_count}, got {total_raw_bytes}"
            )
        expected_sha = str((metadata or {}).get("sha256") or "").strip()
        if expected_sha and actual_sha != expected_sha:
            raise ValueError(f"artifact checksum mismatch for {artifact_id}")
        os.replace(tmp_path, cache_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return cache_path


async def hydrate_ptg2_artifact_entry(
    session,
    entry: Mapping[str, Any],
    *,
    schema_name: str | None = None,
) -> dict[str, Any]:
    """Materialize a database-backed artifact entry into a local cache file."""
    hydrated_entry_map = dict(entry)
    storage_uri = str(hydrated_entry_map.get("storage_uri") or "").strip()
    if not ptg2_artifact_id_from_db_uri(storage_uri):
        return hydrated_entry_map
    cache_path = await materialize_ptg2_artifact_from_db(
        session,
        storage_uri,
        schema_name=schema_name,
        metadata=hydrated_entry_map,
    )
    hydrated_entry_map["path"] = str(cache_path)
    hydrated_entry_map["cache_path"] = str(cache_path)
    return hydrated_entry_map


hydrate_ptg2_artifact_entry_from_db = hydrate_ptg2_artifact_entry
