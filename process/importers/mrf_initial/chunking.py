# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Large JSON array file chunking and chunk cleanup helpers for MRF imports."""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
from collections.abc import Iterator
from pathlib import Path, PurePath
from typing import Any
from urllib.parse import unquote, urlparse

from process.importers.mrf_initial.compat import initial_attr, initial_logger, initial_override
from process.importers.mrf_initial.constants import DEFAULT_MRF_KEEP_CHUNKS, MRF_QUEUE_NAME
from process.importers.mrf_initial.run_state import (
    _has_registered_mrf_work,
    _mark_mrf_work_done,
    _mrf_job_scope,
    _mrf_task_work_id,
    _mrf_url_job_id,
)
from process.work_paths import work_subdir


def _is_mrf_file_chunking_enabled(kind: str, ctx: dict[str, Any] | None = None) -> bool:
    context_value = ctx.get("context", {}).get("mrf_file_chunking") if ctx else None
    os_mod = initial_override("os", os)
    raw_value = str(context_value or os_mod.environ.get("HLTHPRT_MRF_FILE_CHUNKING", "providers,formularies")).strip()
    if not raw_value:
        return False
    lowered = raw_value.lower()
    if lowered in {"0", "false", "no", "off", "none"}:
        return False
    if lowered in {"1", "true", "yes", "on", "all"}:
        return True
    aliases_by_kind = {
        "plan": {"plan", "plans"},
        "provider": {"provider", "providers"},
        "formulary": {"formulary", "formularies", "drug", "drugs"},
    }
    enabled_aliases = {token.strip().lower() for token in re.split(r"[,;\s]+", lowered) if token.strip()}
    return bool(enabled_aliases & aliases_by_kind.get(kind, {kind}))


def _mrf_chunk_base_dir() -> Path:
    os_mod = initial_override("os", os)
    worker_state_dir = os_mod.environ.get("HLTHPRT_WORKER_STATE_DIR")
    if worker_state_dir:
        return Path(worker_state_dir)
    return work_subdir(
        "mrf-chunks",
        fallback_dir=str(PurePath(tempfile.gettempdir(), "healthporta-mrf-chunks")),
    )


def _mrf_chunk_dir(ctx: dict[str, Any], kind: str, source_url: str) -> Path:
    base_dir = initial_override("_mrf_chunk_base_dir", _mrf_chunk_base_dir)()
    run_scope = re.sub(r"[^0-9A-Za-z_.-]+", "_", _mrf_job_scope(ctx)).strip("_") or "run"
    source_digest = hashlib.sha256(source_url.encode()).hexdigest()[:16]
    return base_dir / run_scope / kind / source_digest


def _write_mrf_chunk(chunks: list[dict[str, Any]], path: Path, records: list[bytes]) -> None:
    with path.open("wb") as handle:
        handle.write(b"[")
        for idx, entry in enumerate(records):
            if idx:
                handle.write(b",")
            handle.write(entry)
        handle.write(b"]")
    chunks.append(
        {
            "path": str(path),
            "record_count": len(records),
            "byte_count": path.stat().st_size,
        }
    )


def _file_bytes(source_path: str) -> Iterator[int]:
    with open(source_path, "rb") as handle:
        while block := handle.read(1024 * 1024):
            yield from block


def _json_array_records(source_path: str) -> Iterator[bytes]:
    """Yield raw records from a top-level JSON array."""
    record_buffer = bytearray()
    is_in_array = False
    has_record_started = False
    is_in_string = False
    is_escaped = False
    depth = 0

    for byte in _file_bytes(source_path):
        if not is_in_array:
            if byte in b" \t\r\n":
                continue
            if byte != ord("["):
                return
            is_in_array = True
            continue
        if not has_record_started:
            if byte in b" \t\r\n,":
                continue
            if byte == ord("]"):
                return
            has_record_started = True
            depth = 0
            is_in_string = False
            is_escaped = False
        record_buffer.append(byte)
        if is_in_string:
            if is_escaped:
                is_escaped = False
                continue
            if byte == ord("\\"):
                is_escaped = True
                continue
            if byte == ord('"'):
                is_in_string = False
            continue
        if byte == ord('"'):
            is_in_string = True
            continue
        if byte in (ord("{"), ord("[")):
            depth += 1
            continue
        if byte not in (ord("}"), ord("]")):
            continue
        depth -= 1
        if depth:
            continue
        has_record_started = False
        yield bytes(record_buffer).strip()
        record_buffer.clear()

    if has_record_started:
        raise ValueError(f"Unable to split {source_path}; unterminated top-level JSON record")


def _split_json_array_file_to_chunks(
    source_path: str,
    chunk_dir: Path,
    kind: str,
    target_bytes: int,
) -> list[dict[str, Any]]:
    """Split a top-level JSON array into bounded valid array files."""
    chunk_dir.mkdir(parents=True, exist_ok=True)
    chunks: list[dict[str, Any]] = []
    buffered_records: list[bytes] = []
    chunk_bytes = 2
    for entry_bytes in _json_array_records(source_path):
        projected = chunk_bytes + len(entry_bytes) + (1 if buffered_records else 0)
        if buffered_records and projected > target_bytes:
            _write_mrf_chunk(chunks, chunk_dir / f"{kind}_{len(chunks):05d}.json", buffered_records)
            buffered_records.clear()
            chunk_bytes = 2
        buffered_records.append(entry_bytes)
        chunk_bytes += len(entry_bytes) + (1 if len(buffered_records) > 1 else 0)
    if buffered_records:
        _write_mrf_chunk(chunks, chunk_dir / f"{kind}_{len(chunks):05d}.json", buffered_records)
    if len(chunks) <= 1:
        shutil.rmtree(chunk_dir, ignore_errors=True)
        return []
    return chunks


async def _has_enqueued_mrf_file_chunks(
    ctx: dict[str, Any],
    task: dict[str, Any],
    tmp_filename: str,
    kind: str,
    function_name: str,
) -> bool:
    is_enabled_fn = initial_override("_is_mrf_file_chunking_enabled", _is_mrf_file_chunking_enabled)
    if task.get("input_url") or not is_enabled_fn(kind, ctx):
        return False
    os_mod = initial_override("os", os)
    file_size = os_mod.path.getsize(tmp_filename)
    size_bytes_fn = initial_attr("_mrf_size_bytes")
    min_bytes = size_bytes_fn("HLTHPRT_MRF_CHUNK_MIN_BYTES", 512 * 1024 * 1024)
    if file_size < min_bytes:
        return False
    target_bytes = size_bytes_fn("HLTHPRT_MRF_CHUNK_TARGET_BYTES", 256 * 1024 * 1024)
    source_url = str(task.get("source_url") or task.get("url") or "")
    chunk_dir = initial_override("_mrf_chunk_dir", _mrf_chunk_dir)(ctx, kind, source_url)
    split_fn = initial_override("_split_json_array_file_to_chunks", _split_json_array_file_to_chunks)
    chunks = split_fn(tmp_filename, chunk_dir, kind, target_bytes)
    if not chunks:
        return False

    redis = ctx["redis"]
    run_scope = _mrf_job_scope(ctx)
    register_work_fn = initial_override("_has_registered_mrf_work", _has_registered_mrf_work)
    queue_name = initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME)
    for idx, chunk in enumerate(chunks):
        work_id = _mrf_url_job_id(f"{kind}-chunk", run_scope, f"{source_url}:{idx}")
        chunk_task_dict = {
            **task,
            "url": source_url,
            "source_url": source_url,
            "input_url": Path(chunk["path"]).absolute().as_uri(),
            "work_id": work_id,
            "chunk_index": idx,
            "chunk_count": len(chunks),
        }
        if not await register_work_fn(redis, run_scope, work_id, function_name=function_name, task=chunk_task_dict):
            continue
        await redis.enqueue_job(function_name, chunk_task_dict, _queue_name=queue_name, _job_id=work_id)
    initial_logger().info("Enqueued %s %s chunk job(s) for %s (%s bytes)", len(chunks), kind, source_url, file_size)
    return True


def _cleanup_mrf_chunk_file(task: dict[str, Any]) -> None:
    input_url = str(task.get("input_url") or "")
    keep_chunks = initial_override("DEFAULT_MRF_KEEP_CHUNKS", DEFAULT_MRF_KEEP_CHUNKS)
    if not input_url.startswith("file://") or keep_chunks:
        return
    parsed = urlparse(input_url)
    try:
        Path(unquote(parsed.path)).unlink(missing_ok=True)
    except OSError as exc:
        initial_logger().warning("Failed to remove MRF chunk file %s: %s", parsed.path, exc)


async def _mark_mrf_task_terminal(
    ctx: dict[str, Any],
    task: dict[str, Any],
    kind: str,
    *,
    cleanup_chunk: bool = False,
) -> None:
    mark_done_fn = initial_override("_mark_mrf_work_done", _mark_mrf_work_done)
    await mark_done_fn(ctx, _mrf_task_work_id(ctx, task, kind))
    if cleanup_chunk:
        initial_override("_cleanup_mrf_chunk_file", _cleanup_mrf_chunk_file)(task)


def _cleanup_mrf_run_chunks(ctx: dict[str, Any]) -> None:
    if initial_override("DEFAULT_MRF_KEEP_CHUNKS", DEFAULT_MRF_KEEP_CHUNKS):
        return
    base_dir = initial_override("_mrf_chunk_base_dir", _mrf_chunk_base_dir)()
    run_scope = re.sub(r"[^0-9A-Za-z_.-]+", "_", _mrf_job_scope(ctx)).strip("_") or "run"
    shutil.rmtree(base_dir / run_scope, ignore_errors=True)
