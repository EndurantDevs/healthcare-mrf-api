# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Authenticated NPI-scope prepass extraction and subprocess execution for V4 graph compilation."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import shutil
import stat
import struct
import time
import uuid
from collections.abc import Generator, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.ptg_pipeline.graph_v4.compat import compiler_override
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _artifact_manifest,
    _build_v4_graph_manifest_shards,
    _npi_scope_artifact_manifest,
    _validated_npi_scope_input,
)
from process.ptg_pipeline.graph_v4.models import (
    _PG_COPY_HEADER,
    PTG2_V4_DENSE_MEMBERSHIP_FORMAT,
    PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES,
    PTG2_V4_GRAPH_HEARTBEAT_SECONDS,
    V4GraphNpiScopePreparation,
    _canonical_json_bytes,
    _load_json_bytes,
    _private_scratch_child,
    _strict_sha256,
)
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _emit_npi_scope_progress,
    _read_bounded,
    _read_error_tail,
    _resolve_v4_graph_compiler_binary,
    _terminate_process,
    _terminate_process_shielded,
)


def _source_shard_id(raw_entry: Mapping[str, Any]) -> str:
    return str(raw_entry.get("source_shard_id") or raw_entry.get("shard_id") or "").strip()


class _AuthenticatedReadStream:
    """Hash every byte consumed from one pinned reciprocal descriptor."""

    def __init__(self, source: Any) -> None:
        self._source = source
        self._digest = hashlib.sha256()
        self.byte_count = 0

    def read(self, size: int = -1) -> bytes:
        """Read and authenticate one sequential chunk."""

        chunk = self._source.read(size)
        self._digest.update(chunk)
        self.byte_count += len(chunk)
        return chunk

    def drain(self) -> None:
        """Authenticate the unread membership payload without retaining it."""

        while self.read(1024 * 1024):
            continue

    def hexdigest(self) -> str:
        """Return the digest of all bytes read so far."""

        return self._digest.hexdigest()


def _is_same_file_identity(
    first: os.stat_result,
    second: os.stat_result,
) -> bool:
    """Return whether two observations identify unchanged regular bytes."""

    return (
        stat.S_ISREG(first.st_mode)
        and stat.S_ISREG(second.st_mode)
        and first.st_dev == second.st_dev
        and first.st_ino == second.st_ino
        and first.st_size == second.st_size
        and first.st_mtime_ns == second.st_mtime_ns
    )


def _open_reciprocal_descriptor(path: Path) -> int:
    """Open one reciprocal input without following a replacement symlink."""

    os_module = compiler_override("os", os)
    return os_module.open(
        path,
        os_module.O_RDONLY | getattr(os_module, "O_CLOEXEC", 0) | os_module.O_NOFOLLOW,
    )


@contextlib.contextmanager
def _open_authenticated_reciprocal(
    reciprocal: Mapping[str, Any],
) -> Generator[_AuthenticatedReadStream]:
    """Hold and authenticate one dense reciprocal descriptor through extraction."""

    os_module = compiler_override("os", os)
    open_descriptor = compiler_override("_open_reciprocal_descriptor", _open_reciprocal_descriptor)
    reciprocal_path = Path(str(reciprocal["path"]))
    reciprocal_contract = reciprocal["metadata"]
    expected_bytes = int(reciprocal_contract["byte_count"])
    expected_sha256 = _strict_sha256(
        reciprocal_contract["sha256"],
        label="provider NPI reciprocal sha256",
    )
    try:
        path_metadata = reciprocal_path.lstat()
        descriptor = open_descriptor(reciprocal_path)
    except OSError as exc:
        raise RuntimeError("V4 provider NPI scope reciprocal graph is unavailable") from exc
    reciprocal_file = os_module.fdopen(descriptor, "rb")
    try:
        opened_metadata = os_module.fstat(reciprocal_file.fileno())
        if not _is_same_file_identity(path_metadata, opened_metadata) or opened_metadata.st_size != expected_bytes:
            raise RuntimeError("V4 provider NPI scope reciprocal graph changed before extraction")
        authenticated_stream = _AuthenticatedReadStream(reciprocal_file)
        yield authenticated_stream
        authenticated_stream.drain()
        final_metadata = os_module.fstat(reciprocal_file.fileno())
        try:
            current_metadata = reciprocal_path.lstat()
        except OSError as exc:
            raise RuntimeError("V4 provider NPI scope reciprocal graph changed during extraction") from exc
        if not _is_same_file_identity(opened_metadata, final_metadata) or not _is_same_file_identity(
            opened_metadata, current_metadata
        ):
            raise RuntimeError("V4 provider NPI scope reciprocal graph changed during extraction")
        if authenticated_stream.byte_count != expected_bytes or authenticated_stream.hexdigest() != expected_sha256:
            raise RuntimeError("V4 provider NPI scope reciprocal graph changed before extraction")
    finally:
        reciprocal_file.close()


def _write_npi_scope_from_reciprocal(
    scope_path: Path,
    *,
    reciprocal: Mapping[str, Any],
) -> None:
    """Rebuild one temporary source scope from its authenticated dense owner index."""

    os_module = compiler_override("os", os)
    descriptor = reciprocal["metadata"]
    if (
        descriptor.get("record_format") != PTG2_V4_DENSE_MEMBERSHIP_FORMAT
        or descriptor.get("member_global_count") is None
    ):
        raise RuntimeError("V4 provider NPI scope reciprocal graph must use the dense format")
    owner_count = int(descriptor["owner_count"])
    member_count = int(descriptor["member_count"])
    global_count = int(descriptor["member_global_count"])
    partial_path = scope_path.with_suffix(scope_path.suffix + ".partial")
    if os_module.path.lexists(scope_path) or os_module.path.lexists(partial_path):
        raise RuntimeError("V4 provider NPI source-scope output already exists")
    is_partial_owned = False
    is_scope_owned = False
    try:
        with _open_authenticated_reciprocal(reciprocal) as reciprocal_file, partial_path.open("xb") as scope_file:
            is_partial_owned = True
            _validate_reciprocal_header(
                reciprocal_file,
                owner_count=owner_count,
                global_count=global_count,
            )
            _write_npi_scope_rows(
                reciprocal_file,
                scope_file,
                owner_count=owner_count,
                member_count=member_count,
            )
            scope_file.flush()
            os_module.fsync(scope_file.fileno())
        os_module.link(partial_path, scope_path, follow_symlinks=False)
        is_scope_owned = True
        partial_path.unlink()
        is_partial_owned = False
    except BaseException:
        if is_partial_owned:
            partial_path.unlink(missing_ok=True)
        if is_scope_owned:
            scope_path.unlink(missing_ok=True)
        raise


def _validate_reciprocal_header(
    reciprocal_file: Any,
    *,
    owner_count: int,
    global_count: int,
) -> None:
    header = reciprocal_file.read(28)
    if (
        len(header) != 28
        or header[:8] != b"PTG2MNDS"
        or int.from_bytes(header[8:12], "little") != 1
        or int.from_bytes(header[12:20], "little") != owner_count
        or int.from_bytes(header[20:28], "little") != global_count
    ):
        raise RuntimeError("V4 provider NPI scope reciprocal header changed")


def _write_npi_scope_rows(
    reciprocal_file: Any,
    scope_file: Any,
    *,
    owner_count: int,
    member_count: int,
) -> None:
    scope_file.write(_PG_COPY_HEADER)
    previous_npi = 0
    expected_offset = 0
    remaining_owners = owner_count
    zero_owner = bytes(8)
    owner_head = struct.Struct(">8sQ")
    owner_tail = struct.Struct("<QI")
    scope_row = struct.Struct(">hIq")
    while remaining_owners:
        chunk_owner_count = min(4_096, remaining_owners)
        owners = reciprocal_file.read(chunk_owner_count * 28)
        if len(owners) != chunk_owner_count * 28:
            raise RuntimeError("V4 provider NPI scope reciprocal index is truncated")
        scope_rows = bytearray(chunk_owner_count * scope_row.size)
        for owner_index in range(chunk_owner_count):
            owner_offset = owner_index * 28
            owner_prefix, npi = owner_head.unpack_from(owners, owner_offset)
            source_member_offset, owner_members = owner_tail.unpack_from(owners, owner_offset + owner_head.size)
            if (
                owner_prefix != zero_owner
                or not 1_000_000_000 <= npi <= 9_999_999_999
                or npi <= previous_npi
                or source_member_offset != expected_offset
                or owner_members <= 0
            ):
                raise RuntimeError("V4 provider NPI scope reciprocal index changed")
            scope_row.pack_into(scope_rows, owner_index * scope_row.size, 1, 8, npi)
            expected_offset += owner_members
            previous_npi = npi
        scope_file.write(scope_rows)
        remaining_owners -= chunk_owner_count
    if expected_offset != member_count:
        raise RuntimeError("V4 provider NPI scope reciprocal member count changed")
    scope_file.write(struct.pack(">h", -1))


def _npi_scope_shards(
    entries: Iterable[Mapping[str, Any]],
) -> dict[str, dict[str, dict[str, Any]]]:
    scope_by_shard: dict[str, dict[str, dict[str, Any]]] = {}
    for entry in entries:
        factor_name = str(entry.get("name") or entry.get("kind") or "").strip()
        if factor_name not in {"provider_npi_group", "provider_npi_scope"}:
            continue
        shard_id = _source_shard_id(entry)
        if not shard_id:
            raise RuntimeError(f"V4 graph factor {factor_name!r} lacks a shard ID")
        shard_by_factor = scope_by_shard.setdefault(shard_id, {})
        if factor_name in shard_by_factor:
            raise RuntimeError(f"V4 graph shard {shard_id!r} repeats factor {factor_name!r}")
        shard_by_factor[factor_name] = dict(entry)
    expected_factors = {"provider_npi_group", "provider_npi_scope"}
    if not scope_by_shard or any(
        set(shard_by_factor) != expected_factors for shard_by_factor in scope_by_shard.values()
    ):
        raise RuntimeError("V4 provider NPI source-scope bundle is incomplete")
    return scope_by_shard


def _rebuilt_npi_scopes(
    scope_by_shard: Mapping[str, Mapping[str, Mapping[str, Any]]],
    *,
    scratch_directory: Path,
) -> dict[str, dict[str, Any]]:
    rebuilt_by_shard: dict[str, dict[str, Any]] = {}
    for index, (shard_id, shard_by_factor) in enumerate(sorted(scope_by_shard.items())):
        reciprocal, _byte_count = _artifact_manifest(shard_by_factor["provider_npi_group"])
        scope_path = scratch_directory / f"scope-{index:06d}.copy"
        _write_npi_scope_from_reciprocal(
            scope_path,
            reciprocal=reciprocal,
        )
        scope_by_field = {
            **shard_by_factor["provider_npi_scope"],
            "path": str(scope_path),
        }
        _npi_scope_artifact_manifest(
            scope_by_field,
            reciprocal=reciprocal,
            shard_id=shard_id,
        )
        rebuilt_by_shard[shard_id] = scope_by_field
    return rebuilt_by_shard


def _normalized_source_npi_scope_entries(
    graph_artifact_entries: Iterable[Mapping[str, Any]],
    *,
    scratch_directory: Path,
) -> tuple[dict[str, Any], ...]:
    """Regenerate deterministic source scopes and authenticate their scanner bindings."""

    entries = tuple(dict(entry) for entry in graph_artifact_entries)
    scope_by_shard = _npi_scope_shards(entries)
    try:
        scratch_directory.mkdir(mode=0o700)
    except FileExistsError as exc:
        raise RuntimeError("V4 provider NPI source-scope scratch already exists") from exc
    try:
        rebuilt_by_shard = _rebuilt_npi_scopes(
            scope_by_shard,
            scratch_directory=scratch_directory,
        )
    except BaseException:
        shutil.rmtree(scratch_directory, ignore_errors=True)
        raise
    return tuple(
        (
            rebuilt_by_shard[_source_shard_id(entry)]
            if str(entry.get("name") or entry.get("kind") or "").strip() == "provider_npi_scope"
            else entry
        )
        for entry in entries
    )


@dataclass(frozen=True)
class _NpiScopeRunFiles:
    """Run-owned manifest and bounded subprocess output paths."""

    manifest_path: Path
    stdout_path: Path
    stderr_path: Path

    def cleanup(self) -> None:
        """Remove only these run-owned metadata files."""

        self.manifest_path.unlink(missing_ok=True)
        self.stdout_path.unlink(missing_ok=True)
        self.stderr_path.unlink(missing_ok=True)


def _npi_scope_run_files(output_path: Path) -> _NpiScopeRunFiles:
    scratch_prefix = output_path.parent / f".{output_path.name}.prepass-{uuid.uuid4().hex}"
    return _NpiScopeRunFiles(
        manifest_path=scratch_prefix.with_suffix(".manifest.json"),
        stdout_path=scratch_prefix.with_suffix(".stdout.json"),
        stderr_path=scratch_prefix.with_suffix(".stderr.log"),
    )


def _write_npi_scope_manifest(
    run_files: _NpiScopeRunFiles,
    *,
    shards: Iterable[Mapping[str, Any]],
    output_path: Path,
) -> None:
    os_module = compiler_override("os", os)
    manifest_by_field = {
        "shards": tuple(shards),
        "output_path": str(output_path),
    }
    with run_files.manifest_path.open("xb") as manifest_file:
        manifest_file.write(_canonical_json_bytes(manifest_by_field))
        manifest_file.write(b"\n")
        manifest_file.flush()
        os_module.fsync(manifest_file.fileno())


async def _wait_npi_scope_process(
    process: asyncio.subprocess.Process,
    *,
    started_at: float,
) -> int:
    """Wait with live heartbeats while preserving cancellation."""

    asyncio_module = compiler_override("asyncio", asyncio)
    while True:
        heartbeat_seconds = compiler_override("PTG2_V4_GRAPH_HEARTBEAT_SECONDS", PTG2_V4_GRAPH_HEARTBEAT_SECONDS)
        try:
            return await asyncio_module.wait_for(
                asyncio_module.shield(process.wait()),
                timeout=heartbeat_seconds,
            )
        except TimeoutError:
            emit_progress = compiler_override("_emit_npi_scope_progress", _emit_npi_scope_progress)
            await emit_progress(
                done=0,
                total=1,
                stage_pct=50.0,
                elapsed_seconds=time.monotonic() - started_at,
                message="extracting authenticated V4 NPI scope; active",
            )


async def _run_npi_scope_process(
    binary_path: Path,
    run_files: _NpiScopeRunFiles,
    *,
    started_at: float,
) -> None:
    """Run one scope prepass and terminate it on every interrupted path."""

    asyncio_module = compiler_override("asyncio", asyncio)
    terminate_fn = compiler_override("_terminate_process", _terminate_process)
    emit_progress = compiler_override("_emit_npi_scope_progress", _emit_npi_scope_progress)
    process: asyncio.subprocess.Process | None = None
    await emit_progress(
        done=0,
        total=1,
        stage_pct=0.0,
        elapsed_seconds=0.0,
        message="extracting authenticated V4 NPI scope; starting",
    )
    try:
        with run_files.stdout_path.open("xb") as stdout_file, run_files.stderr_path.open("xb") as stderr_file:
            process = await asyncio_module.create_subprocess_exec(
                str(binary_path),
                "--extract-npi-scope",
                str(run_files.manifest_path),
                stdout=stdout_file,
                stderr=stderr_file,
                start_new_session=True,
            )
            return_code = await _wait_npi_scope_process(
                process,
                started_at=started_at,
            )
    except BaseException:
        if process is not None:
            await _terminate_process_shielded(terminate_fn, process)
        raise
    if return_code != 0:
        raise RuntimeError("V4 NPI scope preparation failed: " + _read_error_tail(run_files.stderr_path))


def _read_npi_scope_summary(
    summary_path: Path,
    *,
    output_path: Path,
) -> dict[str, Any]:
    summary_by_field = _load_json_bytes(
        _read_bounded(
            summary_path,
            PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES,
            label="NPI scope summary",
        ),
        label="NPI scope summary",
    )
    if not isinstance(summary_by_field, Mapping):
        raise RuntimeError("V4 NPI scope summary is not an object")
    scope_by_field = _validated_npi_scope_input(summary_by_field)
    if scope_by_field["output_path"] != str(output_path):
        raise RuntimeError("V4 NPI scope output identity changed")
    return scope_by_field


async def _completed_npi_scope_preparation(
    run_files: _NpiScopeRunFiles,
    *,
    output_path: Path,
    graph_artifact_entries: tuple[Mapping[str, Any], ...],
    source_scope_directory: Path,
    started_at: float,
) -> V4GraphNpiScopePreparation:
    """Authenticate and expose one completed NPI-scope extraction."""

    scope_by_field = _read_npi_scope_summary(
        run_files.stdout_path,
        output_path=output_path,
    )
    row_count = int(scope_by_field["row_count"])
    emit_progress = compiler_override("_emit_npi_scope_progress", _emit_npi_scope_progress)
    await emit_progress(
        done=row_count,
        total=row_count,
        stage_pct=100.0,
        elapsed_seconds=time.monotonic() - started_at,
        message=(
            "authenticated V4 NPI scope extraction complete; "
            f"rows={row_count}, "
            f"bytes={int(scope_by_field['output_byte_count'])}"
        ),
    )
    return V4GraphNpiScopePreparation(
        copy_path=output_path,
        manifest=scope_by_field,
        graph_artifact_entries=graph_artifact_entries,
        source_scope_directory=source_scope_directory,
    )


def _resolve_npi_scope_binary(binary_path: str | Path | None) -> Path:
    os_module = compiler_override("os", os)
    binary_resolver = compiler_override("_resolve_v4_graph_compiler_binary", _resolve_v4_graph_compiler_binary)
    binary = Path(binary_path).resolve() if binary_path is not None else binary_resolver()
    if binary is None or not binary.is_file() or not os_module.access(binary, os_module.X_OK):
        raise RuntimeError("V4 NPI scope preparation requires ptg2_provider_graph_v4")
    return binary


async def prepare_v4_npi_scope(
    *,
    graph_artifact_entries: Iterable[Mapping[str, Any]],
    output_path: str | Path,
    binary_path: str | Path | None = None,
) -> V4GraphNpiScopePreparation:
    """Extract and authenticate the exact dense NPI catalog before DB lookup."""

    binary = _resolve_npi_scope_binary(binary_path)
    output, output_exists = _private_scratch_child(output_path, label="NPI scope output")
    if output_exists:
        raise RuntimeError("V4 NPI scope output path is unavailable")
    source_scope_directory = output.parent / f".{output.name}.source-scopes"
    normalize_entries = compiler_override("_normalized_source_npi_scope_entries", _normalized_source_npi_scope_entries)
    build_manifest_shards = compiler_override("_build_v4_graph_manifest_shards", _build_v4_graph_manifest_shards)
    run_npi_scope_process = compiler_override("_run_npi_scope_process", _run_npi_scope_process)
    normalized_artifacts = normalize_entries(graph_artifact_entries, scratch_directory=source_scope_directory)
    shards, _input_factor_bytes = build_manifest_shards(normalized_artifacts)
    run_files = _npi_scope_run_files(output)
    started_at = time.monotonic()
    try:
        _write_npi_scope_manifest(run_files, shards=shards, output_path=output)
        await run_npi_scope_process(binary, run_files, started_at=started_at)
        return await _completed_npi_scope_preparation(
            run_files,
            output_path=output,
            graph_artifact_entries=normalized_artifacts,
            source_scope_directory=source_scope_directory,
            started_at=started_at,
        )
    except BaseException:
        output.unlink(missing_ok=True)
        shutil.rmtree(source_scope_directory, ignore_errors=True)
        raise
    finally:
        run_files.cleanup()


prepare_provider_graph_v4_npi_scope_rust = prepare_v4_npi_scope
