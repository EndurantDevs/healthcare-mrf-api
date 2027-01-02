# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Live progress streaming, subprocess termination, and binary COPY readers for V4 graph compilation."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import struct
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from process.ptg_parts.live_progress import current_live_progress_context, write_live_progress
from process.ptg_pipeline.graph_v4.compat import compiler_override
from process.ptg_pipeline.graph_v4.models import (
    _PG_COPY_HEADER,
    PTG2_V4_GRAPH_COMPILER_BIN_ENV,
    PTG2_V4_GRAPH_ERROR_TAIL_BYTES,
    PTG2_V4_PROGRESS_MAX_LINE_BYTES,
    PTG2_V4_PROGRESS_PREFIX,
    PTG2_V4_SHARED_FORMAT_VERSION,
    _CompilerProgressState,
    _load_json_bytes,
    _strict_nonnegative_int,
    _strict_sha256,
)

logger = logging.getLogger(__name__)


async def _emit_compile_progress(**progress_fields: Any) -> None:
    context = compiler_override("current_live_progress_context", current_live_progress_context)()
    progress_by_field = {
        **context,
        "phase": "publishing: provider graph compile",
        "stage_id": "ptg2_v4_provider_graph_compile",
        "stage_ordinal": 5,
        "unit": "factor_edges",
        "denominator_state": "known",
        "source": "ptg2-v4-provider-graph-compile",
        "confidence": "live",
        **progress_fields,
    }
    write_progress = compiler_override("write_live_progress", write_live_progress)
    try:
        await asyncio.wait_for(
            asyncio.to_thread(write_progress, **progress_by_field),
            timeout=0.75,
        )
    except Exception:
        logger.debug("Ignoring V4 graph compiler live progress write failure", exc_info=True)
        return


async def _emit_npi_scope_progress(
    *,
    done: int,
    total: int,
    stage_pct: float,
    elapsed_seconds: float,
    message: str,
) -> None:
    """Publish one exact authenticated-NPI-scope progress boundary."""

    emit_progress = compiler_override("_emit_compile_progress", _emit_compile_progress)
    await emit_progress(
        phase="publishing: provider graph NPI scope extraction",
        stage_id="ptg2_v4_provider_graph_npi_scope",
        source="ptg2-v4-provider-graph-npi-scope",
        pct=90.0 + stage_pct / 100.0,
        stage_pct=stage_pct,
        phase_pct=stage_pct,
        done=done,
        total=total,
        unit="npi_rows",
        elapsed_seconds=elapsed_seconds,
        checkpoint_reused=False,
        message=message,
    )


async def _publish_compiler_progress_state(
    state: _CompilerProgressState,
    *,
    emit_lock: asyncio.Lock,
    input_bytes: int,
    input_factor_edges: int,
    input_factor_owners: int,
    checkpoint_reused: bool,
    heartbeat: bool = False,
) -> None:
    global_pct = 92.0 + 3.0 * (state.phase_pct / 100.0)
    message = (
        f"provider graph compile {state.phase}; "
        f"{state.done}/{state.total} {state.unit}, "
        f"elapsed={state.elapsed_ms / 1000.0:.1f}s"
    )
    if heartbeat:
        message += "; active"
    emit_progress = compiler_override("_emit_compile_progress", _emit_compile_progress)
    async with emit_lock:
        await emit_progress(
            pct=global_pct,
            stage_pct=state.phase_pct,
            phase_pct=state.phase_pct,
            done=state.done,
            total=state.total,
            unit=state.unit,
            elapsed_seconds=state.elapsed_ms / 1000.0,
            input_bytes=input_bytes,
            input_factor_edges=input_factor_edges,
            input_factor_owners=input_factor_owners,
            checkpoint_reused=checkpoint_reused,
            compiler_phase=state.phase,
            compiler_progress_seq=state.seq,
            compiler_terminal=state.terminal,
            message=message,
        )


async def _consume_compiler_stderr(
    stream: asyncio.StreamReader,
    diagnostic_output: Any,
    *,
    state: _CompilerProgressState,
    emit_lock: asyncio.Lock,
    input_bytes: int,
    input_factor_edges: int,
    input_factor_owners: int,
) -> None:
    while True:
        line = await stream.readline()
        if not line:
            diagnostic_output.flush()
            return
        if len(line) > PTG2_V4_PROGRESS_MAX_LINE_BYTES:
            diagnostic_output.write(line)
            continue
        if not line.startswith(PTG2_V4_PROGRESS_PREFIX):
            diagnostic_output.write(line)
            continue
        progress_bytes = line[len(PTG2_V4_PROGRESS_PREFIX) :].strip()
        try:
            decoded = _load_json_bytes(progress_bytes, label="progress event")
        except RuntimeError:
            diagnostic_output.write(line)
            continue
        if not state.is_accepted(decoded):
            diagnostic_output.write(line)
            continue
        await _publish_compiler_progress_state(
            state,
            emit_lock=emit_lock,
            input_bytes=input_bytes,
            input_factor_edges=input_factor_edges,
            input_factor_owners=input_factor_owners,
            checkpoint_reused=False,
        )


def _resolve_v4_graph_compiler_binary() -> Path | None:
    os_module = compiler_override("os", os)
    configured = os_module.getenv(PTG2_V4_GRAPH_COMPILER_BIN_ENV, "").strip()
    if configured:
        candidate = Path(configured).expanduser().resolve()
        return candidate if candidate.is_file() and os_module.access(candidate, os_module.X_OK) else None
    root = Path(__file__).resolve().parents[3]
    for profile in ("release", "debug"):
        candidate = root / "support" / "ptg2_scanner" / "target" / profile / "ptg2_provider_graph_v4"
        if candidate.is_file() and os_module.access(candidate, os_module.X_OK):
            return candidate
    return None


def _read_bounded(path: Path, maximum_bytes: int, *, label: str) -> bytes:
    byte_count = path.stat().st_size
    if byte_count > maximum_bytes:
        raise RuntimeError(f"V4 graph compiler {label} is {byte_count} bytes; maximum is {maximum_bytes} bytes")
    return path.read_bytes()


def _read_error_tail(path: Path) -> str:
    with path.open("rb") as error_stream:
        error_stream.seek(0, os.SEEK_END)
        size = error_stream.tell()
        error_stream.seek(max(0, size - PTG2_V4_GRAPH_ERROR_TAIL_BYTES))
        return error_stream.read().decode("utf-8", errors="replace")


def _consume_pg_binary_field(
    copy_file: Any,
    *,
    path: Path,
    file_bytes: int,
    field_index: int,
    validate_shared_version: bool,
    nullable_field_indices: frozenset[int],
) -> None:
    """Validate and consume one PostgreSQL binary COPY field."""

    length_bytes = copy_file.read(4)
    if len(length_bytes) != 4:
        raise RuntimeError(f"V4 graph compiler output truncates COPY field: {path}")
    field_bytes = struct.unpack(">i", length_bytes)[0]
    if field_bytes < 0:
        if field_bytes == -1 and field_index in nullable_field_indices:
            return
        raise RuntimeError(f"V4 graph compiler output contains invalid NULL COPY field: {path}")
    if validate_shared_version and field_index == 1:
        if field_bytes != 2:
            raise RuntimeError("V4 graph block has invalid format-version width")
        version_bytes = copy_file.read(2)
        if len(version_bytes) != 2 or struct.unpack(">h", version_bytes)[0] != PTG2_V4_SHARED_FORMAT_VERSION:
            raise RuntimeError("V4 graph block changed the shared CAS wire version")
        return
    copy_file.seek(field_bytes, os.SEEK_CUR)
    if copy_file.tell() > file_bytes:
        raise RuntimeError(f"V4 graph compiler output truncates COPY field: {path}")


def _count_pg_binary_rows(
    path: Path,
    *,
    expected_field_count: int,
    validate_shared_version: bool = False,
    nullable_field_indices: frozenset[int] = frozenset(),
) -> int:
    row_count = 0
    file_bytes = path.stat().st_size
    with path.open("rb") as copy_file:
        if copy_file.read(len(_PG_COPY_HEADER)) != _PG_COPY_HEADER:
            raise RuntimeError(f"V4 graph compiler output has invalid COPY header: {path}")
        while True:
            field_count_bytes = copy_file.read(2)
            if len(field_count_bytes) != 2:
                raise RuntimeError(f"V4 graph compiler output truncates COPY rows: {path}")
            field_count = struct.unpack(">h", field_count_bytes)[0]
            if field_count == -1:
                if copy_file.read(1):
                    raise RuntimeError(f"V4 graph compiler output has trailing COPY bytes: {path}")
                return row_count
            if field_count != expected_field_count:
                raise RuntimeError(f"V4 graph compiler output has wrong COPY width: {path}")
            for field_index in range(field_count):
                _consume_pg_binary_field(
                    copy_file,
                    path=path,
                    file_bytes=file_bytes,
                    field_index=field_index,
                    validate_shared_version=validate_shared_version,
                    nullable_field_indices=nullable_field_indices,
                )
            row_count += 1


def _iter_pg_binary_rows(
    path: Path,
    *,
    expected_field_count: int,
    nullable_field_indices: frozenset[int] = frozenset(),
) -> Iterator[tuple[bytes | None, ...]]:
    with path.open("rb") as copy_file:
        if copy_file.read(len(_PG_COPY_HEADER)) != _PG_COPY_HEADER:
            raise RuntimeError(f"V4 graph compiler output has invalid COPY header: {path}")
        while True:
            width = copy_file.read(2)
            if len(width) != 2:
                raise RuntimeError(f"V4 graph compiler output truncates COPY rows: {path}")
            field_count = struct.unpack(">h", width)[0]
            if field_count == -1:
                if copy_file.read(1):
                    raise RuntimeError(f"V4 graph compiler output has trailing COPY bytes: {path}")
                return
            if field_count != expected_field_count:
                raise RuntimeError(f"V4 graph compiler output has wrong COPY width: {path}")
            fields: list[bytes | None] = []
            for field_index in range(field_count):
                width = copy_file.read(4)
                if len(width) != 4:
                    raise RuntimeError(f"V4 graph compiler output truncates COPY field: {path}")
                field_bytes = struct.unpack(">i", width)[0]
                if field_bytes == -1 and field_index in nullable_field_indices:
                    fields.append(None)
                    continue
                if field_bytes < 0:
                    raise RuntimeError(f"V4 graph compiler output contains invalid NULL COPY field: {path}")
                field = copy_file.read(field_bytes)
                if len(field) != field_bytes:
                    raise RuntimeError(f"V4 graph compiler output truncates COPY field: {path}")
                fields.append(field)
            yield tuple(fields)


def _read_prefix_override_metadata(
    path: Path,
    *,
    prefix_target: int,
) -> dict[int, tuple[int, bytes]]:
    metadata_by_provider_set: dict[int, tuple[int, bytes]] = {}
    previous_provider_set_key: int | None = None
    with path.open("rb") as copy_file:
        if copy_file.read(len(_PG_COPY_HEADER)) != _PG_COPY_HEADER:
            raise RuntimeError("V4 graph prefix metadata has invalid COPY header")
        while True:
            field_count_bytes = copy_file.read(2)
            if len(field_count_bytes) != 2:
                raise RuntimeError("V4 graph prefix metadata truncates COPY rows")
            field_count = struct.unpack(">h", field_count_bytes)[0]
            if field_count == -1:
                if copy_file.read(1):
                    raise RuntimeError("V4 graph prefix metadata has trailing bytes")
                return metadata_by_provider_set
            if field_count != 3:
                raise RuntimeError("V4 graph prefix metadata has invalid row width")
            fields: list[bytes] = []
            for expected_width in (4, 4, 32):
                width_bytes = copy_file.read(4)
                if len(width_bytes) != 4:
                    raise RuntimeError("V4 graph prefix metadata truncates field width")
                width = struct.unpack(">i", width_bytes)[0]
                if width != expected_width:
                    raise RuntimeError("V4 graph prefix metadata has invalid field width")
                field = copy_file.read(width)
                if len(field) != width:
                    raise RuntimeError("V4 graph prefix metadata truncates field")
                fields.append(field)
            provider_set_key = struct.unpack(">i", fields[0])[0]
            member_count = struct.unpack(">i", fields[1])[0]
            if (
                provider_set_key < 0
                or member_count < 0
                or member_count > prefix_target
                or (previous_provider_set_key is not None and provider_set_key <= previous_provider_set_key)
            ):
                raise RuntimeError("V4 graph prefix metadata is not canonical")
            metadata_by_provider_set[provider_set_key] = (member_count, fields[2])
            previous_provider_set_key = provider_set_key


def _summary_path(summary: Mapping[str, Any], field: str, expected: Path) -> Path:
    path_value = summary.get(field)
    if not isinstance(path_value, str):
        raise RuntimeError(f"V4 graph compiler has invalid {field}")
    path = Path(path_value)
    if not path.is_absolute() or path.is_symlink() or path.resolve() != expected.resolve():
        raise RuntimeError(f"V4 graph compiler has unexpected {field}")
    if not path.is_file():
        raise RuntimeError(f"V4 graph compiler output is unavailable: {path}")
    return path


def _validate_reference_manifest(path: Path, expected_rows: int) -> None:
    observed = 0
    previous_coordinate: tuple[str, int, int] | None = None
    with path.open("rb") as reference_stream:
        for line in reference_stream:
            if len(line) > 64 * 1024:
                raise RuntimeError("V4 graph reference record exceeds 64 KiB")
            reference_by_field = _load_json_bytes(line, label="reference record")
            if not isinstance(reference_by_field, dict):
                raise RuntimeError("V4 graph reference record is not an object")
            object_kind = reference_by_field.get("object_kind")
            block_key = _strict_nonnegative_int(reference_by_field.get("block_key"), label="block_key")
            fragment = _strict_nonnegative_int(reference_by_field.get("fragment_no"), label="fragment_no")
            if not isinstance(object_kind, str) or not object_kind.startswith("v4_"):
                raise RuntimeError("V4 graph reference has invalid object_kind")
            coordinate = (object_kind, block_key, fragment)
            if previous_coordinate is not None and coordinate <= previous_coordinate:
                raise RuntimeError("V4 graph references are not in strict coordinate order")
            previous_coordinate = coordinate
            _strict_sha256(reference_by_field.get("hash"), label="block hash")
            if reference_by_field.get("codec") != "none":
                raise RuntimeError("V4 graph compiler unexpectedly compressed a graph block")
            observed += 1
    if observed != expected_rows:
        raise RuntimeError("V4 graph reference row count disagrees with summary")


async def _terminate_process(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    os_module = compiler_override("os", os)
    try:
        os_module.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError, PermissionError:
        process.terminate()
    try:
        await asyncio.wait_for(process.wait(), timeout=2.0)
        return
    except TimeoutError:
        if process.returncode is not None:
            return
    try:
        os_module.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError, PermissionError:
        process.kill()
    await process.wait()


async def _terminate_process_shielded(
    terminate_fn: Any,
    process: asyncio.subprocess.Process,
) -> None:
    if process.returncode is not None:
        return
    terminate_task = asyncio.ensure_future(terminate_fn(process))
    while not terminate_task.done():
        try:
            await asyncio.shield(terminate_task)
        except asyncio.CancelledError:
            continue
    terminate_task.result()
