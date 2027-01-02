# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Subprocess lifecycle, checkpoint reuse, and completion validation for V4 graph compilation."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import shutil
import stat
import time
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from process.ptg_graph_resource_admission import V4GraphResourceAdmissionError
from process.ptg_pipeline.graph_v4.compat import compiler_override
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _checkpoint_binding,
    _checkpoint_payload,
    _manifest_factor_counts,
    _tax_manifest_expectation,
    _validate_checkpoint,
    _write_checkpoint,
    build_v4_graph_compiler_manifest,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES,
    PTG2_V4_GRAPH_CHECKPOINT_NAME,
    PTG2_V4_GRAPH_HEARTBEAT_SECONDS,
    PTG2_V4_GRAPH_SUMMARY_MAX_BYTES,
    V4GraphCompilationResult,
    V4GraphNpiScopePreparation,
    _canonical_json_bytes,
    _CompilerProgressState,
    _CompilerSummaryExpectation,
    _create_compiler_output,
    _effective_compiler_options,
    _load_json_bytes,
    _private_scratch_child,
    _validate_compiler_output_owner,
)
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _consume_compiler_stderr,
    _emit_compile_progress,
    _publish_compiler_progress_state,
    _read_bounded,
    _read_error_tail,
    _resolve_v4_graph_compiler_binary,
    _terminate_process,
    _terminate_process_shielded,
)
from process.ptg_pipeline.graph_v4.summary_validation import _validate_compiler_summary


@dataclass(frozen=True)
class _CompilerRunContext:
    binary: Path
    output: Path
    manifest: dict[str, Any]
    manifest_bytes: bytes
    expectation: _CompilerSummaryExpectation
    binding_sha256: str
    provider_map_sha256: str
    checkpoint_path: Path


@dataclass(frozen=True)
class _CompilerRunFiles:
    manifest_path: Path
    stdout_path: Path
    stderr_path: Path

    def cleanup(self) -> None:
        self.manifest_path.unlink(missing_ok=True)
        self.stdout_path.unlink(missing_ok=True)
        self.stderr_path.unlink(missing_ok=True)


def _resolve_compiler_binary(binary_path: str | Path | None) -> Path:
    os_module = compiler_override("os", os)
    binary_resolver = compiler_override("_resolve_v4_graph_compiler_binary", _resolve_v4_graph_compiler_binary)
    binary = Path(binary_path).resolve() if binary_path is not None else binary_resolver()
    if binary is None or not binary.is_file() or not os_module.access(binary, os_module.X_OK):
        raise RuntimeError(
            "V4 graph compilation requires ptg2_provider_graph_v4; build it with "
            "`cargo build --release --bin ptg2_provider_graph_v4 --manifest-path "
            "support/ptg2_scanner/Cargo.toml`"
        )
    return binary


def _prepare_output_directory(output_directory: str | Path) -> tuple[Path, bool]:
    output, output_exists = _private_scratch_child(output_directory, label="graph compiler output")
    if output_exists:
        try:
            output_metadata = output.lstat()
        except OSError as exc:
            raise RuntimeError("V4 graph compiler output changed") from exc
        if not stat.S_ISDIR(output_metadata.st_mode):
            raise RuntimeError(f"V4 graph compiler output is not a safe directory: {output}")
        _validate_compiler_output_owner(output)
    return output, output_exists


def _prepare_compiler_context(
    *,
    graph_artifact_entries: Iterable[Mapping[str, Any]],
    provider_set_key_map_path: str | Path,
    npi_scope: V4GraphNpiScopePreparation,
    inferred_taxonomy: Mapping[str, Any],
    output_directory: str | Path,
    options: Mapping[str, int] | None,
    binary_path: str | Path | None,
) -> tuple[_CompilerRunContext, bool]:
    binary = _resolve_compiler_binary(binary_path)
    output, output_exists = _prepare_output_directory(output_directory)
    effective_options = _effective_compiler_options(options)
    build_manifest = compiler_override("build_v4_graph_compiler_manifest", build_v4_graph_compiler_manifest)
    manifest, expected_input_bytes = build_manifest(
        graph_artifact_entries=graph_artifact_entries,
        provider_set_key_map_path=provider_set_key_map_path,
        npi_scope=npi_scope.manifest,
        inferred_taxonomy=inferred_taxonomy,
        output_directory=output,
        options=effective_options,
    )
    expected_factor_edges, expected_factor_owners = _manifest_factor_counts(manifest)
    expected_tax_identity = _tax_manifest_expectation(manifest)
    manifest_bytes = _canonical_json_bytes(manifest)
    binding_sha256, provider_map_sha256 = _checkpoint_binding(
        manifest_bytes=manifest_bytes,
        provider_set_key_map_path=Path(manifest["provider_set_key_map_path"]),
    )
    expectation = _CompilerSummaryExpectation(
        input_bytes=expected_input_bytes,
        factor_edges=expected_factor_edges,
        factor_owners=expected_factor_owners,
        options=effective_options,
        tax_identity=expected_tax_identity,
        taxonomy_rule_count=len(manifest["inferred_taxonomy"]["rules"]),
    )
    context = _CompilerRunContext(
        binary=binary,
        output=output,
        manifest=manifest,
        manifest_bytes=manifest_bytes,
        expectation=expectation,
        binding_sha256=binding_sha256,
        provider_map_sha256=provider_map_sha256,
        checkpoint_path=output / PTG2_V4_GRAPH_CHECKPOINT_NAME,
    )
    return context, output_exists


def _compiler_run_files(output: Path, manifest_bytes: bytes) -> _CompilerRunFiles:
    os_module = compiler_override("os", os)
    scratch_token = uuid.uuid4().hex
    run_files = _CompilerRunFiles(
        manifest_path=output.parent / f".{output.name}.{scratch_token}.v4-manifest.json",
        stdout_path=output.parent / f".{output.name}.{scratch_token}.v4-stdout.json",
        stderr_path=output.parent / f".{output.name}.{scratch_token}.v4-stderr.log",
    )
    with run_files.manifest_path.open("xb") as manifest_output:
        manifest_output.write(manifest_bytes)
        manifest_output.flush()
        os_module.fsync(manifest_output.fileno())
    return run_files


async def _emit_checkpoint_reused_progress(
    context: _CompilerRunContext,
    reused: V4GraphCompilationResult,
) -> None:
    emit_progress = compiler_override("_emit_compile_progress", _emit_compile_progress)
    await emit_progress(
        pct=95.0,
        stage_pct=100.0,
        done=context.expectation.factor_edges,
        total=context.expectation.factor_edges,
        unit="factor_edges",
        phase_pct=100.0,
        elapsed_seconds=0.0,
        input_bytes=context.expectation.input_bytes,
        input_factor_edges=context.expectation.factor_edges,
        input_factor_owners=context.expectation.factor_owners,
        checkpoint_reused=True,
        selected_layout=reused.selected_layout,
        block_count=reused.block_count,
        selected_encoded_bytes=reused.selected_encoded_bytes,
        message=(
            "provider graph compile reused complete checkpoint; "
            f"layout={reused.selected_layout}, blocks={reused.block_count}, "
            f"bytes={reused.selected_encoded_bytes}"
        ),
    )


async def _try_reuse_checkpoint(context: _CompilerRunContext) -> V4GraphCompilationResult | None:
    """Validate and reuse a complete checkpoint, or reset the scratch directory."""

    try:
        checkpoint = _load_json_bytes(
            _read_bounded(
                context.checkpoint_path,
                PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES,
                label="completion checkpoint",
            ),
            label="completion checkpoint",
        )
        file_summary = _load_json_bytes(
            _read_bounded(
                context.output / "v4-summary.json",
                PTG2_V4_GRAPH_SUMMARY_MAX_BYTES,
                label="summary file",
            ),
            label="summary file",
        )
        validate_summary = compiler_override("_validate_compiler_summary", _validate_compiler_summary)
        reused = validate_summary(
            file_summary,
            output_directory=context.output,
            expectation=context.expectation,
            allow_checkpoint=True,
        )
        _validate_checkpoint(
            checkpoint,
            validated_result=reused,
            binding_sha256=context.binding_sha256,
            provider_map_sha256=context.provider_map_sha256,
            options=context.expectation.options,
            input_contracts=context.manifest,
        )
        reused = replace(reused, checkpoint_reused=True)
        await _emit_checkpoint_reused_progress(context, reused)
        return reused
    except OSError, RuntimeError, KeyError, TypeError, ValueError:
        shutil.rmtree(context.output)
        _create_compiler_output(context.output)
        return None


async def _await_task_shielded(task: asyncio.Task[None]) -> None:
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue


async def _drain_stderr_task(
    stderr_task: asyncio.Task[None] | None,
    *,
    retrieve_completed: bool,
) -> None:
    if stderr_task is None:
        return
    if stderr_task.done():
        if retrieve_completed:
            with contextlib.suppress(asyncio.CancelledError):
                await stderr_task
        elif not stderr_task.cancelled():
            stderr_task.exception()
        return
    try:
        await asyncio.wait_for(asyncio.shield(stderr_task), timeout=1.0)
    except TimeoutError, asyncio.CancelledError:
        stderr_task.cancel()
        await _await_task_shielded(stderr_task)
        if retrieve_completed:
            with contextlib.suppress(asyncio.CancelledError):
                stderr_task.result()
        elif not stderr_task.cancelled():
            stderr_task.exception()


async def _cleanup_failed_subprocess(
    process: asyncio.subprocess.Process | None,
    stderr_task: asyncio.Task[None] | None,
    *,
    terminate_fn: Any,
    retrieve_completed: bool,
) -> None:
    try:
        if process is not None:
            await _terminate_process_shielded(terminate_fn, process)
    finally:
        await _drain_stderr_task(stderr_task, retrieve_completed=retrieve_completed)


async def _wait_compiler_process(
    process: asyncio.subprocess.Process,
    *,
    progress_state: _CompilerProgressState,
    emit_lock: asyncio.Lock,
    started_at: float,
    expectation: _CompilerSummaryExpectation,
) -> int:
    asyncio_module = compiler_override("asyncio", asyncio)
    while True:
        heartbeat_seconds = compiler_override("PTG2_V4_GRAPH_HEARTBEAT_SECONDS", PTG2_V4_GRAPH_HEARTBEAT_SECONDS)
        try:
            return await asyncio_module.wait_for(
                asyncio_module.shield(process.wait()),
                timeout=heartbeat_seconds,
            )
        except TimeoutError:
            elapsed = time.monotonic() - started_at
            heartbeat_state = replace(
                progress_state,
                elapsed_ms=max(progress_state.elapsed_ms, int(elapsed * 1000)),
            )
            if not progress_state.seq:
                heartbeat_state = replace(
                    heartbeat_state,
                    done=0,
                    total=expectation.factor_edges,
                    unit="factor_edges",
                )
            await _publish_compiler_progress_state(
                heartbeat_state,
                emit_lock=emit_lock,
                input_bytes=expectation.input_bytes,
                input_factor_edges=expectation.factor_edges,
                input_factor_owners=expectation.factor_owners,
                checkpoint_reused=False,
                heartbeat=True,
            )


async def _emit_compile_start_progress(expectation: _CompilerSummaryExpectation) -> None:
    emit_progress = compiler_override("_emit_compile_progress", _emit_compile_progress)
    await emit_progress(
        pct=92.0,
        stage_pct=0.0,
        done=0,
        total=expectation.factor_edges,
        unit="factor_edges",
        phase_pct=0.0,
        elapsed_seconds=0.0,
        input_bytes=expectation.input_bytes,
        input_factor_edges=expectation.factor_edges,
        input_factor_owners=expectation.factor_owners,
        checkpoint_reused=False,
        message=f"compiling provider graph factors; edges={expectation.factor_edges}, bytes={expectation.input_bytes}",
    )


async def _run_compiler_subprocess(
    context: _CompilerRunContext,
    run_files: _CompilerRunFiles,
    *,
    progress_state: _CompilerProgressState,
    started_at: float,
) -> int:
    """Spawn the compiler binary, stream stderr progress, and terminate on interruption."""

    asyncio_module = compiler_override("asyncio", asyncio)
    consume_stderr = compiler_override("_consume_compiler_stderr", _consume_compiler_stderr)
    terminate_fn = compiler_override("_terminate_process", _terminate_process)
    emit_lock = asyncio.Lock()
    process: asyncio.subprocess.Process | None = None
    stderr_task: asyncio.Task[None] | None = None
    await _emit_compile_start_progress(context.expectation)
    with run_files.stdout_path.open("xb") as stdout_output, run_files.stderr_path.open("xb") as stderr_output:
        try:
            process = await asyncio_module.create_subprocess_exec(
                str(context.binary),
                str(run_files.manifest_path),
                stdout=stdout_output,
                stderr=asyncio_module.subprocess.PIPE,
                start_new_session=True,
            )
            if process.stderr is None:
                raise RuntimeError("V4 graph compiler did not expose its progress stream")
            stderr_task = asyncio.create_task(
                consume_stderr(
                    process.stderr,
                    stderr_output,
                    state=progress_state,
                    emit_lock=emit_lock,
                    input_bytes=context.expectation.input_bytes,
                    input_factor_edges=context.expectation.factor_edges,
                    input_factor_owners=context.expectation.factor_owners,
                )
            )
            return_code = await _wait_compiler_process(
                process,
                progress_state=progress_state,
                emit_lock=emit_lock,
                started_at=started_at,
                expectation=context.expectation,
            )
            await stderr_task
            return return_code
        except BaseException as exc:
            await _cleanup_failed_subprocess(
                process,
                stderr_task,
                terminate_fn=terminate_fn,
                retrieve_completed=isinstance(exc, asyncio.CancelledError),
            )
            raise


def _read_authenticated_summary(
    context: _CompilerRunContext,
    run_files: _CompilerRunFiles,
    *,
    return_code: int,
    progress_state: _CompilerProgressState,
) -> Any:
    if return_code != 0:
        error_tail = _read_error_tail(run_files.stderr_path)
        if "resource_admission:" in error_tail:
            raise V4GraphResourceAdmissionError(
                error_tail,
                input_bytes=context.expectation.input_bytes,
                factor_edges=context.expectation.factor_edges,
                factor_owners=context.expectation.factor_owners,
                options=context.expectation.options,
            )
        raise RuntimeError(f"V4 graph compiler exited with status {return_code}: {error_tail}")
    if not progress_state.terminal:
        raise RuntimeError("V4 graph compiler exited without a terminal progress event")
    stdout_summary = _load_json_bytes(
        _read_bounded(run_files.stdout_path, PTG2_V4_GRAPH_SUMMARY_MAX_BYTES, label="stdout summary"),
        label="stdout summary",
    )
    stdout_summary_sha256 = hashlib.sha256(_canonical_json_bytes(stdout_summary)).digest()
    del stdout_summary
    summary_path = context.output / "v4-summary.json"
    if not summary_path.is_file() or summary_path.is_symlink():
        raise RuntimeError("V4 graph compiler did not publish its summary")
    file_summary = _load_json_bytes(
        _read_bounded(summary_path, PTG2_V4_GRAPH_SUMMARY_MAX_BYTES, label="summary file"),
        label="summary file",
    )
    if stdout_summary_sha256 != hashlib.sha256(_canonical_json_bytes(file_summary)).digest():
        raise RuntimeError("V4 graph compiler stdout and summary file disagree")
    return file_summary


async def _emit_compile_complete_progress(
    context: _CompilerRunContext,
    compilation_result: V4GraphCompilationResult,
    *,
    progress_state: _CompilerProgressState,
    elapsed: float,
) -> None:
    emit_progress = compiler_override("_emit_compile_progress", _emit_compile_progress)
    await emit_progress(
        pct=95.0,
        stage_pct=100.0,
        done=progress_state.done,
        total=progress_state.total,
        unit=progress_state.unit,
        phase_pct=100.0,
        elapsed_seconds=elapsed,
        input_bytes=context.expectation.input_bytes,
        input_factor_edges=context.expectation.factor_edges,
        input_factor_owners=context.expectation.factor_owners,
        checkpoint_reused=False,
        selected_layout=compilation_result.selected_layout,
        block_count=compilation_result.block_count,
        selected_encoded_bytes=compilation_result.selected_encoded_bytes,
        compiler_counters=dict(compilation_result.observe),
        message=(
            "provider graph compile complete; "
            f"layout={compilation_result.selected_layout}, "
            f"blocks={compilation_result.block_count}, "
            f"bytes={compilation_result.selected_encoded_bytes}, "
            f"elapsed={elapsed:.1f}s"
        ),
    )


async def _finalize_compiler_outputs(
    context: _CompilerRunContext,
    run_files: _CompilerRunFiles,
    *,
    return_code: int,
    progress_state: _CompilerProgressState,
    started_at: float,
) -> V4GraphCompilationResult:
    """Authenticate compiler outputs, write the checkpoint, and emit completion."""

    file_summary = _read_authenticated_summary(
        context,
        run_files,
        return_code=return_code,
        progress_state=progress_state,
    )
    validate_summary = compiler_override("_validate_compiler_summary", _validate_compiler_summary)
    compilation_result = validate_summary(
        file_summary,
        output_directory=context.output,
        expectation=context.expectation,
    )
    checkpoint = _checkpoint_payload(
        compilation=compilation_result,
        binding_sha256=context.binding_sha256,
        provider_map_sha256=context.provider_map_sha256,
        options=context.expectation.options,
        input_contracts=context.manifest,
    )
    _write_checkpoint(context.checkpoint_path, checkpoint)
    await _emit_compile_complete_progress(
        context,
        compilation_result,
        progress_state=progress_state,
        elapsed=time.monotonic() - started_at,
    )
    return compilation_result


async def compile_provider_graph_v4_rust(
    *,
    graph_artifact_entries: Iterable[Mapping[str, Any]],
    provider_set_key_map_path: str | Path,
    npi_scope: V4GraphNpiScopePreparation,
    inferred_taxonomy: Mapping[str, Any],
    output_directory: str | Path,
    options: Mapping[str, int] | None = None,
    binary_path: str | Path | None = None,
) -> V4GraphCompilationResult:
    """Run the standalone compiler and authenticate every returned artifact."""

    context, output_exists = _prepare_compiler_context(
        graph_artifact_entries=graph_artifact_entries,
        provider_set_key_map_path=provider_set_key_map_path,
        npi_scope=npi_scope,
        inferred_taxonomy=inferred_taxonomy,
        output_directory=output_directory,
        options=options,
        binary_path=binary_path,
    )
    if output_exists:
        reused = await _try_reuse_checkpoint(context)
        if reused is not None:
            return reused
    else:
        _create_compiler_output(context.output)
    run_files = _compiler_run_files(context.output, context.manifest_bytes)
    progress_state = _CompilerProgressState()
    started_at = time.monotonic()
    try:
        return_code = await _run_compiler_subprocess(
            context,
            run_files,
            progress_state=progress_state,
            started_at=started_at,
        )
        return await _finalize_compiler_outputs(
            context,
            run_files,
            return_code=return_code,
            progress_state=progress_state,
            started_at=started_at,
        )
    except BaseException:
        shutil.rmtree(context.output, ignore_errors=True)
        raise
    finally:
        run_files.cleanup()
