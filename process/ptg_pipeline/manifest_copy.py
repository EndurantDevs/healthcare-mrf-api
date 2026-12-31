# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PTG2 manifest COPY execution, progress tracking, source import locks, and scratch cleanup."""

from __future__ import annotations

import asyncio
import json
import shutil
import threading
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from db.connection import db
from process.ptg_parts.artifacts import resolve_ptg2_artifact_dir
from process.ptg_parts.config import (
    PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS,
    PTG2_MANIFEST_DIRECT_COPY_TASKS_ENV,
    PTG2_SOURCE_IMPORT_LOCK_ENABLED_ENV,
    _env_bool,
    _env_int,
    _is_postgres_binary_v3_arch,
    _ptg2_snapshot_arch_from_env,
)
from process.ptg_parts.copy_load import _collect_manifest_copy_entries, _copy_manifest_paths
from process.ptg_parts.live_progress import write_live_progress
from process.ptg_parts.progress import _scale_stage_progress_pct
from process.ptg_parts.ptg2_manifest_publish import (
    _copy_price_atom_file,
    _copy_price_atom_member_file,
    _copy_price_set_summary_file,
    _ptg2_manifest_support_stage_table,
)
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_pipeline.artifact_handoff import _ptg2_existing_manifest_copy_paths
from process.ptg_pipeline.compat import ptg_attr, ptg_logger, ptg_override


def _emit_ptg2_publish_progress(
    publish_step: str,
    *,
    completed_steps: int,
    total_steps: int,
    message_text: str | None = None,
    stage_start_pct: float = 92.0,
    stage_end_pct: float = 99.0,
    **progress_details: Any,
) -> None:
    total_steps = max(int(total_steps or 1), 1)
    completed_steps = max(0, min(int(completed_steps), total_steps))
    phase_pct = (completed_steps / total_steps) * 100.0
    progress_pct = ptg_override("_scale_stage_progress_pct", _scale_stage_progress_pct)(
        phase_pct, stage_start_pct, stage_end_pct
    )
    progress_message = message_text or f"publishing {publish_step}"
    progress_payload_dict = {
        "phase": f"publishing: {publish_step}"[:128],
        "unit": "publish_steps",
        "done": completed_steps,
        "total": total_steps,
        "pct": progress_pct,
        "phase_pct": phase_pct,
        "message": progress_message,
        "detail": progress_message,
        "source": "ptg2-publish-progress",
        "confidence": "live",
        "publish_step": publish_step,
        **{
            detail_key: detail_value
            for detail_key, detail_value in progress_details.items()
            if detail_value is not None
        },
    }
    try:
        ptg_override("write_live_progress", write_live_progress)(**progress_payload_dict)
    except Exception:
        ptg_logger().debug("Failed to write PTG2 publish live progress", exc_info=True)


class _PTG2V4PublicationProgress:
    """Expose measured V4 publication work without hiding compiler progress."""

    _PCT_LOWER_BOUND_BY_STAGE = {
        "price preparation and publication": 91.25,
        "finalizer": 91.25,
        "price key map export": 91.5,
        "dictionary publication": 91.5,
        "provider set key export": 91.75,
        "provider graph conversion": 95.0,
        "serving block publication": 95.25,
        "provider graph publication": 95.25,
        "price publication": 95.25,
        "source witness publication": 95.25,
        "mapping summary": 96.0,
        "audit publication": 96.5,
        "snapshot seal": 97.0,
    }
    _POST_COMPILE_STAGES = frozenset(
        stage_name for stage_name, pct_lower_bound in _PCT_LOWER_BOUND_BY_STAGE.items() if pct_lower_bound >= 95.0
    )

    def __init__(self) -> None:
        self._event_count = 0
        self._pct_lower_bound = 91.25
        self._post_compile = False
        self._counters_by_stage: dict[str, dict[str, int]] = {}

    def _retain_counters(
        self,
        stage_name: str,
        counters_by_name: Mapping[str, int],
    ) -> dict[str, int]:
        retained_by_name = self._counters_by_stage.setdefault(stage_name, {})
        for raw_name, raw_counter in counters_by_name.items():
            counter_value = int(raw_counter)
            if counter_value >= 0:
                counter_name = str(raw_name)
                retained_by_name[counter_name] = max(
                    retained_by_name.get(counter_name, 0),
                    counter_value,
                )
        aggregate_by_name: dict[str, int] = {}
        for stage_counters in self._counters_by_stage.values():
            for counter_name, counter_value in stage_counters.items():
                aggregate_by_name[counter_name] = aggregate_by_name.get(counter_name, 0) + counter_value
        return aggregate_by_name

    def observe(
        self,
        stage_name: str,
        counters_by_name: Mapping[str, int],
    ) -> None:
        """Persist one exact publication observation under the proper stage fence."""

        normalized_stage_name = str(stage_name or "publication").strip()
        normalized_stage_name = normalized_stage_name or "publication"
        aggregate_by_name = self._retain_counters(
            normalized_stage_name,
            counters_by_name,
        )
        self._event_count += 1
        self._post_compile = self._post_compile or normalized_stage_name in self._POST_COMPILE_STAGES
        self._pct_lower_bound = max(
            self._pct_lower_bound,
            self._PCT_LOWER_BOUND_BY_STAGE.get(
                normalized_stage_name,
                self._pct_lower_bound,
            ),
        )
        aggregate_by_name["publication_progress_events"] = self._event_count
        self._write_progress(normalized_stage_name, aggregate_by_name)

    def _write_progress(
        self,
        stage_name: str,
        counters_by_name: Mapping[str, int],
    ) -> None:
        """Write the current measured lower bound without inventing a total."""

        progress_message = f"publishing PTG snapshot: {stage_name}; measured events={self._event_count}"
        try:
            ptg_override("write_live_progress", write_live_progress)(
                phase=f"publishing: snapshot {stage_name}"[:128],
                stage_id=("ptg2_v4_publication" if self._post_compile else "ptg2_v4_precompile"),
                stage_ordinal=6 if self._post_compile else 4,
                unit="publication_events",
                basis="semantic_work",
                denominator_state="lower_bound",
                done=self._event_count,
                total=None,
                work_done=self._event_count,
                work_total=None,
                pct=None,
                pct_lower_bound=self._pct_lower_bound,
                phase_pct=None,
                stage_pct=None,
                eta_seconds=None,
                message=progress_message,
                detail=progress_message,
                source="ptg2-v4-publication-progress",
                confidence="measured",
                publication_stage=stage_name,
                counters=dict(counters_by_name),
            )
        except Exception:
            ptg_logger().debug(
                "Failed to write measured PTG V4 publication progress",
                exc_info=True,
            )


def _copy_file_row_count(copy_file_entry: dict[str, Any]) -> int:
    try:
        return int(copy_file_entry.get("row_count") or 0)
    except TypeError, ValueError:
        return 0


def _collect_manifest_copy_files(
    successful_files: list[dict[str, Any]],
    copy_kinds: list[str],
) -> tuple[dict[str, list[Path]], dict[str, int]]:
    copy_files_by_kind: dict[str, list[Path]] = {kind: [] for kind in copy_kinds}
    emitted_rows_by_kind: dict[str, int] = {kind: 0 for kind in copy_kinds}
    for file_summary in successful_files:
        summary_payload = file_summary.get("summary") if isinstance(file_summary, dict) else None
        manifest_payload = summary_payload.get("manifest") if isinstance(summary_payload, dict) else None
        copy_files = manifest_payload.get("copy_files") if isinstance(manifest_payload, dict) else None
        if not isinstance(copy_files, dict):
            continue
        for kind in copy_kinds:
            for copy_file_entry in copy_files.get(kind) or []:
                if not isinstance(copy_file_entry, dict):
                    continue
                raw_path = str(copy_file_entry.get("path") or "").strip()
                if not raw_path:
                    continue
                copy_files_by_kind[kind].append(Path(raw_path))
                emitted_rows_by_kind[kind] += ptg_override("_copy_file_row_count", _copy_file_row_count)(
                    copy_file_entry
                )
    return copy_files_by_kind, emitted_rows_by_kind


def _count_manifest_copy_sources(
    successful_files: list[dict[str, Any]],
    copy_kinds: Sequence[str],
    *,
    require_complete_sources: bool = False,
) -> dict[str, int]:
    """Count logical scanner sources, independent of worker/rotation shards."""

    ordered_kinds = tuple(copy_kinds)
    required_kinds = set(ordered_kinds)
    source_count_by_kind = {kind: 0 for kind in ordered_kinds}
    for file_index, file_summary in enumerate(successful_files):
        summary_payload, manifest_payload = ptg_override("_manifest_summary_payloads", _manifest_summary_payloads)(
            file_summary
        )
        copy_files_by_kind = manifest_payload.get("copy_files") if isinstance(manifest_payload, dict) else None
        if not isinstance(copy_files_by_kind, dict):
            copy_files_by_kind = {}
        present_kinds: set[str] = set()
        for kind in ordered_kinds:
            if any(
                isinstance(entry, dict) and str(entry.get("path") or "").strip()
                for entry in (copy_files_by_kind.get(kind) or ())
            ):
                present_kinds.add(kind)
                source_count_by_kind[kind] += 1
        serving_rows = ptg_override("_manifest_serving_row_count", _manifest_serving_row_count)(
            summary_payload,
            manifest_payload,
        )
        if require_complete_sources and (present_kinds or serving_rows > 0) and present_kinds != required_kinds:
            source_label = str(file_summary.get("url") or file_summary.get("file_id") or f"index {file_index}")
            missing_kinds = sorted(required_kinds - present_kinds)
            raise RuntimeError(
                "strict V3 scanner source "
                f"{source_label!r} omitted required price COPY artifacts: " + ", ".join(missing_kinds)
            )
    return source_count_by_kind


def _manifest_summary_payloads(
    file_summary: Mapping[str, Any],
) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    summary_payload = file_summary.get("summary")
    if not isinstance(summary_payload, Mapping):
        return {}, {}
    manifest_payload = summary_payload.get("manifest")
    return (
        summary_payload,
        manifest_payload if isinstance(manifest_payload, Mapping) else {},
    )


def _manifest_serving_row_count(
    summary_payload: Mapping[str, Any],
    manifest_payload: Mapping[str, Any],
) -> int:
    try:
        return int(manifest_payload.get("serving_rows") or summary_payload.get("serving_rates") or 0)
    except TypeError, ValueError:
        return 0


def _pending_strict_v3_copy_entries(
    successful_files: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Register every strict-V3 scratch file for import-level failure cleanup."""

    return ptg_override("_collect_manifest_copy_entries", _collect_manifest_copy_entries)(
        successful_files,
        (
            "serving_run",
            "serving_code_dictionary",
            "source_audit_witness",
            "provider_set_metadata",
            "price_atom",
            "price_set_atom",
            "price_set_summary",
        ),
    )


@dataclass
class _ManifestCopyProgress:
    kind: str
    target_table: str
    completed_steps_before_copy: int
    total_steps: int
    input_file_count: int
    input_bytes: int
    started_at: float
    progress_by_field: dict[str, Any]
    lock: threading.Lock

    def _report_copied_bytes(self, byte_count: int) -> None:
        if byte_count <= 0:
            return
        with self.lock:
            self.progress_by_field["copied_bytes"] += int(byte_count)
            now = ptg_attr("_ptg2_monotonic")()
            if (
                self.progress_by_field["copied_bytes"] <= self.progress_by_field["last_emitted_bytes"]
                or now < self.progress_by_field["next_progress_at"]
            ):
                return
            copied_bytes = self.progress_by_field["copied_bytes"]
            self.progress_by_field["last_emitted_bytes"] = copied_bytes
            self.progress_by_field["next_progress_at"] = now + ptg_attr("_PTG2_PUBLISH_PROGRESS_INTERVAL_SECONDS")
            elapsed_seconds = max(now - self.started_at, 0.0)
            ptg_override("_emit_ptg2_publish_progress", _emit_ptg2_publish_progress)(
                f"copying {self.kind}",
                completed_steps=self.completed_steps_before_copy,
                total_steps=self.total_steps,
                stage_start_pct=92.0,
                stage_end_pct=95.0,
                message_text=(
                    f"copied {copied_bytes} of {self.input_bytes} {self.kind} byte(s) into {self.target_table}"
                ),
                copy_kind=self.kind,
                target_table=self.target_table,
                input_files=self.input_file_count,
                input_bytes=self.input_bytes,
                direct_to_copy=True,
                counters={
                    "manifest_copy_bytes": copied_bytes,
                    "manifest_copy_total_bytes": self.input_bytes,
                },
                throughput={"bytes_per_second": (copied_bytes / elapsed_seconds if elapsed_seconds > 0 else None)},
            )


def _manifest_copy_task_count() -> int:
    return max(
        ptg_override("_env_int", _env_int)(
            PTG2_MANIFEST_DIRECT_COPY_TASKS_ENV,
            ptg_override("PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS", PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS),
        ),
        1,
    )


def _emit_manifest_copy_start(
    progress: _ManifestCopyProgress,
    *,
    emitted_rows: int | None,
    copy_tasks: int,
) -> None:
    ptg_override("_emit_ptg2_publish_progress", _emit_ptg2_publish_progress)(
        f"copying {progress.kind}",
        completed_steps=progress.completed_steps_before_copy,
        total_steps=progress.total_steps,
        stage_start_pct=92.0,
        stage_end_pct=95.0,
        message_text=(f"copying {progress.kind} worker files into {progress.target_table}"),
        copy_kind=progress.kind,
        target_table=progress.target_table,
        input_files=progress.input_file_count,
        emitted_rows=emitted_rows,
        direct_to_copy=True,
        copy_tasks=min(copy_tasks, max(progress.input_file_count, 1)),
    )


def _completed_manifest_copy_result(
    progress: _ManifestCopyProgress,
    *,
    emitted_rows: int | None,
    copy_tasks: int,
) -> dict[str, Any]:
    elapsed_seconds = ptg_attr("_ptg2_monotonic")() - progress.started_at
    row_count = int(emitted_rows or 0)
    bounded_copy_tasks = min(
        copy_tasks,
        max(progress.input_file_count, 1),
    )
    ptg_override("_emit_ptg2_publish_progress", _emit_ptg2_publish_progress)(
        f"copied {progress.kind}",
        completed_steps=progress.completed_steps_before_copy + 1,
        total_steps=progress.total_steps,
        stage_start_pct=92.0,
        stage_end_pct=95.0,
        message_text=(f"copied {row_count} {progress.kind} row(s) into {progress.target_table}"),
        copy_kind=progress.kind,
        target_table=progress.target_table,
        input_files=progress.input_file_count,
        input_bytes=progress.input_bytes,
        input_rows=row_count,
        output_rows=row_count,
        dropped_rows=0,
        counters={
            "manifest_copy_bytes": progress.progress_by_field["copied_bytes"],
            "manifest_copy_total_bytes": progress.input_bytes,
            "manifest_copy_rows": row_count,
        },
        direct_to_copy=True,
        copy_tasks=bounded_copy_tasks,
        elapsed_seconds=elapsed_seconds,
    )
    return {
        "kind": progress.kind,
        "input_files": progress.input_file_count,
        "input_bytes": progress.input_bytes,
        "input_rows": row_count,
        "output_rows": row_count,
        "dropped_rows": 0,
        "direct_to_copy": True,
        "copy_tasks": bounded_copy_tasks,
        "elapsed_seconds": elapsed_seconds,
        "rows_per_second": (row_count / elapsed_seconds if elapsed_seconds > 0 else None),
        "bytes_per_second": (progress.input_bytes / elapsed_seconds if elapsed_seconds > 0 else None),
    }


async def _copy_manifest_files_direct_with_progress(
    kind: str,
    *,
    target_table: str,
    input_paths: list[Path],
    copy_func,
    completed_steps_before_copy: int,
    total_steps: int,
    emitted_rows: int | None,
) -> dict[str, Any]:
    """Copy manifest worker files, emit progress, and return throughput metrics."""

    existing_paths = ptg_override("_ptg2_existing_manifest_copy_paths", _ptg2_existing_manifest_copy_paths)(input_paths)
    input_bytes = sum(input_path.stat().st_size for input_path in existing_paths)
    copy_started_at = ptg_attr("_ptg2_monotonic")()
    progress = ptg_override("_ManifestCopyProgress", _ManifestCopyProgress)(
        kind=kind,
        target_table=target_table,
        completed_steps_before_copy=completed_steps_before_copy,
        total_steps=total_steps,
        input_file_count=len(existing_paths),
        input_bytes=input_bytes,
        started_at=copy_started_at,
        progress_by_field={
            "copied_bytes": 0,
            "last_emitted_bytes": 0,
            "next_progress_at": (copy_started_at + ptg_attr("_PTG2_PUBLISH_PROGRESS_INTERVAL_SECONDS")),
        },
        lock=ptg_override("threading", threading).Lock(),
    )
    copy_tasks = ptg_override("_manifest_copy_task_count", _manifest_copy_task_count)()
    ptg_override("_emit_manifest_copy_start", _emit_manifest_copy_start)(
        progress,
        emitted_rows=emitted_rows,
        copy_tasks=copy_tasks,
    )
    await ptg_override("_copy_manifest_paths", _copy_manifest_paths)(
        existing_paths,
        target_table=target_table,
        copy_func=copy_func,
        progress_callback=progress._report_copied_bytes,
        copy_tasks=copy_tasks,
    )
    return ptg_override("_completed_manifest_copy_result", _completed_manifest_copy_result)(
        progress,
        emitted_rows=emitted_rows,
        copy_tasks=copy_tasks,
    )


def _cleanup_manifest_copy_paths(
    copy_files_by_kind: dict[str, list[Path]],
    *,
    cleanup_empty_siblings: bool = True,
) -> None:
    for copy_file_paths in copy_files_by_kind.values():
        for copy_file_path in copy_file_paths:
            base_copy_path = ptg_override("_manifest_copy_base_path", _manifest_copy_base_path)(copy_file_path)
            try:
                copy_file_path.unlink(missing_ok=True)
            except Exception:
                ptg_logger().debug(
                    "Failed to remove PTG2 manifest merge file %s",
                    copy_file_path,
                    exc_info=True,
                )
            if cleanup_empty_siblings:
                ptg_override("_cleanup_empty_manifest_copy_siblings", _cleanup_empty_manifest_copy_siblings)(
                    base_copy_path
                )


def _cleanup_manifest_copy_entries(
    copy_entries_by_kind: Mapping[str, Sequence[Mapping[str, Any]]],
) -> None:
    paths_by_kind = {
        str(kind): [Path(str(entry.get("path"))) for entry in entries if entry.get("path")]
        for kind, entries in copy_entries_by_kind.items()
    }
    run_directories = {
        path.parent
        for paths in paths_by_kind.values()
        for path in paths
        if path.parent.name.startswith("ptg2-v3-runs-")
    }
    ptg_override("_cleanup_manifest_copy_paths", _cleanup_manifest_copy_paths)(paths_by_kind)
    for run_directory in run_directories:
        shutil.rmtree(run_directory, ignore_errors=True)


def _cleanup_strict_v3_graph_artifacts(artifacts: Mapping[str, Any]) -> None:
    """Remove import-only graph files after they are durable in PostgreSQL."""

    artifact_root = (ptg_override("resolve_ptg2_artifact_dir", resolve_ptg2_artifact_dir)() / "serving").resolve()
    parent_directories: set[Path] = set()
    for entry in artifacts.get("sidecars") or ():
        if not isinstance(entry, Mapping):
            continue
        raw_path = str(entry.get("path") or "").strip()
        if not raw_path or "://" in raw_path:
            continue
        path = Path(raw_path).resolve()
        try:
            path.relative_to(artifact_root)
        except ValueError:
            ptg_logger().warning(
                "Refusing to remove PTG graph artifact outside %s: %s",
                artifact_root,
                path,
            )
            continue
        try:
            path.unlink(missing_ok=True)
        except OSError:
            ptg_logger().warning("Failed to remove imported PTG graph artifact %s", path, exc_info=True)
            continue
        parent_directories.add(path.parent)
    for directory in sorted(parent_directories, key=lambda value: len(value.parts), reverse=True):
        current = directory
        while current != artifact_root:
            try:
                current.rmdir()
            except OSError:
                break
            current = current.parent


@asynccontextmanager
async def _ptg2_source_import_lock(source_key: str):
    """Serialize full imports for one source without holding a SQL transaction."""

    if not ptg_override("_env_bool", _env_bool)(PTG2_SOURCE_IMPORT_LOCK_ENABLED_ENV, True):
        yield
        return
    db_handle = ptg_override("db", db)
    if db_handle.engine is None:
        await db_handle.connect()
    engine = db_handle.engine
    assert engine is not None
    lock_name = f"ptg2_source_import_v1:{source_key}"
    async with engine.connect() as connection:
        while True:
            lock_query_result = await connection.execute(
                ptg_override("db", db).text("SELECT pg_try_advisory_lock(hashtextextended(:lock_name, 0))"),
                {"lock_name": lock_name},
            )
            acquired = bool(lock_query_result.scalar())
            await connection.commit()
            if acquired:
                break
            ptg_override("write_live_progress", write_live_progress)(
                phase="waiting for source import",
                pct=1,
                message="waiting for another import of this source to finish",
            )
            await asyncio.sleep(5)
        try:
            yield
        finally:
            await connection.execute(
                ptg_override("db", db).text("SELECT pg_advisory_unlock(hashtextextended(:lock_name, 0))"),
                {"lock_name": lock_name},
            )
            await connection.commit()


def _manifest_copy_base_path(copy_file_path: Path) -> Path:
    name = copy_file_path.name
    copy_suffix_index = name.find(".copy")
    if copy_suffix_index < 0:
        return copy_file_path
    return copy_file_path.with_name(name[: copy_suffix_index + len(".copy")])


def _cleanup_empty_manifest_copy_siblings(copy_path: Path) -> None:
    for pattern in (
        f"{copy_path.name}.worker*",
        f"{copy_path.name}.provider_refs.worker*",
    ):
        for worker_copy_path in copy_path.parent.glob(pattern):
            try:
                if worker_copy_path.is_file() and worker_copy_path.stat().st_size == 0:
                    worker_copy_path.unlink(missing_ok=True)
            except Exception:
                ptg_logger().debug(
                    "Failed to remove empty PTG2 manifest worker copy file %s",
                    worker_copy_path,
                    exc_info=True,
                )


def _cleanup_manifest_copy_family(copy_path: Path) -> None:
    for family_path in (copy_path, *copy_path.parent.glob(f"{copy_path.name}*")):
        try:
            if family_path.is_file():
                family_path.unlink(missing_ok=True)
        except Exception:
            ptg_logger().debug(
                "Failed to remove PTG2 manifest copy file %s",
                family_path,
                exc_info=True,
            )


async def _merge_ptg2_manifest_files(
    *,
    successful_files: list[dict[str, Any]],
    manifest_stage_table: str,
) -> dict[str, Any]:
    """Merge validated per-source price COPY families into the shared stage."""

    if ptg_override("_is_postgres_binary_v3_arch", _is_postgres_binary_v3_arch)(
        ptg_override("_ptg2_snapshot_arch_from_env", _ptg2_snapshot_arch_from_env)()
    ):
        copy_kinds = ("price_atom", "price_set_atom", "price_set_summary")
        copy_files_by_kind, emitted_rows_by_kind = ptg_override(
            "_collect_manifest_copy_files", _collect_manifest_copy_files
        )(
            successful_files,
            list(copy_kinds),
        )
        try:
            source_files_by_kind = ptg_override("_count_manifest_copy_sources", _count_manifest_copy_sources)(
                successful_files,
                copy_kinds,
                require_complete_sources=True,
            )
            return await ptg_override("_copy_strict_v3_price_files", _copy_strict_v3_price_files)(
                copy_kinds,
                copy_files_by_kind,
                emitted_rows_by_kind,
                source_files_by_kind,
                manifest_stage_table,
            )
        finally:
            ptg_override("_cleanup_manifest_copy_paths", _cleanup_manifest_copy_paths)(copy_files_by_kind)
    raise RuntimeError("only postgres_binary_v3 PTG imports are supported")


def _cleanup_copied_manifest_kind(
    kind: str,
    copy_files_by_kind: dict[str, list[Path]],
    copy_kinds: Sequence[str],
) -> None:
    """Release exact copied files while retaining every later family's input."""
    retained_paths = {
        path.resolve()
        for remaining_kind in copy_kinds[copy_kinds.index(kind) + 1 :]
        for path in copy_files_by_kind[remaining_kind]
    }
    ptg_override("_cleanup_manifest_copy_paths", _cleanup_manifest_copy_paths)(
        {kind: [path for path in copy_files_by_kind[kind] if path.resolve() not in retained_paths]},
        cleanup_empty_siblings=False,
    )


async def _copy_strict_v3_price_files(
    copy_kinds: tuple[str, ...],
    copy_files_by_kind: dict[str, list[Path]],
    emitted_rows_by_kind: dict[str, int],
    source_files_by_kind: dict[str, int],
    manifest_stage_table: str,
) -> dict[str, Any]:
    if len(set(source_files_by_kind.values())) > 1:
        raise RuntimeError(
            "strict V3 price COPY artifact source counts disagree: " + json.dumps(source_files_by_kind, sort_keys=True)
        )
    if not any(copy_files_by_kind.values()):
        return {
            "enabled": False,
            "reason": "no_strict_v3_price_copy_files",
            "source_files_by_kind": source_files_by_kind,
        }
    missing_kinds = [kind for kind in copy_kinds if not copy_files_by_kind[kind]]
    if missing_kinds:
        raise RuntimeError("strict V3 scanner omitted required price COPY artifacts: " + ", ".join(missing_kinds))
    target_by_kind = {
        kind: ptg_override("_ptg2_manifest_support_stage_table", _ptg2_manifest_support_stage_table)(
            manifest_stage_table, kind
        )
        for kind in copy_kinds
    }
    copy_func_by_kind = {
        "price_atom": ptg_override("_copy_price_atom_file", _copy_price_atom_file),
        "price_set_atom": ptg_override("_copy_price_atom_member_file", _copy_price_atom_member_file),
        "price_set_summary": ptg_override("_copy_price_set_summary_file", _copy_price_set_summary_file),
    }
    copy_report_map: dict[str, Any] = {
        "enabled": True,
        "strict_v3_price_only": True,
        "kinds": {},
        "emitted_rows": emitted_rows_by_kind,
        "source_files_by_kind": source_files_by_kind,
    }
    active_kinds = [kind for kind in copy_kinds if copy_files_by_kind[kind]]
    for completed_steps, kind in enumerate(active_kinds):
        copy_report_map["kinds"][kind] = await ptg_override(
            "_copy_manifest_files_direct_with_progress", _copy_manifest_files_direct_with_progress
        )(
            kind,
            target_table=target_by_kind[kind],
            input_paths=copy_files_by_kind[kind],
            copy_func=copy_func_by_kind[kind],
            completed_steps_before_copy=completed_steps,
            total_steps=max(len(active_kinds), 1),
            emitted_rows=emitted_rows_by_kind.get(kind),
        )
        ptg_override("_cleanup_copied_manifest_kind", _cleanup_copied_manifest_kind)(
            kind, copy_files_by_kind, active_kinds
        )
    copy_report_map["direct_to_copy"] = True
    ptg_override("_emit_screen_line", _emit_screen_line)(
        f"PTG2_STRICT_V3_PRICE_COPY\t{json.dumps(copy_report_map, sort_keys=True)}"
    )
    return copy_report_map
