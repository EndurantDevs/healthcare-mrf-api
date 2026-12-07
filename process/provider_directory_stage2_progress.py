# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Throttled progress and INFO-log visibility for post-acquisition FHIR Stage 2 work."""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

_DEFAULT_THROTTLE_SECONDS = 15.0

Stage2ProgressCallback = Callable[[str, dict[str, int]], Awaitable[None]]


@dataclass
class _Stage2ProgressState:
    """Mutable per-scope throttle state and monotonic Stage 2 counter ledger."""

    callback: Stage2ProgressCallback
    min_interval_seconds: float = _DEFAULT_THROTTLE_SECONDS
    last_emitted_monotonic: float = 0.0
    last_phase_key: str | None = None
    updates: int = 0
    counters_by_name: dict[str, int] = field(default_factory=dict)

    def should_emit(self, phase_key: str, *, is_forced: bool, now_monotonic: float) -> bool:
        """Report whether this observation crosses a forced transition or throttle window."""
        if is_forced or self.updates == 0 or phase_key != self.last_phase_key:
            return True
        return (now_monotonic - self.last_emitted_monotonic) >= self.min_interval_seconds

    def record_update(
        self,
        phase_key: str,
        counters_by_name: Mapping[str, int] | None,
        now_monotonic: float,
    ) -> dict[str, int]:
        """Advance monotonic integer counters so live progress movement advances progressed_at."""
        self.updates += 1
        self.last_phase_key = phase_key
        self.last_emitted_monotonic = now_monotonic
        self.counters_by_name["stage2_updates"] = self.updates
        if counters_by_name:
            for counter_name, raw_count in counters_by_name.items():
                if type(raw_count) is int and raw_count >= 0:
                    previous_count = self.counters_by_name.get(counter_name, 0)
                    self.counters_by_name[counter_name] = max(previous_count, raw_count)
        return dict(self.counters_by_name)


_STAGE2_PROGRESS: ContextVar[_Stage2ProgressState | None] = ContextVar(
    "provider_directory_stage2_progress",
    default=None,
)


@contextmanager
def stage2_progress_scope(
    callback: Stage2ProgressCallback | None,
    *,
    min_interval_seconds: float = _DEFAULT_THROTTLE_SECONDS,
):
    """Bind an async Stage 2 progress reporter for the enclosed source group."""
    state = (
        _Stage2ProgressState(callback=callback, min_interval_seconds=max(0.0, min_interval_seconds))
        if callback is not None
        else None
    )
    token = _STAGE2_PROGRESS.set(state)
    try:
        yield state
    finally:
        _STAGE2_PROGRESS.reset(token)


def has_stage2_progress_scope() -> bool:
    """Return whether a Stage 2 progress callback is currently bound."""
    return _STAGE2_PROGRESS.get() is not None


async def emit_stage2_progress(
    label: str,
    *,
    phase_key: str | None = None,
    is_forced: bool = False,
    counters_by_name: Mapping[str, int] | None = None,
    logger: logging.Logger | None = None,
    log_message: str | None = None,
) -> None:
    """Publish a throttled Stage 2 sub-phase update and optional concise INFO log line."""
    state = _STAGE2_PROGRESS.get()
    now_monotonic = time.monotonic()
    effective_key = label if phase_key is None else phase_key
    is_emitted = False
    if state is not None and state.should_emit(effective_key, is_forced=is_forced, now_monotonic=now_monotonic):
        snapshot_by_name = state.record_update(effective_key, counters_by_name, now_monotonic)
        await state.callback(label, snapshot_by_name)
        is_emitted = True
    if logger is not None and log_message and (is_forced or is_emitted or state is None):
        logger.info("%s", log_message)


def elapsed_seconds(started_monotonic: float) -> float:
    """Return rounded elapsed wall seconds since started_monotonic."""
    return round(max(0.0, time.monotonic() - started_monotonic), 2)


async def emit_closure_round_start(
    logger: logging.Logger,
    source_label: str,
    dataset_id: str,
    round_number: int,
) -> None:
    """Emit forced Stage 2 progress and INFO log when starting a reference-closure round."""
    await emit_stage2_progress(
        f"reference_closure:round={round_number}",
        is_forced=True,
        counters_by_name={"reference_closure_round": round_number},
        logger=logger,
        log_message=f"{source_label} reference closure round {round_number} starting dataset_id={dataset_id}",
    )


async def emit_closure_round_fetch(
    logger: logging.Logger,
    source_label: str,
    round_number: int,
    missing_count: int,
    attempted_count: int,
) -> None:
    """Emit forced Stage 2 progress and INFO log when fetching missing references in a round."""
    await emit_stage2_progress(
        f"reference_closure:round={round_number}:fetch={missing_count}",
        is_forced=True,
        counters_by_name={
            "reference_closure_round": round_number,
            "reference_closure_attempted": attempted_count,
        },
        logger=logger,
        log_message=(
            f"{source_label} reference closure round {round_number} fetching {missing_count} missing reference(s)"
        ),
    )


@asynccontextmanager
async def track_stage2_step(label: str, dataset_id: str, logger: logging.Logger):
    """Emit forced Stage 2 start progress and log elapsed wall time when the step exits."""
    started_monotonic = time.monotonic()
    await emit_stage2_progress(
        label,
        is_forced=True,
        logger=logger,
        log_message=f"Stage 2 {label} starting dataset_id={dataset_id}",
    )
    yield started_monotonic
    logger.info(
        "Stage 2 %s finished dataset_id=%s elapsed=%.2fs", label, dataset_id, elapsed_seconds(started_monotonic)
    )


def snapshot_active_source_groups(
    active_group_by_key: Mapping[int, Mapping[str, Any]],
    request_snapshot_fn: Callable[[Any], Any],
) -> list[dict[str, Any]]:
    """Return a sorted public snapshot of currently active provider-directory source groups."""
    now_monotonic = time.monotonic()
    group_snapshots: list[dict[str, Any]] = []
    for detail_by_field in active_group_by_key.values():
        group_detail_by_field = {
            field_name: field_val
            for field_name, field_val in detail_by_field.items()
            if field_name not in {"started_monotonic", "resource_started_monotonic", "_request_state_source"}
        }
        if (request_state := detail_by_field.get("_request_state_source")) is not None and (
            request_stats := request_snapshot_fn(request_state)
        ) is not None:
            group_detail_by_field["http_requests"] = request_stats
        group_detail_by_field["elapsed_seconds"] = int(now_monotonic - detail_by_field["started_monotonic"])
        if detail_by_field.get("resource_started_monotonic") is not None:
            group_detail_by_field["resource_elapsed_seconds"] = int(
                now_monotonic - detail_by_field["resource_started_monotonic"]
            )
        group_snapshots.append(group_detail_by_field)
    return sorted(
        group_snapshots,
        key=lambda group_detail: (
            str(group_detail.get("sample_org_name") or ""),
            str(group_detail.get("sample_plan_name") or ""),
            str(group_detail.get("sample_source_id") or ""),
        ),
    )


def update_active_group_stage2(
    active_group_by_key: dict[int, dict[str, Any]],
    group_key: int,
    source_records: list[dict[str, Any]],
    label: str,
    *,
    now_iso: str,
    now_monotonic: float,
    counters_by_name: dict[str, int],
    incoming_counters_by_name: Mapping[str, int],
) -> None:
    """Update the active source group's Stage 2 label and monotonic progress counters in place."""
    group_by_field = active_group_by_key.get(group_key)
    if group_by_field is None and source_records:
        sample_record = source_records[0]
        source_ids = sorted(str(rec["source_id"]) for rec in source_records if rec.get("source_id"))
        group_by_field = {
            "source_ids": source_ids[:10],
            "source_count": len(source_ids),
            "sample_source_id": sample_record.get("source_id"),
            "sample_org_name": sample_record.get("org_name"),
            "sample_plan_name": sample_record.get("plan_name"),
            "api_base": sample_record.get("canonical_api_base") or sample_record.get("api_base"),
            "current_resource": None,
            "current_resources": [],
            "started_at": now_iso,
            "started_monotonic": now_monotonic,
            "resource_started_at": None,
            "resource_started_monotonic": None,
        }
        active_group_by_key[group_key] = group_by_field
    if group_by_field is not None:
        if group_by_field.get("current_resource") != label:
            group_by_field["resource_started_at"] = now_iso
            group_by_field["resource_started_monotonic"] = now_monotonic
        group_by_field["current_resource"] = label
        group_by_field["current_resources"] = []
    counters_by_name["stage2_updates"] = counters_by_name.get("stage2_updates", 0) + 1
    for counter_name, counter_value in incoming_counters_by_name.items():
        if counter_name != "stage2_updates" and type(counter_value) is int and counter_value >= 0:
            counters_by_name[counter_name] = max(counters_by_name.get(counter_name, 0), counter_value)


def build_group_stage2_callback(
    *,
    has_callback: bool,
    progress_lock: Any,
    active_group_by_key: dict[int, dict[str, Any]],
    group_key: int,
    source_records: list[dict[str, Any]],
    counters_by_name: dict[str, int],
    now_iso_fn: Callable[[], str],
    report_progress_fn: Callable[..., Awaitable[None]],
) -> Stage2ProgressCallback | None:
    """Construct a locked Stage 2 callback that mirrors updates into active_source_groups."""
    if not has_callback:
        return None

    async def _report_stage2(label: str, incoming_by_name: dict[str, int]) -> None:
        async with progress_lock:
            update_active_group_stage2(
                active_group_by_key,
                group_key,
                source_records,
                label,
                now_iso=now_iso_fn(),
                now_monotonic=time.monotonic(),
                counters_by_name=counters_by_name,
                incoming_counters_by_name=incoming_by_name,
            )
        await report_progress_fn(force=True)

    return _report_stage2


def merged_progress_counters(
    counts_by_resource: Mapping[str, int],
    completed_groups: int,
    total_groups: int,
    details_by_field: Any,
) -> dict[str, int]:
    """Combine base import counters with any monotonic Stage 2 sub-phase counters."""
    counter_by_name = {
        "resource_rows_written": sum(counts_by_resource.values()),
        "source_groups_completed": completed_groups,
        "source_groups_total": total_groups,
    }
    stage2_by_name = details_by_field.get("stage2_counters") if isinstance(details_by_field, Mapping) else None
    if isinstance(stage2_by_name, Mapping):
        counter_by_name.update(stage2_by_name)
    return counter_by_name


__all__ = [
    "Stage2ProgressCallback",
    "build_group_stage2_callback",
    "elapsed_seconds",
    "emit_closure_round_fetch",
    "emit_closure_round_start",
    "emit_stage2_progress",
    "has_stage2_progress_scope",
    "merged_progress_counters",
    "snapshot_active_source_groups",
    "stage2_progress_scope",
    "track_stage2_step",
    "update_active_group_stage2",
]
