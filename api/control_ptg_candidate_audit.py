# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Concurrency scope helpers for wave-fenced ptg-candidate-audit admission."""

from __future__ import annotations

import os
from collections.abc import Awaitable, Callable
from typing import Any


def ptg_candidate_audit_max_active() -> int:
    """Return the configured maximum concurrent distinct candidate-audit runs."""
    raw_limit = os.getenv("HLTHPRT_PTG_CANDIDATE_AUDIT_MAX_ACTIVE", "").strip()
    try:
        configured_limit = int(raw_limit) if raw_limit else None
    except ValueError:
        configured_limit = None
    if configured_limit is None or configured_limit <= 0:
        return 8
    return min(configured_limit, 32)


def ptg_candidate_audit_scope(params: Any) -> tuple[str | None, str | None]:
    """Extract normalized (candidate_run_id, snapshot_id) conflict identity keys."""
    if not isinstance(params, dict):
        return None, None
    candidate_run_id = str(params.get("candidate_run_id") or "").strip() or None
    snapshot_id = str(params.get("snapshot_id") or "").strip() or None
    return candidate_run_id, snapshot_id


def ptg_candidate_audit_blocking_run(
    params: Any,
    active_runs: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Return the first active audit run sharing scope or exhausting the slot cap."""
    if not active_runs:
        return None
    requested_candidate_run_id, requested_snapshot_id = ptg_candidate_audit_scope(params)
    if not requested_candidate_run_id and not requested_snapshot_id:
        return active_runs[0]
    for active_run in active_runs:
        active_candidate_run_id, active_snapshot_id = ptg_candidate_audit_scope(active_run.get("params"))
        if not active_candidate_run_id and not active_snapshot_id:
            return active_run
        if (requested_candidate_run_id and active_candidate_run_id == requested_candidate_run_id) or (
            requested_snapshot_id and active_snapshot_id == requested_snapshot_id
        ):
            return active_run
    if len(active_runs) >= ptg_candidate_audit_max_active():
        return active_runs[0]
    return None


def is_parallel_ptg_candidate_audit_allowed(
    payload: dict[str, Any],
    idempotency_key: str | None,
) -> bool:
    """Return True when a candidate-audit request carries idempotent disjoint scope."""
    params = payload.get("params") if isinstance(payload.get("params"), dict) else payload
    candidate_run_id, snapshot_id = ptg_candidate_audit_scope(params)
    return bool(idempotency_key and (candidate_run_id or snapshot_id) and ptg_candidate_audit_max_active() > 1)


async def wave_fenced_importer_conflict(
    connection: Any,
    import_row: dict[str, Any],
    *,
    importer_name: str,
    idempotency_str: str | None,
    allow_parallel: Callable[[str, dict[str, Any], str | None], bool],
    list_active_runs: Callable[[Any, str], Awaitable[list[dict[str, Any]]]],
    find_earliest_active: Callable[[str], Awaitable[dict[str, Any] | None]],
    recheck_replay: Callable[..., Awaitable[Any]],
) -> dict[str, Any] | None:
    """Return an active conflicting run for one wave-fenced importer request."""
    request_params = import_row.get("params") or {}
    if importer_name == "ptg-candidate-audit" and allow_parallel(importer_name, import_row, idempotency_str):
        active_runs = await list_active_runs(connection, importer_name)
        blocking_run = ptg_candidate_audit_blocking_run(request_params, active_runs)
        if blocking_run is not None:
            await recheck_replay(request_params, blocking_run, connection=connection)
        return blocking_run
    existing_importer = await find_earliest_active(importer_name)
    if existing_importer:
        await recheck_replay(request_params, existing_importer, connection=connection)
        return existing_importer
    active_runs = await list_active_runs(connection, importer_name)
    if active_runs:
        await recheck_replay(request_params, active_runs[0], connection=connection)
        return active_runs[0]
    return None
