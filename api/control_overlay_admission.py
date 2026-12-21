# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Provider Directory and unified address overlay admission conflict rules."""

from __future__ import annotations

import datetime as dt
import os
from typing import Any, Callable

from sqlalchemy import insert, text

from db.models import ImportRun

ENTITY_ADDRESS_IMPORTER = "entity-address-unified"
OVERLAY_BLOCKER_STALE_AFTER = dt.timedelta(minutes=15)

PROVIDER_DIRECTORY_ACQUISITION = "acquisition"
PROVIDER_DIRECTORY_SCOPED_ARTIFACT = "scoped_artifact"
PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT = "scoped_relation_artifact"
PROVIDER_DIRECTORY_SCOPED_SEED = "scoped_seed"
PROVIDER_DIRECTORY_GLOBAL_PROFILE = "global_profile"
PROVIDER_DIRECTORY_EXCLUSIVE = "exclusive"

OperationTuple = tuple[str, frozenset[str], str | None]


def provider_directory_max_active() -> int:
    """Return the configured concurrency cap for Provider Directory acquisitions."""
    raw_limit = os.getenv("HLTHPRT_PROVIDER_DIRECTORY_MAX_ACTIVE", "").strip()
    try:
        configured_limit = int(raw_limit) if raw_limit else None
    except ValueError:
        configured_limit = None
    return configured_limit if configured_limit is not None and configured_limit > 0 else 2


def classified_provider_directory_runs(
    active_runs: list[dict[str, Any]],
    classify_operation: Callable[[dict[str, Any], dict[str, Any] | None], OperationTuple],
) -> tuple[dict[str, Any] | None, list[tuple[dict[str, Any], OperationTuple]]]:
    """Classify active Provider Directory runs or return the first exclusive blocker."""
    classified_runs: list[tuple[dict[str, Any], OperationTuple]] = []
    for active_run in active_runs:
        active_params = active_run.get("params")
        if not isinstance(active_params, dict):
            return active_run, []
        active_metrics = active_run.get("metrics")
        if not isinstance(active_metrics, dict):
            active_metrics = None
        operation = classify_operation(active_params, active_metrics)
        if operation[0] == PROVIDER_DIRECTORY_EXCLUSIVE:
            return active_run, []
        classified_runs.append((active_run, operation))
    return None, classified_runs


def has_provider_directory_operation_conflict(
    requested_operation: OperationTuple,
    active_operation: OperationTuple,
) -> bool:
    """Return whether two classified Provider Directory operations conflict."""
    requested_kind, requested_source_ids, requested_endpoint = requested_operation
    active_kind, active_source_ids, active_endpoint = active_operation
    if requested_endpoint is not None and requested_endpoint == active_endpoint:
        return True
    scoped_artifact_kinds = {
        PROVIDER_DIRECTORY_SCOPED_ARTIFACT,
        PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT,
    }
    profile_conflict_kinds = {
        PROVIDER_DIRECTORY_GLOBAL_PROFILE,
        *scoped_artifact_kinds,
        PROVIDER_DIRECTORY_SCOPED_SEED,
    }
    if "profile_rebuild" in (requested_kind, active_kind):
        return {requested_kind, active_kind} <= {"profile_rebuild", PROVIDER_DIRECTORY_GLOBAL_PROFILE}
    if requested_kind == PROVIDER_DIRECTORY_GLOBAL_PROFILE:
        return active_kind in profile_conflict_kinds
    if active_kind == PROVIDER_DIRECTORY_GLOBAL_PROFILE:
        return requested_kind in {
            *scoped_artifact_kinds,
            PROVIDER_DIRECTORY_SCOPED_SEED,
        }
    if requested_kind == PROVIDER_DIRECTORY_SCOPED_RELATION_ARTIFACT:
        return active_kind == PROVIDER_DIRECTORY_SCOPED_ARTIFACT or not requested_source_ids.isdisjoint(
            active_source_ids
        )
    if requested_kind == PROVIDER_DIRECTORY_SCOPED_ARTIFACT:
        return active_kind in scoped_artifact_kinds or not requested_source_ids.isdisjoint(active_source_ids)
    if requested_kind == PROVIDER_DIRECTORY_SCOPED_SEED:
        return not requested_source_ids.isdisjoint(active_source_ids)
    if active_kind in {
        *scoped_artifact_kinds,
        PROVIDER_DIRECTORY_SCOPED_SEED,
    }:
        return not requested_source_ids.isdisjoint(active_source_ids)
    return not requested_source_ids.isdisjoint(active_source_ids) or requested_endpoint == active_endpoint


def provider_directory_blocking_run(
    params: dict[str, Any],
    active_runs: list[dict[str, Any]],
    *,
    classify_operation: Callable[[dict[str, Any], dict[str, Any] | None], OperationTuple],
    max_active: Callable[[], int] = provider_directory_max_active,
) -> dict[str, Any] | None:
    """Return the first active run that conflicts with the requested operation."""
    if not active_runs:
        return None
    requested_kind, requested_source_ids, requested_endpoint = classify_operation(params, None)
    if requested_kind == PROVIDER_DIRECTORY_EXCLUSIVE:
        return active_runs[0]
    blocking_run, classified_active_runs = classified_provider_directory_runs(active_runs, classify_operation)
    if blocking_run is not None:
        return blocking_run
    active_acquisitions = [
        (active_run, operation)
        for active_run, operation in classified_active_runs
        if operation[0] == PROVIDER_DIRECTORY_ACQUISITION
    ]
    if requested_kind == PROVIDER_DIRECTORY_ACQUISITION and len(active_acquisitions) >= max_active():
        return active_acquisitions[0][0]

    requested_operation = (requested_kind, requested_source_ids, requested_endpoint)
    for active_run, active_operation in classified_active_runs:
        if has_provider_directory_operation_conflict(requested_operation, active_operation):
            return active_run
    return None


def can_replace_address_overlay(
    params: Any,
    classify_operation: Callable[[dict[str, Any], dict[str, Any] | None], OperationTuple],
) -> bool:
    """Return whether a directory run can publish the overlay that address builds read."""
    if not isinstance(params, dict):
        return True
    kind = classify_operation(params, None)[0]
    if kind != PROVIDER_DIRECTORY_EXCLUSIVE:
        return kind == PROVIDER_DIRECTORY_SCOPED_ARTIFACT
    publish_flags = ("publish_artifacts", "publish_after_acquisition", "publish_corroboration")
    return bool(params.get("publish_artifacts_only")) or any(params.get(name) is not False for name in publish_flags)


def first_live_run(
    active_runs: list[dict[str, Any]],
    *,
    oldest_heartbeat: dt.datetime,
    parse_timestamp: Callable[[Any, str], dt.datetime],
) -> dict[str, Any] | None:
    """Return the first run with a recent heartbeat, so a dead worker cannot block another importer forever."""
    for active_run in active_runs:
        heartbeat_at = active_run.get("heartbeat_at")
        if heartbeat_at is None or parse_timestamp(heartbeat_at, "heartbeat_at") >= oldest_heartbeat:
            return active_run
    return None


async def admit_entity_address_run(
    import_row: dict[str, Any],
    *,
    database: Any,
    lock_key: str,
    active_importer_runs: Callable[[Any, str], Any],
    classify_operation: Callable[[dict[str, Any], dict[str, Any] | None], OperationTuple],
    oldest_heartbeat: dt.datetime,
    parse_timestamp: Callable[[Any, str], dt.datetime],
) -> dict[str, Any] | None:
    """Refuse an address build while a directory run may still replace the overlay it reads."""
    async with database.acquire() as connection:
        await connection.scalar(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            lock_key=lock_key,
        )
        directory_runs = await active_importer_runs(connection, "provider-directory-fhir")
        blocking_run = first_live_run(
            [run for run in directory_runs if can_replace_address_overlay(run.get("params"), classify_operation)],
            oldest_heartbeat=oldest_heartbeat,
            parse_timestamp=parse_timestamp,
        )
        if blocking_run:
            return blocking_run
        await connection.status(insert(ImportRun).values(**import_row))
    return None
