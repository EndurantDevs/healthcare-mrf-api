# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity wave observation, timeout limits, and guarded transactions."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncGenerator, Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_control_custody as profile_control_custody
from process.importers.provider_directory.capacity.geometry import (
    _PROFILE_CAPACITY_MUTATION_WINDOW,
    _provider_directory_profile_capacity_admission,
)
from process.importers.provider_directory.capacity.wal_budget import (
    _profile_capacity_mutation_window,
    _provider_directory_profile_capacity_relation_bytes,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.publication import _ProviderDirectoryProfileCapacityAdmission
from process.provider_directory_profile_capacity_attestation import ProviderDirectoryCapacityLeaseError

__all__ = (
    "_PROFILE_CAPACITY_SETTINGS_SQL",
    "_PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS",
    "_apply_provider_directory_profile_capacity_settings",
    "_attach_profile_capacity_owned_captures",
    "_emit_profile_capacity_observation",
    "_observe_profile_capacity_wave",
    "_profile_capacity_expected_settings",
    "_profile_capacity_observation_measurement",
    "_profile_capacity_observation_sample",
    "_profile_capacity_observed_settings",
    "_profile_capacity_remaining_ms",
    "_profile_capacity_timeouts",
    "_provider_directory_profile_capacity_status",
    "_provider_directory_profile_capacity_transaction",
    "_set_profile_capacity_limits",
)


_PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS = (
    "cutover_actual_hash",
    "cutover_wal_bytes",
    "target_wal_start_lsn",
    "wal_observed_lsn",
    "evidence_target_bytes_before",
    "evidence_target_bytes_after",
    "evidence_target_growth_bytes",
    "profile_target_bytes_before",
    "profile_target_bytes_after",
    "profile_target_growth_bytes",
)


async def _profile_capacity_observation_sample(
    relation_refs_by_name: Mapping[str, str],
    *,
    wal_start_lsn: str | None = None,
) -> dict[str, Any]:
    """Read clone-local WAL, delayed temp, and relation counters once."""
    wal_lsn = await monolith_attr("_profile_delta_target_wal_start_lsn")()
    wal_bytes = int(
        await monolith_override("db", db).scalar(
            "SELECT pg_wal_lsn_diff(CAST(CAST(:wal_lsn AS text) AS pg_lsn), "
            "CAST(CAST(:wal_start_lsn AS text) AS pg_lsn))::bigint;",
            wal_lsn=wal_lsn,
            wal_start_lsn=wal_start_lsn or wal_lsn,
        )
        or 0
    )
    temp_bytes = await monolith_attr("_provider_directory_profile_temp_bytes")()
    if temp_bytes is None:
        raise RuntimeError("provider_directory_profile_capacity_temp_observation_missing")
    relation_bytes = await monolith_override(
        "_provider_directory_profile_capacity_relation_bytes", _provider_directory_profile_capacity_relation_bytes
    )(relation_refs_by_name.values())
    if wal_bytes < 0:
        raise RuntimeError("provider_directory_profile_capacity_observation_invalid")
    return {
        "wal_lsn": wal_lsn,
        "wal_bytes": wal_bytes,
        "temp_bytes": temp_bytes,
        "relation_bytes": {"total": relation_bytes},
    }


def _profile_capacity_observation_measurement(
    before: Mapping[str, Any] | None,
    after: Mapping[str, Any] | None,
    target_actuals_by_field: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    if target_actuals_by_field is not None:
        if not set(
            monolith_override("_PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS", _PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS)
        ).issubset(target_actuals_by_field):
            return None
        return {
            "measurement_status": "partial",
            "temp_observation": {
                "status": "unavailable_transaction_local_stats",
                "before": None,
                "after": None,
                "observed_delta": None,
            },
            "cutover_actual": {
                name: target_actuals_by_field[name]
                for name in monolith_override(
                    "_PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS", _PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS
                )
            },
        }
    if before is None or after is None:
        return None
    before_relations = before["relation_bytes"]
    after_relations = after["relation_bytes"]
    return {
        "measurement_status": "partial",
        "wal_observation": {
            "before_lsn": before["wal_lsn"],
            "after_lsn": after["wal_lsn"],
            "bytes": after["wal_bytes"],
        },
        "temp_observation": {
            "status": "delayed_database_aggregate",
            "before": before["temp_bytes"],
            "after": after["temp_bytes"],
            "observed_delta": after["temp_bytes"] - before["temp_bytes"],
        },
        "relation_observation": {
            "before": dict(before_relations),
            "after": dict(after_relations),
            "growth": {name: after_relations[name] - before_relations[name] for name in sorted(before_relations)},
        },
    }


def _attach_profile_capacity_owned_captures(admission, phase, coordinate_by_field, observation_by_field):
    """Attach the existing current-wave capture for either observed stage."""
    tracker = admission.wal_tracker
    wave_outcomes = tracker.owned_evidence_wave_outcomes if phase == "evidence" else tracker.owned_compact_wave_outcomes
    preflight_outcomes = (
        tracker.owned_evidence_preflight_outcomes if phase == "evidence" else tracker.owned_compact_preflight_outcomes
    )
    for wave_outcome in reversed(wave_outcomes):
        if wave_outcome["coordinate"] == dict(coordinate_by_field):
            observation_by_field["owned_worker_capture"] = wave_outcome
            break
    for preflight_outcome in preflight_outcomes:
        if preflight_outcome["coordinate"] == dict(coordinate_by_field):
            observation_by_field["owned_preflight_capture"] = preflight_outcome
            break


def _emit_profile_capacity_observation(
    phase: str,
    coordinate_by_field: Mapping[str, Any],
    before: Mapping[str, Any] | None,
    after: Mapping[str, Any] | None,
    elapsed_seconds: float,
    failure: BaseException | None,
    observation_failure: BaseException | None,
    target_actuals_by_field: Mapping[str, Any] | None,
) -> None:
    """Emit one canonical record without changing the observed operation."""
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    observation_by_field: dict[str, Any] = {
        "contract_id": ("healthporta.provider-directory-profile-clone-capacity-observation.v1"),
        "phase": phase,
        "coordinate": dict(coordinate_by_field),
        "status": "failed" if failure is not None else "succeeded",
        "elapsed_seconds": round(max(elapsed_seconds, 0.0), 6),
        "identity": ({"build_id": admission.build_id, "run_id": admission.run_id} if admission is not None else {}),
    }
    if admission is not None and phase in ("evidence", "compact"):
        monolith_override("_attach_profile_capacity_owned_captures", _attach_profile_capacity_owned_captures)(
            admission, phase, coordinate_by_field, observation_by_field
        )
    measurement = (
        None
        if failure is not None
        else monolith_override("_profile_capacity_observation_measurement", _profile_capacity_observation_measurement)(
            before, after, target_actuals_by_field
        )
    )
    if measurement is not None:
        observation_by_field.update(measurement)
    else:
        observation_by_field["measurement_status"] = "incomplete"
    if failure is not None:
        observation_by_field["failure_type"] = type(failure).__name__
    elif target_actuals_by_field is not None and measurement is None:
        observation_failure = RuntimeError("provider_directory_profile_target_actual_missing")
    if observation_failure is not None:
        observation_by_field["observation_failure_type"] = type(observation_failure).__name__
    monolith_logger().info(
        monolith_override("json", json).dumps(
            observation_by_field,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    )


async def _sample_capacity_wave(
    relation_refs_by_name: Mapping[str, str],
    *,
    before_sample: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, BaseException | None]:
    try:
        sampler = monolith_override("_profile_capacity_observation_sample", _profile_capacity_observation_sample)
        if before_sample is None:
            sample = await sampler(relation_refs_by_name)
        else:
            sample = await sampler(relation_refs_by_name, wal_start_lsn=str(before_sample["wal_lsn"]))
        return sample, None
    except Exception as exc:
        monolith_logger().warning("Provider Directory Profile clone capacity observation failed", exc_info=True)
        return None, exc


@contextlib.asynccontextmanager
async def _observe_profile_capacity_wave(
    phase: str,
    relation_refs_by_name: Mapping[str, str],
    *,
    coordinate_by_field: Mapping[str, Any],
    target_actuals_by_field: Mapping[str, Any] | None = None,
) -> AsyncGenerator[None]:
    """Passively log one disposable-clone write wave."""
    if not monolith_attr("DEFAULT_PROFILE_CLONE_CAPACITY_OBSERVATION_ENABLED"):
        yield
        return
    before = after = None
    observation_failure: BaseException | None = None
    if target_actuals_by_field is None:
        before, observation_failure = await _sample_capacity_wave(relation_refs_by_name)
    started_at = monolith_override("time", time).monotonic()
    failure: BaseException | None = None
    try:
        yield
    except BaseException as exc:
        failure = exc
        raise
    finally:
        elapsed_seconds = monolith_override("time", time).monotonic() - started_at
        if failure is None and before is not None:
            after, after_failure = await _sample_capacity_wave(relation_refs_by_name, before_sample=before)
            if after_failure is not None:
                observation_failure = after_failure
        try:
            monolith_override("_emit_profile_capacity_observation", _emit_profile_capacity_observation)(
                phase,
                coordinate_by_field,
                before,
                after,
                elapsed_seconds,
                failure,
                observation_failure,
                target_actuals_by_field,
            )
        except Exception:
            monolith_logger().warning("Provider Directory Profile clone capacity record failed", exc_info=True)


async def _profile_capacity_remaining_ms(
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> int:
    """Return the signed build time remaining inside PostgreSQL."""
    deadline_row = await monolith_override("db", db).first(
        """
        SELECT floor(
                   EXTRACT(
                       epoch FROM (
                           CAST(:max_build_deadline AS timestamptz)
                           - clock_timestamp()
                       )
                   ) * 1000
               )::bigint AS remaining_ms;
        """,
        max_build_deadline=admission.lease.max_build_deadline,
    )
    remaining_ms = (
        int(monolith_attr("_pagination_checkpoint_row_mapping")(deadline_row)["remaining_ms"])
        if deadline_row is not None
        else 0
    )
    if remaining_ms <= (monolith_attr("PROVIDER_DIRECTORY_PROFILE_DEADLINE_COMMIT_RESERVE_MS")):
        raise ProviderDirectoryCapacityLeaseError(
            "deadline_reached",
            "max_build_deadline",
        )
    return remaining_ms


def _profile_capacity_timeouts(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    remaining_ms: int,
) -> tuple[int, int, int]:
    """Derive transaction, statement, and lock timeouts from the lease."""
    statement_timeout_ms = min(
        geometry.statement_timeout_ms,
        remaining_ms - monolith_attr("PROVIDER_DIRECTORY_PROFILE_DEADLINE_COMMIT_RESERVE_MS"),
    )
    lock_timeout_ms = min(
        geometry.lock_timeout_ms,
        statement_timeout_ms - 1,
    )
    if lock_timeout_ms < 1:
        raise ProviderDirectoryCapacityLeaseError(
            "deadline_reached",
            "max_build_deadline",
        )
    return remaining_ms, statement_timeout_ms, lock_timeout_ms


async def _set_profile_capacity_limits(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    timeouts: tuple[int, int, int],
) -> None:
    """Apply exact memory, compression, and timeout settings."""
    from process.provider_directory_profile_temp_limit import apply_temp_file_limit

    transaction_timeout_ms, statement_timeout_ms, lock_timeout_ms = timeouts
    for statement in (
        "SET LOCAL max_parallel_workers_per_gather = 0;",
        "SET LOCAL max_parallel_maintenance_workers = 0;",
        f"SET LOCAL work_mem = '{geometry.work_mem_bytes // 1024}kB';",
        f"SET LOCAL maintenance_work_mem = '{geometry.maintenance_work_mem_bytes // 1024}kB';",
        f"SET LOCAL default_toast_compression = '{geometry.postgres_default_toast_compression}';",
        f"SET LOCAL transaction_timeout = '{transaction_timeout_ms}ms';",
        f"SET LOCAL statement_timeout = '{statement_timeout_ms}ms';",
        f"SET LOCAL lock_timeout = '{lock_timeout_ms}ms';",
    ):
        await monolith_override("db", db).status(statement)
    await apply_temp_file_limit(monolith_override("db", db), geometry.temp_file_limit_bytes)


_PROFILE_CAPACITY_SETTINGS_SQL = """
        SELECT current_setting(
                   'max_parallel_workers_per_gather'
               )::integer AS query_parallel_workers,
               current_setting(
                   'max_parallel_maintenance_workers'
               )::integer AS maintenance_parallel_workers,
               pg_size_bytes(current_setting('work_mem'))::bigint
                   AS work_mem_bytes,
               pg_size_bytes(
                   current_setting('maintenance_work_mem')
               )::bigint AS maintenance_work_mem_bytes,
               pg_size_bytes(current_setting('temp_file_limit'))::bigint
                   AS temp_file_limit_bytes,
               current_setting('default_toast_compression')::text
                   AS default_toast_compression,
               (
                   EXTRACT(
                       epoch FROM current_setting(
                           'transaction_timeout'
                       )::interval
                   ) * 1000
               )::bigint AS transaction_timeout_ms,
               (
                   EXTRACT(
                       epoch FROM current_setting(
                           'statement_timeout'
                       )::interval
                   ) * 1000
               )::bigint AS statement_timeout_ms,
               (
                   EXTRACT(
                       epoch FROM current_setting(
                           'lock_timeout'
                       )::interval
                   ) * 1000
               )::bigint AS lock_timeout_ms;
        """


async def _profile_capacity_observed_settings() -> dict[str, Any]:
    """Read back all capacity-sensitive PostgreSQL settings."""
    settings_row = await monolith_override("db", db).first(
        monolith_override("_PROFILE_CAPACITY_SETTINGS_SQL", _PROFILE_CAPACITY_SETTINGS_SQL)
    )
    if settings_row is None:
        raise RuntimeError("provider_directory_profile_capacity_settings_missing")
    settings_map = monolith_attr("_pagination_checkpoint_row_mapping")(settings_row)
    observed_settings_by_name: dict[str, Any] = {
        field_name: int(settings_map[field_name])
        for field_name in (
            "query_parallel_workers",
            "maintenance_parallel_workers",
            "work_mem_bytes",
            "maintenance_work_mem_bytes",
            "temp_file_limit_bytes",
            "transaction_timeout_ms",
            "statement_timeout_ms",
            "lock_timeout_ms",
        )
    }
    observed_settings_by_name["default_toast_compression"] = str(settings_map["default_toast_compression"])
    return observed_settings_by_name


def _profile_capacity_expected_settings(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    timeouts: tuple[int, int, int],
) -> dict[str, Any]:
    """Return the exact settings expected after applying the lease."""
    transaction_timeout_ms, statement_timeout_ms, lock_timeout_ms = timeouts
    return {
        "query_parallel_workers": 0,
        "maintenance_parallel_workers": 0,
        "work_mem_bytes": geometry.work_mem_bytes,
        "maintenance_work_mem_bytes": (geometry.maintenance_work_mem_bytes),
        "temp_file_limit_bytes": geometry.temp_file_limit_bytes,
        "default_toast_compression": (geometry.postgres_default_toast_compression),
        "transaction_timeout_ms": transaction_timeout_ms,
        "statement_timeout_ms": statement_timeout_ms,
        "lock_timeout_ms": lock_timeout_ms,
    }


async def _apply_provider_directory_profile_capacity_settings(
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> None:
    """Apply and verify the exact finite limits in the current transaction."""
    geometry = monolith_override("profile_capacity", profile_capacity).revalidate_capacity_geometry(admission.geometry)
    remaining_ms = await monolith_override("_profile_capacity_remaining_ms", _profile_capacity_remaining_ms)(admission)
    timeouts = monolith_override("_profile_capacity_timeouts", _profile_capacity_timeouts)(geometry, remaining_ms)
    await monolith_override("_set_profile_capacity_limits", _set_profile_capacity_limits)(geometry, timeouts)
    observed_settings = await monolith_override(
        "_profile_capacity_observed_settings", _profile_capacity_observed_settings
    )()
    expected_settings = monolith_override("_profile_capacity_expected_settings", _profile_capacity_expected_settings)(
        geometry,
        timeouts,
    )
    if observed_settings != expected_settings:
        raise RuntimeError("provider_directory_profile_capacity_settings_changed")


@contextlib.asynccontextmanager
async def _provider_directory_profile_capacity_transaction(
    *,
    reuse_borrowed: bool = False,
    control_identity: object | None = None,
    statement_custody: dict[str, Any] | None = None,
) -> AsyncGenerator[None]:
    """Run one bounded statement group with its admitted PostgreSQL limits."""

    binding = monolith_override("db", db)._transaction_binding(borrowed_only=True) if reuse_borrowed else None
    if binding is not None:
        monolith_override("db", db)._require_active_borrowed_transaction(binding.session)
    transaction = contextlib.nullcontext() if binding is not None else monolith_override("db", db).transaction()
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    gate = (
        monolith_override("_profile_capacity_mutation_window", _profile_capacity_mutation_window)(None)
        if admission is not None
        and admission.geometry.bounded_admission
        and monolith_override("_PROFILE_CAPACITY_MUTATION_WINDOW", _PROFILE_CAPACITY_MUTATION_WINDOW).get() is None
        and admission.wal_tracker.pending_control_wal_bytes.get(monolith_override("asyncio", asyncio).current_task(), 0)
        else contextlib.nullcontext()
    )
    async with gate:
        async with monolith_override("profile_control_custody", profile_control_custody).transaction(
            monolith_module(),
            transaction,
            identity=control_identity,
            statement_custody=statement_custody,
            enabled=(admission is not None and admission.geometry.bounded_admission and control_identity is not None),
        ):
            admission = monolith_override(
                "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
            )()
            if admission is not None:
                await monolith_override(
                    "_apply_provider_directory_profile_capacity_settings",
                    _apply_provider_directory_profile_capacity_settings,
                )(admission)
            yield
            if binding is not None:
                if monolith_override("db", db)._transaction_binding(borrowed_only=True) is not binding:
                    raise RuntimeError("provider_directory_profile_capacity_borrowed_binding_changed")
                monolith_override("db", db)._require_active_borrowed_transaction(binding.session)


async def _provider_directory_profile_capacity_status(
    statement: str,
    **params: Any,
) -> Any:
    """Execute one mutating statement under the admitted finite limits."""

    if monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get() is None:
        from process.provider_directory_cms_preparation import execute_nonprofile_status

        return await execute_nonprofile_status(monolith_module(), statement, **params)
    async with monolith_override(
        "_provider_directory_profile_capacity_transaction", _provider_directory_profile_capacity_transaction
    )(control_identity=(statement, params)):
        return await monolith_override("db", db).status(statement, **params)
