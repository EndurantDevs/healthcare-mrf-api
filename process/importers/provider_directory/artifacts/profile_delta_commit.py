# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Profile delta serving generation updates, commit receipts, WAL validation, and cleanup."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

from db.models import db
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_capacity_cutover as profile_capacity_cutover
from process.importers.provider_directory.artifacts.profile_delta_deletion import (
    _apply_profile_delta_target_rows,
    _prepare_profile_delta_capacity,
    _profile_delta_locked_state,
    _profile_delta_target_wal_start_lsn,
    _ProfileDeltaLockedState,
    _ProfileDeltaRelations,
    _ProfileDeltaTargetBytes,
)
from process.importers.provider_directory.artifacts.profile_delta_forecast import (
    _checked_serialized_metadata_payload_bytes,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryPreparedProfileDelta,
    _coerce_rowcount,
    _ProviderDirectoryProfileCapacityAdmission,
    _ProviderDirectoryProfileCutoverCapacityForecast,
    _stable_identity_json,
)

__all__ = (
    "_AppliedProfileDeltaRows",
    "_PROFILE_DELTA_RECEIPT_INSERT_SQL",
    "_PROFILE_DELTA_SERVING_UPDATE_SQL",
    "_apply_provider_directory_profile_delta",
    "_apply_provider_directory_profile_delta_rows",
    "_finalize_provider_directory_profile_delta_scratch",
    "_finish_provider_directory_profile_delta",
    "_insert_profile_delta_receipt",
    "_profile_delta_commit_receipt_values",
    "_profile_delta_cutover_actual",
    "_profile_delta_cutover_actual_values",
    "_profile_delta_cutover_wal_bytes",
    "_profile_delta_serving_update_values",
    "_profile_delta_target_bytes_after",
    "_remove_provider_directory_profile_delta_stages",
    "_update_profile_delta_serving_generation",
    "_validate_profile_delta_final_wal",
    "_validate_profile_delta_total_wal",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _observe_profile_capacity_wave(*args: Any, **kwargs: Any) -> Any:
    return monolith_attr("_observe_profile_capacity_wave")(*args, **kwargs)


async def _profile_delta_target_bytes_after(
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
    relations: _ProfileDeltaRelations,
) -> _ProfileDeltaTargetBytes:
    """Validate both target sizes against the pre-DML projections."""
    targets_by_name = {
        target_projection.relation_name: target_projection
        for target_projection in capacity_forecast.target_projection.targets
    }
    evidence_after = await monolith_attr("_assert_provider_directory_profile_capacity_target")(
        "evidence_target",
        relations.evidence_target,
        bytes_before=capacity_forecast.evidence_target_bytes_before,
        deleted_logical_bytes=(targets_by_name["evidence_target"].deleted_logical_bytes),
        projected_growth_bytes=(targets_by_name["evidence_target"].target_growth_bytes),
    )
    profile_after = await monolith_attr("_assert_provider_directory_profile_capacity_target")(
        "profile_target",
        relations.profile_target,
        bytes_before=capacity_forecast.profile_target_bytes_before,
        deleted_logical_bytes=(targets_by_name["profile_target"].deleted_logical_bytes),
        projected_growth_bytes=(targets_by_name["profile_target"].target_growth_bytes),
    )
    return _override(_ProfileDeltaTargetBytes)(
        evidence_after=evidence_after,
        profile_after=profile_after,
    )


def _profile_delta_cutover_actual_values(
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
    target_wal_start_lsn: str,
    wal_observation: Mapping[str, Any],
    target_wal_bytes: int,
    target_bytes: _ProfileDeltaTargetBytes,
) -> dict[str, Any]:
    """Return canonical observed target DML capacity values."""
    evidence_before = capacity_forecast.evidence_target_bytes_before
    profile_before = capacity_forecast.profile_target_bytes_before
    forecast_payload = monolith_override("json", json).loads(capacity_forecast.forecast_json)
    is_bounded = (
        forecast_payload["contract_id"]
        == monolith_override("profile_capacity", profile_capacity).BOUNDED_CUTOVER_FORECAST_CONTRACT_ID
    )
    return {
        "contract_id": (
            monolith_override("profile_capacity", profile_capacity).BOUNDED_CUTOVER_ACTUAL_CONTRACT_ID
            if is_bounded
            else monolith_override("profile_capacity", profile_capacity).CUTOVER_ACTUAL_CONTRACT_ID
        ),
        "forecast_hash": capacity_forecast.forecast_hash,
        "wal_start_lsn": capacity_forecast.wal_start_lsn,
        "target_wal_start_lsn": target_wal_start_lsn,
        "wal_observed_lsn": str(wal_observation["wal_observed_lsn"]),
        "cutover_wal_bytes": target_wal_bytes,
        "evidence_target_bytes_before": evidence_before,
        "evidence_target_bytes_after": target_bytes.evidence_after,
        "evidence_target_growth_bytes": max(
            target_bytes.evidence_after - evidence_before,
            0,
        ),
        "profile_target_bytes_before": profile_before,
        "profile_target_bytes_after": target_bytes.profile_after,
        "profile_target_growth_bytes": max(
            target_bytes.profile_after - profile_before,
            0,
        ),
        "metadata_wal_forecast_bytes": (capacity_forecast.metadata_projection.wal_bytes),
        "commit_envelope_bytes": (capacity_forecast.metadata_projection.commit_envelope_bytes),
    }


async def _profile_delta_cutover_actual(
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
    target_wal_start_lsn: str,
    target_bytes: _ProfileDeltaTargetBytes,
) -> dict[str, Any]:
    """Measure target WAL and bind it to the persisted forecast."""
    return await monolith_override("profile_capacity_cutover", profile_capacity_cutover).cutover_actual(
        monolith_module(),
        capacity_forecast,
        target_wal_start_lsn,
        target_bytes,
    )


_PROFILE_DELTA_SERVING_UPDATE_SQL = """
UPDATE {serving_ref}
   SET status = :status,
       operation = :operation,
       control_generation = :control_generation,
       generation_id = :generation_id,
       selection_proof_id = :selection_proof_id,
       authority_revision = :authority_revision,
       profile_schema_version = :profile_schema_version,
       profile_strategy_version = :profile_strategy_version,
       source_vector_hash = :source_vector_hash,
       source_vector_json = CAST(:source_vector_json AS jsonb),
       source_context_vector_hash = :source_context_vector_hash,
       source_context_vector_json =
           CAST(:source_context_vector_json AS jsonb),
       executable_plan_hash = :executable_plan_hash,
       profile_as_of = :profile_as_of,
       capacity_geometry_status = :capacity_geometry_status,
       capacity_geometry_hash = :capacity_geometry_hash,
       capacity_geometry_json = CAST(:capacity_geometry_json AS jsonb),
       cutover_forecast_hash = :cutover_forecast_hash,
       evidence_rows = :evidence_rows,
       profile_rows = :profile_rows,
       published_at = now(),
       updated_at = now()
 WHERE singleton_key = 'global'
   AND generation_id = :from_generation_id
   AND source_vector_hash = :from_source_vector_hash
   AND source_context_vector_hash = :from_source_context_vector_hash
   AND capacity_geometry_status = :from_capacity_geometry_status
   AND capacity_geometry_hash IS NOT DISTINCT FROM
       :from_capacity_geometry_hash
   AND capacity_geometry_json::jsonb IS NOT DISTINCT FROM
       CAST(:from_capacity_geometry_json AS jsonb)
   AND profile_as_of = :from_profile_as_of
   AND targets_json::jsonb = CAST(:targets_json AS jsonb)
   AND evidence_rows = :expected_evidence_rows
   AND profile_rows = :expected_profile_rows;
"""


def _profile_delta_serving_update_values(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts_by_name: Mapping[str, int],
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
) -> dict[str, Any]:
    """Return the serving-generation compare-and-swap parameters."""
    return {
        "control_generation": profile_delta.control_generation,
        "status": ("published" if profile_delta.operation == "publish" else "purged"),
        "operation": profile_delta.operation,
        "generation_id": profile_delta.generation_id,
        "selection_proof_id": profile_delta.selection_proof_id,
        "authority_revision": profile_delta.authority_revision,
        "profile_schema_version": profile_delta.profile_schema_version,
        "profile_strategy_version": profile_delta.profile_strategy_version,
        "source_vector_hash": profile_delta.to_source_vector_hash,
        "source_vector_json": monolith_override("json", json).dumps(
            monolith_attr("_provider_directory_profile_source_vector_json")(profile_delta.to_source_vector)
        ),
        "source_context_vector_hash": (profile_delta.to_source_context_vector_hash),
        "source_context_vector_json": monolith_override("json", json).dumps(
            monolith_attr("_provider_directory_profile_source_context_vector_json")(
                profile_delta.to_source_context_vector
            )
        ),
        "executable_plan_hash": profile_delta.executable_plan_hash,
        "capacity_geometry_status": profile_delta.capacity_geometry_status,
        "capacity_geometry_hash": profile_delta.capacity_geometry_hash,
        "capacity_geometry_json": profile_delta.capacity_geometry_json,
        "cutover_forecast_hash": capacity_forecast.forecast_hash,
        "evidence_rows": counts_by_name["evidence_rows"],
        "profile_rows": counts_by_name["profile_rows"],
        "from_generation_id": profile_delta.from_generation_id,
        "from_source_vector_hash": profile_delta.from_source_vector_hash,
        "from_source_context_vector_hash": (profile_delta.from_source_context_vector_hash),
        "from_capacity_geometry_status": (profile_delta.from_capacity_geometry_status),
        "from_capacity_geometry_hash": (profile_delta.from_capacity_geometry_hash),
        "from_capacity_geometry_json": (profile_delta.from_capacity_geometry_json),
        "profile_as_of": profile_delta.profile_as_of,
        "from_profile_as_of": profile_delta.from_profile_as_of or profile_delta.profile_as_of,
        "targets_json": _override(_stable_identity_json)(profile_delta.targets),
        "expected_evidence_rows": profile_delta.expected_evidence_rows,
        "expected_profile_rows": profile_delta.expected_profile_rows,
    }


async def _update_profile_delta_serving_generation(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts_by_name: Mapping[str, int],
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
) -> None:
    """Advance the singleton serving generation with an exact CAS."""
    serving_ref = monolith_attr("_provider_directory_profile_serving_generation_ref")(profile_delta.schema)
    updated_count = _override(_coerce_rowcount)(
        await monolith_override("db", db).status(
            monolith_override("_PROFILE_DELTA_SERVING_UPDATE_SQL", _PROFILE_DELTA_SERVING_UPDATE_SQL).format(
                serving_ref=serving_ref
            ),
            **_override(_profile_delta_serving_update_values)(
                profile_delta,
                counts_by_name,
                capacity_forecast,
            ),
        )
    )
    if updated_count != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_serving_generation_changed"
        )


_PROFILE_DELTA_RECEIPT_INSERT_SQL = """
INSERT INTO {receipt_ref} (
    build_id, executable_plan_hash,
    from_capacity_geometry_status,
    from_capacity_geometry_hash,
    from_capacity_geometry_json,
    capacity_geometry_status, capacity_geometry_hash,
    capacity_geometry_json,
    from_source_vector_hash, to_source_vector_hash,
    from_source_context_vector_hash,
    to_source_context_vector_hash,
    from_generation_id, generation_id, operation,
    profile_as_of,
    selection_proof_id,
    control_generation, authority_revision,
    targets_json,
    evidence_rows, profile_rows,
    evidence_inserted, evidence_deleted,
    profile_inserted, profile_deleted,
    cutover_forecast_hash, cutover_forecast_json,
    cutover_actual_hash, cutover_actual_json,
    cutover_wal_start_lsn, cutover_wal_observed_lsn,
    cutover_wal_bytes,
    evidence_target_bytes_before,
    evidence_target_bytes_after,
    evidence_target_growth_bytes,
    profile_target_bytes_before,
    profile_target_bytes_after,
    profile_target_growth_bytes,
    committed_at
) VALUES (
    :build_id, :executable_plan_hash,
    :from_capacity_geometry_status,
    :from_capacity_geometry_hash,
    CAST(:from_capacity_geometry_json AS jsonb),
    :capacity_geometry_status, :capacity_geometry_hash,
    CAST(:capacity_geometry_json AS jsonb),
    :from_source_vector_hash, :to_source_vector_hash,
    :from_source_context_vector_hash,
    :to_source_context_vector_hash,
    :from_generation_id, :generation_id, :operation,
    :profile_as_of,
    :selection_proof_id,
    :control_generation, :authority_revision,
    :targets_json,
    :evidence_rows, :profile_rows,
    :evidence_inserted, :evidence_deleted,
    :profile_inserted, :profile_deleted,
    :cutover_forecast_hash,
    CAST(:cutover_forecast_json AS jsonb),
    :cutover_actual_hash,
    CAST(:cutover_actual_json AS jsonb),
    :wal_start_lsn, :wal_observed_lsn,
    :cutover_wal_bytes,
    :evidence_target_bytes_before,
    :evidence_target_bytes_after,
    :evidence_target_growth_bytes,
    :profile_target_bytes_before,
    :profile_target_bytes_after,
    :profile_target_growth_bytes,
    now()
);
"""


def _profile_delta_commit_receipt_values(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts_by_name: Mapping[str, int],
    cutover_actual_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    """Return complete receipt parameters for the committed delta."""
    return {
        **monolith_attr("_provider_directory_profile_delta_receipt_static_values")(profile_delta),
        "from_capacity_geometry_json": (profile_delta.from_capacity_geometry_json),
        "capacity_geometry_json": profile_delta.capacity_geometry_json,
        **cutover_actual_by_field,
        **counts_by_name,
    }


async def _insert_profile_delta_receipt(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    receipt_ref: str,
    counts_by_name: Mapping[str, int],
    cutover_actual_by_field: Mapping[str, Any],
) -> None:
    """Validate and insert the immutable committed delta receipt."""
    receipt_values_by_name = _override(_profile_delta_commit_receipt_values)(
        profile_delta,
        counts_by_name,
        cutover_actual_by_field,
    )
    _override(_checked_serialized_metadata_payload_bytes)(
        receipt_values_by_name,
        fixed_row_overhead=4_096,
    )
    await monolith_override("db", db).status(
        monolith_override("_PROFILE_DELTA_RECEIPT_INSERT_SQL", _PROFILE_DELTA_RECEIPT_INSERT_SQL).format(
            receipt_ref=receipt_ref
        ),
        **receipt_values_by_name,
    )


async def _profile_delta_cutover_wal_bytes(wal_start_lsn: str) -> int:
    """Measure the current commit envelope from its exact retained WAL start."""
    return int(
        await monolith_override("db", db).scalar(
            """
            SELECT pg_wal_lsn_diff(
                       pg_current_wal_insert_lsn(),
                       CAST(CAST(:wal_start_lsn AS text) AS pg_lsn)
                   )::bigint;
            """,
            wal_start_lsn=wal_start_lsn,
        )
        or 0
    )


async def _validate_profile_delta_final_wal(
    capacity_admission: _ProviderDirectoryProfileCapacityAdmission,
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
    *,
    metadata_wal_start_lsn: str | None = None,
    bulk_wal_bytes: int = 0,
) -> None:
    """Validate transaction WAL before admitting the commit envelope."""
    bounded = capacity_admission.geometry.bounded_admission
    tracker = capacity_admission.wal_tracker
    try:
        async with (
            tracker.mutation_lock if bounded else monolith_override("contextlib", contextlib).nullcontext(),
            tracker.lock if bounded else monolith_override("contextlib", contextlib).nullcontext(),
        ):
            if bounded:
                await monolith_attr("_profile_capacity_remaining_ms")(capacity_admission)
            cutover_wal_bytes = await _override(_profile_delta_cutover_wal_bytes)(
                metadata_wal_start_lsn or capacity_forecast.wal_start_lsn
            )
            metadata_wal_bytes = cutover_wal_bytes
            cutover_wal_bytes += bulk_wal_bytes
            projected_cutover_wal_bytes = (
                capacity_forecast.target_projection.wal_bytes + capacity_forecast.metadata_projection.wal_bytes
            )
            candidate_admission = capacity_admission
            if bounded:
                if metadata_wal_bytes < 0:
                    raise RuntimeError("provider_directory_profile_capacity_metadata_wal_exceeded")
                pending_metadata = tracker.pending_metadata_wal_bytes - capacity_forecast.metadata_projection.wal_bytes
                if pending_metadata < capacity_forecast.metadata_projection.commit_envelope_bytes:
                    raise RuntimeError("provider_directory_profile_capacity_metadata_reservation_missing")
                # The original ledger stays charged until every candidate guard succeeds.
                candidate_admission = _override(replace)(
                    capacity_admission,
                    wal_tracker=_override(replace)(
                        tracker,
                        pending_metadata_wal_bytes=pending_metadata,
                        lock=monolith_override("asyncio", asyncio).Lock(),
                    ),
                )
            if (
                not 0 <= bulk_wal_bytes <= cutover_wal_bytes
                or not bounded
                and cutover_wal_bytes > projected_cutover_wal_bytes
            ):
                raise RuntimeError(
                    "provider_directory_profile_capacity_cutover_wal_exceeded:"
                    f"observed={cutover_wal_bytes}:"
                    f"projected={projected_cutover_wal_bytes}"
                )
            await _override(_validate_profile_delta_total_wal)(candidate_admission, capacity_forecast)
            if bounded:
                await monolith_attr("_profile_capacity_remaining_ms")(capacity_admission)
                tracker.pending_metadata_wal_bytes = pending_metadata
    except BaseException:
        if bounded:
            tracker.unresolved_window = True
        raise


async def _validate_profile_delta_total_wal(capacity_admission, capacity_forecast):
    from process.provider_directory_artifact_bundle_preparation import validate_profile_delta_total_wal

    await validate_profile_delta_total_wal(monolith_module(), capacity_admission, capacity_forecast)


async def _apply_provider_directory_profile_delta_rows(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    *,
    pending_commit_items: int,
):
    """Apply bulk rows with reader-compatible locks, retaining final metadata for cutover."""

    if monolith_attr("_provider_directory_profile_capacity_admission")() is None:
        raise RuntimeError("provider_directory_profile_capacity_admission_required")
    locked_state = await _override(_profile_delta_locked_state)(profile_delta)
    if locked_state is None:
        return
    relations, counts_by_name = locked_state.relations, locked_state.counts_by_name
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    capacity_forecast = await _override(_prepare_profile_delta_capacity)(
        profile_delta,
        counts_by_name,
        locked_state.serving_state,
        capacity_admission,
        pending_commit_items,
    )
    cutover_actual_by_field: dict[str, Any] = {}
    async with _observe_profile_capacity_wave(
        "target",
        {
            "evidence_target": relations.evidence_target,
            "profile_target": relations.profile_target,
        },
        coordinate_by_field={"wave": 1},
        target_actuals_by_field=cutover_actual_by_field,
    ):
        target_wal_start_lsn = await _override(_profile_delta_target_wal_start_lsn)()
        await _override(_apply_profile_delta_target_rows)(profile_delta, relations, counts_by_name)
        target_bytes = await _override(_profile_delta_target_bytes_after)(capacity_forecast, relations)
        await monolith_attr("_complete_profile_capacity_relation_class")("evidence_target")
        await monolith_attr("_complete_profile_capacity_relation_class")("profile_target")
        cutover_actual_by_field.update(
            await _override(_profile_delta_cutover_actual)(
                capacity_forecast,
                target_wal_start_lsn,
                target_bytes,
            )
        )
    bulk_wal_bytes = int(
        await monolith_override("db", db).scalar(
            "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), CAST(CAST(:start AS text) AS pg_lsn))::bigint",
            start=capacity_forecast.wal_start_lsn,
        )
    )
    return _override(_AppliedProfileDeltaRows)(locked_state, capacity_forecast, cutover_actual_by_field, bulk_wal_bytes)


@dataclass(frozen=True)
class _AppliedProfileDeltaRows:
    locked_state: _ProfileDeltaLockedState
    capacity_forecast: _ProviderDirectoryProfileCutoverCapacityForecast
    cutover_actual_by_field: dict[str, Any]
    bulk_wal_bytes: int


async def _finish_provider_directory_profile_delta(profile_delta, applied_rows):
    """Finalize after source promotion; count only the two Profile spans in its projection."""
    if applied_rows is None:
        return None
    locked_state = applied_rows.locked_state
    counts_by_name = locked_state.counts_by_name
    capacity_forecast = applied_rows.capacity_forecast
    metadata_wal_start_lsn = await _override(_profile_delta_target_wal_start_lsn)()
    await _override(_update_profile_delta_serving_generation)(profile_delta, counts_by_name, capacity_forecast)
    await _override(_insert_profile_delta_receipt)(
        profile_delta, locked_state.receipt_ref, counts_by_name, applied_rows.cutover_actual_by_field
    )
    await _override(_validate_profile_delta_final_wal)(
        monolith_attr("_provider_directory_profile_capacity_admission")(),
        capacity_forecast,
        metadata_wal_start_lsn=metadata_wal_start_lsn,
        bulk_wal_bytes=applied_rows.bulk_wal_bytes,
    )
    return capacity_forecast


async def _apply_provider_directory_profile_delta(profile_delta, *, pending_commit_items):
    """Retain the direct atomic delta operation for owners without intervening swaps."""
    applied_rows = await _override(_apply_provider_directory_profile_delta_rows)(
        profile_delta, pending_commit_items=pending_commit_items
    )
    return await _override(_finish_provider_directory_profile_delta)(profile_delta, applied_rows)


async def _remove_provider_directory_profile_delta_stages(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Best-effort removal of exact committed delta scratch relations."""

    for stage_table in (
        profile_delta.profile_stage,
        profile_delta.evidence_stage,
        profile_delta.affected_npi_stage,
    ):
        capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
        try:
            if capacity_admission is not None:
                await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
                    capacity_admission,
                    control_operation_counts={"profile_stage_drop": 1},
                )
            await monolith_attr("_provider_directory_profile_capacity_status")(
                f"DROP TABLE IF EXISTS {monolith_attr('_unscoped_qt')(profile_delta.schema, stage_table)};"
            )
        except Exception:
            if capacity_admission is not None:
                raise
            monolith_logger().warning(
                "Failed to clean Provider Directory Profile delta stage %s",
                stage_table,
                exc_info=True,
            )


async def _finalize_provider_directory_profile_delta_scratch(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Atomically remove admitted scratch before retiring its owner checkpoint."""

    expected_checkpoint = (
        profile_delta.schema,
        profile_delta.build_id,
    )
    if profile_delta.resume_checkpoint != expected_checkpoint:
        raise RuntimeError("provider_directory_profile_delta_resume_checkpoint_invalid")
    await _override(_remove_provider_directory_profile_delta_stages)(profile_delta)
    await monolith_attr("_delete_provider_directory_profile_build_checkpoint")(*expected_checkpoint)
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None:
        await monolith_attr("_assert_provider_directory_profile_wal_budget")(admission)
