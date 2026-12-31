# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity WAL reservation, scratch projection, and consumption checks."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator, Iterable, Mapping
from typing import Any

from db.models import ImportRun, ProviderDirectoryProfileCapacityLeaseConsumption, db
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_capacity_control_projection as profile_capacity_projection
from process.importers.provider_directory.capacity.geometry import _provider_directory_profile_capacity_admission
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    _ProviderDirectoryProfileBuild,
    _ProviderDirectoryProfileCapacityAdmission,
    _ProviderDirectoryProfileWalTracker,
)
from process.provider_directory_profile_capacity_attestation import ProviderDirectoryCapacityLeaseError

__all__ = (
    "_assert_provider_directory_profile_capacity_consumption",
    "_assert_provider_directory_profile_capacity_scratch",
    "_assert_provider_directory_profile_capacity_target",
    "_assert_provider_directory_profile_wal_budget",
    "_assert_terminal_profile_capacity_owners",
    "_complete_profile_capacity_relation_class",
    "_expected_profile_capacity_consumption",
    "_profile_capacity_mutation_window",
    "_profile_control_wal_candidate",
    "_profile_metadata_wal_candidate",
    "_profile_relation_wal_candidate",
    "_profile_wal_reservation_inputs",
    "_project_provider_directory_profile_scratch_window",
    "_provider_directory_profile_capacity_relation_bytes",
    "_provider_directory_profile_capacity_relation_cap",
    "_provider_directory_profile_control_operation_count",
    "_reserve_profile_capacity_growth",
    "_reserve_provider_directory_profile_wal_budget",
    "_validate_profile_total_wal_budget",
)


def _provider_directory_profile_capacity_relation_cap(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    relation_name: str,
) -> profile_capacity.ProviderDirectoryProfileRelationByteCaps:
    matching_caps = [
        relation_cap
        for relation_cap in admission.geometry.relation_byte_caps
        if relation_cap.relation_name == relation_name
    ]
    if len(matching_caps) != 1:
        raise RuntimeError("provider_directory_profile_capacity_relation_cap_missing:" + relation_name)
    return matching_caps[0]


def _provider_directory_profile_control_operation_count(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    operation_name: str,
) -> int:
    matching_operations = [
        operation
        for operation in admission.control_wal_projection.operations
        if operation.operation_name == operation_name
    ]
    if len(matching_operations) != 1:
        raise RuntimeError("provider_directory_profile_capacity_control_operation_missing:" + operation_name)
    return matching_operations[0].operation_count


def _profile_wal_reservation_inputs(
    control_operation_counts: Mapping[str, int] | None,
    relation_wal_bytes: Mapping[str, int] | None,
    metadata_wal_bytes: int,
) -> tuple[dict[str, int], dict[str, int]]:
    """Validate and normalize one preventive WAL reservation request."""
    control_increments_by_name = dict(control_operation_counts or {})
    relation_increments_by_name = dict(relation_wal_bytes or {})
    if any(
        not isinstance(increment_value, int) or isinstance(increment_value, bool) or increment_value < 0
        for increment_value in (
            *control_increments_by_name.values(),
            *relation_increments_by_name.values(),
            metadata_wal_bytes,
        )
    ) or not (control_increments_by_name or relation_increments_by_name or metadata_wal_bytes):
        raise RuntimeError("provider_directory_profile_capacity_wal_reservation_invalid")
    return control_increments_by_name, relation_increments_by_name


def _profile_control_wal_candidate(
    tracker: _ProviderDirectoryProfileWalTracker,
    projection: (profile_capacity.ProviderDirectoryProfileControlWalProjection),
    increments_by_name: Mapping[str, int],
) -> tuple[dict[str, int], int, int]:
    """Return candidate control counts, next WAL, and remaining WAL."""
    operations_by_name = {operation.operation_name: operation for operation in projection.operations}
    candidate_counts_by_name = dict(tracker.accounted_control_operation_counts)
    next_wal_bytes = 0
    for operation_name, increment in increments_by_name.items():
        operation = operations_by_name.get(operation_name)
        if operation is None:
            raise RuntimeError("provider_directory_profile_capacity_control_operation_unknown:" + operation_name)
        candidate_counts_by_name[operation_name] = candidate_counts_by_name.get(operation_name, 0) + increment
        next_wal_bytes += increment * operation.wal_bytes_per_operation
    remaining_wal_bytes = monolith_override("profile_capacity", profile_capacity).remaining_profile_control_wal_bytes(
        projection,
        candidate_counts_by_name,
    )
    return candidate_counts_by_name, next_wal_bytes, remaining_wal_bytes


def _profile_relation_wal_candidate(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    increments_by_name: Mapping[str, int],
) -> tuple[dict[str, int], int, int]:
    """Return candidate relation WAL, next WAL, and remaining WAL."""
    tracker = admission.wal_tracker
    caps_by_name = {relation_cap.relation_name: relation_cap for relation_cap in admission.geometry.relation_byte_caps}
    candidate_by_name = dict(tracker.accounted_relation_wal_bytes)
    if admission.geometry.bounded_admission:
        if tracker.completed_relation_classes - set(caps_by_name):
            raise RuntimeError("provider_directory_profile_capacity_relation_completion_invalid")
        if set(increments_by_name) & tracker.completed_relation_classes:
            raise RuntimeError("provider_directory_profile_capacity_relation_completed")
        for name, pending in tracker.pending_relation_wal_bytes.items():
            candidate_by_name[name] = candidate_by_name.get(name, 0) + pending
    next_wal_bytes = 0
    for relation_name, increment in increments_by_name.items():
        relation_cap = caps_by_name.get(relation_name)
        if relation_cap is None:
            raise RuntimeError("provider_directory_profile_capacity_relation_cap_missing:" + relation_name)
        candidate_value = candidate_by_name.get(relation_name, 0) + increment
        if candidate_value > relation_cap.max_wal_bytes:
            raise RuntimeError(
                "provider_directory_profile_capacity_relation_wal_projected:"
                f"{relation_name}:projected={candidate_value}:"
                f"maximum={relation_cap.max_wal_bytes}"
            )
        candidate_by_name[relation_name] = candidate_value
        next_wal_bytes += increment
    remaining_wal_bytes = sum(
        relation_cap.max_wal_bytes
        if admission.geometry.bounded_admission
        else relation_cap.max_wal_bytes - candidate_by_name.get(relation_name, 0)
        for relation_name, relation_cap in caps_by_name.items()
        if not admission.geometry.bounded_admission or relation_name not in tracker.completed_relation_classes
    )
    return candidate_by_name, next_wal_bytes, remaining_wal_bytes


def _profile_metadata_wal_candidate(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    metadata_wal_bytes: int,
) -> tuple[int, int]:
    """Return candidate and remaining metadata WAL."""
    candidate = admission.wal_tracker.accounted_metadata_wal_bytes + metadata_wal_bytes
    maximum = admission.geometry.metadata_wal_upper_bound_bytes
    if candidate > maximum:
        raise RuntimeError("provider_directory_profile_capacity_metadata_wal_projected")
    return candidate, maximum - candidate


async def _validate_profile_total_wal_budget(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    next_wal_bytes: int,
    remaining_wal_bytes: int,
) -> None:
    """Require observed, imminent, and reserved WAL to fit the lease."""
    observed_wal_bytes = await monolith_attr("_provider_directory_profile_current_wal_bytes")(admission)
    maximum_wal_bytes = admission.geometry.reservation_bytes_by_storage_class["wal"]
    if observed_wal_bytes + next_wal_bytes + remaining_wal_bytes > (maximum_wal_bytes):
        raise RuntimeError(
            "provider_directory_profile_capacity_total_wal_projected:"
            f"observed={observed_wal_bytes}:next={next_wal_bytes}:"
            f"remaining={remaining_wal_bytes}:"
            f"maximum={maximum_wal_bytes}"
        )


async def _reserve_provider_directory_profile_wal_budget(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    *,
    control_operation_counts: Mapping[str, int] | None = None,
    relation_wal_bytes: Mapping[str, int] | None = None,
    metadata_wal_bytes: int = 0,
) -> None:
    """Atomically account a preventive WAL bound before its mutation starts."""
    await monolith_override("profile_capacity_projection", profile_capacity_projection).reserve_wal_budget(
        monolith_module(),
        admission,
        control_operation_counts=control_operation_counts,
        relation_wal_bytes=relation_wal_bytes,
        metadata_wal_bytes=metadata_wal_bytes,
    )


async def _assert_provider_directory_profile_wal_budget(
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> None:
    """Require observed WAL plus every unspent bound to fit the lease."""
    await monolith_override("profile_capacity_projection", profile_capacity_projection).assert_wal_budget(
        monolith_module(), admission
    )


async def _provider_directory_profile_capacity_relation_bytes(
    relation_refs: Iterable[str],
) -> int:
    """Measure every distinct admitted relation and require it to remain present."""
    return await monolith_override("profile_capacity_projection", profile_capacity_projection).relation_bytes(
        monolith_module(), relation_refs
    )


@contextlib.asynccontextmanager
async def _profile_capacity_mutation_window(
    relation_name: str | None,
    relation_refs: Iterable[str] = (),
) -> AsyncGenerator[None]:
    """Settle successful quiescent windows and retain uncertain exposure.

    The estimate is an admission limit with overrun detection, not a guarantee
    that every PostgreSQL event fits or the whole build finishes.
    """
    async with monolith_override("profile_capacity_projection", profile_capacity_projection).mutation_window(
        monolith_module(),
        relation_name,
        relation_refs,
    ):
        from process.provider_directory_profile_control_maintenance import assert_held

        await assert_held(monolith_module())
        yield


async def _complete_profile_capacity_relation_class(relation_name: str) -> None:
    """Release the future cap only after a successful terminal phase boundary."""
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if admission is not None and admission.geometry.bounded_admission:
        await monolith_override("profile_capacity_projection", profile_capacity_projection).complete_relation_class(
            monolith_module(), admission, relation_name
        )


async def _reserve_profile_capacity_growth(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    relation_name: str,
    growth_bytes: int,
) -> None:
    """Include every relation and pending write in one signed data class."""
    await monolith_override("profile_capacity_projection", profile_capacity_projection).reserve_growth(
        monolith_module(), admission, relation_name, growth_bytes
    )


async def _project_provider_directory_profile_scratch_window(
    relation_name: str,
    relation_ref: str,
    relation_oid: int,
    *,
    inserted_rows: int,
    inserted_logical_bytes: int,
    expected_persistence: str,
) -> profile_capacity.ProviderDirectoryProfileScratchProjection:
    """Refuse a scratch write before its worst-case data or WAL is emitted."""
    return await monolith_override("profile_capacity_projection", profile_capacity_projection).project_scratch_window(
        monolith_module(),
        relation_name,
        relation_ref,
        relation_oid,
        inserted_rows=inserted_rows,
        inserted_logical_bytes=inserted_logical_bytes,
        expected_persistence=expected_persistence,
    )


async def _assert_provider_directory_profile_capacity_scratch(
    relation_name: str,
    relation_refs: Iterable[str],
    *,
    observed_rows: int | None = None,
    maximum_rows: int | None = None,
) -> int:
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if admission is None:
        return 0
    if observed_rows is not None and maximum_rows is not None and not 0 <= observed_rows <= maximum_rows:
        raise RuntimeError(
            "provider_directory_profile_capacity_row_limit_exceeded:"
            f"{relation_name}:observed={observed_rows}:maximum={maximum_rows}"
        )
    if admission.geometry.bounded_admission:
        relation_refs = admission.wal_tracker.relation_refs_by_class.get(relation_name, relation_refs)
    relation_bytes = await monolith_override(
        "_provider_directory_profile_capacity_relation_bytes", _provider_directory_profile_capacity_relation_bytes
    )(relation_refs)
    relation_cap = monolith_override(
        "_provider_directory_profile_capacity_relation_cap", _provider_directory_profile_capacity_relation_cap
    )(
        admission,
        relation_name,
    )
    if relation_bytes > relation_cap.max_scratch_bytes:
        raise RuntimeError(
            "provider_directory_profile_capacity_scratch_bytes_exceeded:"
            f"{relation_name}:observed={relation_bytes}:"
            f"maximum={relation_cap.max_scratch_bytes}"
        )
    await monolith_override(
        "_assert_provider_directory_profile_wal_budget", _assert_provider_directory_profile_wal_budget
    )(admission)
    if (
        monolith_override("datetime", datetime).datetime.now(monolith_override("datetime", datetime).timezone.utc)
        >= admission.lease.max_build_deadline
    ):
        raise ProviderDirectoryCapacityLeaseError(
            "deadline_reached",
            "max_build_deadline",
        )
    return relation_bytes


async def _assert_provider_directory_profile_capacity_target(
    relation_name: str,
    relation_ref: str,
    *,
    bytes_before: int,
    deleted_logical_bytes: int,
    projected_growth_bytes: int,
) -> int:
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if admission is None:
        return bytes_before
    relation_cap = monolith_override(
        "_provider_directory_profile_capacity_relation_cap", _provider_directory_profile_capacity_relation_cap
    )(
        admission,
        relation_name,
    )
    if not (0 <= deleted_logical_bytes <= relation_cap.max_deleted_logical_bytes):
        raise RuntimeError(
            "provider_directory_profile_capacity_deleted_logical_bytes_"
            "exceeded:"
            f"{relation_name}:observed={deleted_logical_bytes}:"
            f"maximum={relation_cap.max_deleted_logical_bytes}"
        )
    bytes_after = await monolith_override(
        "_provider_directory_profile_capacity_relation_bytes", _provider_directory_profile_capacity_relation_bytes
    )((relation_ref,))
    growth_bytes = max(bytes_after - bytes_before, 0)
    if admission.geometry.bounded_admission:
        projected_growth_bytes = relation_cap.max_target_growth_bytes
    if (
        projected_growth_bytes < 0
        or projected_growth_bytes > relation_cap.max_target_growth_bytes
        or growth_bytes > projected_growth_bytes
    ):
        raise RuntimeError(
            "provider_directory_profile_capacity_target_growth_exceeded:"
            f"{relation_name}:observed={growth_bytes}:"
            f"projected={projected_growth_bytes}:"
            f"maximum={relation_cap.max_target_growth_bytes}"
        )
    await monolith_override(
        "_assert_provider_directory_profile_wal_budget", _assert_provider_directory_profile_wal_budget
    )(admission)
    return bytes_after


def _expected_profile_capacity_consumption(
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> dict[str, Any]:
    """Return the exact capacity-consumption identity for this run."""
    return {
        "attestation_id": admission.lease.attestation_id,
        "lease_digest": admission.lease.lease_digest,
        "capacity_geometry_hash": (
            monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(admission.geometry)
        ),
        "executable_plan_hash": admission.geometry.executable_plan_hash,
        "selection_proof_id": admission.geometry.selection_proof_id,
        "source_vector_hash": admission.geometry.desired_source_vector_hash,
        "source_context_vector_hash": (admission.geometry.desired_context_vector_hash),
        "run_id": admission.run_id,
        "build_id": admission.build_id,
        "profile_as_of": admission.geometry.profile_as_of,
    }


async def _assert_terminal_profile_capacity_owners(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    consumption_ref: str,
    import_run_ref: str,
) -> None:
    """Reject a same-build capacity consumption owned by an active run."""
    prior_owner_rows = await monolith_override("db", db).all(
        f"""
        SELECT consumption.run_id, control.status
          FROM {consumption_ref} AS consumption
          LEFT JOIN {import_run_ref} AS control
            ON control.run_id = consumption.run_id
         WHERE consumption.build_id = :build_id
           AND consumption.admission_purpose = 'profile'
           AND consumption.run_id <> :run_id
         ORDER BY consumption.run_id;
        """,
        build_id=admission.build_id,
        run_id=admission.run_id,
    )
    terminal_statuses = {
        "succeeded",
        "failed",
        "canceled",
        "cancelled",
        "dead_letter",
    }
    for prior_owner_row in prior_owner_rows:
        prior_owner_map = monolith_attr("_pagination_checkpoint_row_mapping")(prior_owner_row)
        if (
            monolith_attr("_clean_text")(prior_owner_map.get("run_id")) is None
            or monolith_attr("_clean_text")(prior_owner_map.get("status")) not in terminal_statuses
        ):
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_competing_owner")


async def _assert_provider_directory_profile_capacity_consumption(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    build: _ProviderDirectoryProfileBuild,
) -> None:
    """Bind this attempt while retaining terminal same-build lease history."""
    consumption_ref = monolith_attr("_unscoped_qt")(
        build.schema,
        ProviderDirectoryProfileCapacityLeaseConsumption.__tablename__,
    )
    import_run_ref = monolith_attr("_unscoped_qt")(build.schema, ImportRun.__tablename__)
    current_rows = await monolith_override("db", db).all(
        f"""
        SELECT attestation_id, lease_digest, capacity_geometry_hash,
               executable_plan_hash, selection_proof_id,
               source_vector_hash, source_context_vector_hash,
               run_id, build_id, profile_as_of
          FROM {consumption_ref}
         WHERE run_id = :run_id
           AND admission_purpose = 'profile'
         ORDER BY attestation_id;
        """,
        run_id=admission.run_id,
    )
    expected_by_field = monolith_override(
        "_expected_profile_capacity_consumption", _expected_profile_capacity_consumption
    )(admission)
    observed_rows = [
        {field_name: row_map.get(field_name) for field_name in expected_by_field}
        for row_map in (
            monolith_attr("_pagination_checkpoint_row_mapping")(consumption_row) for consumption_row in current_rows
        )
    ]
    if observed_rows != [expected_by_field]:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_consumption_changed")
    await monolith_override("_assert_terminal_profile_capacity_owners", _assert_terminal_profile_capacity_owners)(
        admission,
        consumption_ref,
        import_run_ref,
    )
