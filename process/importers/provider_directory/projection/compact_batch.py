# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile compact batch projection, preflight, and worker execution."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import Any

from db.models import db
from process import provider_directory_owned_wal_transaction as profile_owned_wal
from process import provider_directory_profile_payload_custody as profile_payload_custody
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.projection.evidence_batch import (
    _capture_profile_evidence_preflight_reader,
    _gather_provider_directory_profile_tasks,
    _profile_owned_transaction_capture,
    _profile_preflight_projection_capture,
    _profile_preflight_reader_summary,
    _profile_projection_totals,
    _retain_profile_preflight_native_outcomes,
)
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import _ProfileCompactStageContext as _ProfileCompactStageContext
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCapacityAdmission as _ProviderDirectoryProfileCapacityAdmission,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCompactBatch as _ProviderDirectoryProfileCompactBatch,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceProjection as _ProviderDirectoryProfileEvidenceProjection,
)
from process.provider_directory_backend_wal_diagnostic import BackendWalDiagnosticResult

__all__ = (
    "_compact_window_projections",
    "_compact_worker_capture",
    "_compact_worker_wave_summary",
    "_consume_profile_compact_worker_outcomes",
    "_execute_compact_insert",
    "_execute_owned_compact_payload",
    "_execute_profile_compact_checked_statement",
    "_execute_provider_directory_profile_compact_batch",
    "_execute_provider_directory_profile_compact_statement",
    "_is_current_compact_worker",
    "_is_measured_compact_outcome",
    "_preflight_profile_compact_stage_capacity",
    "_preflight_profile_compact_window_capacity",
    "_project_owned_profile_compact_batch",
    "_project_provider_directory_profile_compact_batch",
    "_record_compact_worker_outcome",
    "_record_profile_compact_preflight_outcome",
    "_run_profile_compact_window",
)


async def _project_provider_directory_profile_compact_batch(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileCompactBatch,
    *,
    profile_count_sql: Callable[..., str],
    profile_sql_args_by_name: Mapping[str, Any],
    profile_params_by_name: Mapping[str, Any],
    reuse_borrowed: bool = False,
) -> _ProviderDirectoryProfileEvidenceProjection:
    """Read the exact row and logical-byte output for one compact batch."""

    if batch.kind != "npi" or batch.npi_start is None or batch.npi_end is None:
        raise RuntimeError("provider_directory_profile_capacity_copy_batch_unsupported")
    from process.provider_directory_generic_source_policy import is_source_storage_required

    reuse_borrowed = reuse_borrowed or is_source_storage_required()
    transaction = (
        monolith_attr("_provider_directory_profile_capacity_transaction")(reuse_borrowed=True)
        if reuse_borrowed
        else monolith_attr("_provider_directory_profile_capacity_transaction")()
    )
    async with (
        monolith_override("profile_scope_copy", profile_scope_copy).prepared_read_transaction(monolith_module()),
        transaction,
    ):
        projection_row = await monolith_override("db", db).first(
            profile_count_sql(
                **profile_sql_args_by_name,
                npi_start=batch.npi_start,
                npi_end=batch.npi_end,
            ),
            **profile_params_by_name,
            profile_npi_start=batch.npi_start,
            profile_npi_end=batch.npi_end,
        )
    if projection_row is None:
        raise RuntimeError("provider_directory_profile_compact_projection_missing")
    projection_map = monolith_attr("_pagination_checkpoint_row_mapping")(projection_row)
    try:
        projected_rows = int(projection_map["projected_rows"])
        projected_logical_bytes = int(projection_map["projected_logical_bytes"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("provider_directory_profile_compact_projection_invalid") from exc
    if projected_rows < 0 or projected_logical_bytes < 0:
        raise RuntimeError("provider_directory_profile_compact_projection_invalid")
    return monolith_override(
        "_ProviderDirectoryProfileEvidenceProjection", _ProviderDirectoryProfileEvidenceProjection
    )(
        projected_rows=projected_rows,
        projected_logical_bytes=projected_logical_bytes,
    )


async def _project_owned_profile_compact_batch(
    build,
    batch,
    profile_count_sql,
    profile_sql_args_by_name,
    profile_params_by_name,
    captures_by_task,
    coordinate,
    reader_slots,
):
    """Observe one original compact aggregate on its retained driver."""
    from process.provider_directory_artifact_scratch_reader import projection_slot

    async with projection_slot(reader_slots):
        async with monolith_override(
            "_capture_profile_evidence_preflight_reader", _capture_profile_evidence_preflight_reader
        )("compact_projection", coordinate, captures_by_task):
            return await monolith_override(
                "_project_provider_directory_profile_compact_batch", _project_provider_directory_profile_compact_batch
            )(
                build,
                batch,
                profile_count_sql=profile_count_sql,
                profile_sql_args_by_name=profile_sql_args_by_name,
                profile_params_by_name=profile_params_by_name,
                reuse_borrowed=True,
            )


async def _compact_window_projections(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileCompactBatch]],
    *,
    profile_count_sql: Callable[..., str],
    profile_sql_args_by_name: Mapping[str, Any],
    profile_params_by_name: Mapping[str, Any],
    reader_capture_by_phase: dict[str, Any] | None = None,
) -> dict[int, _ProviderDirectoryProfileEvidenceProjection]:
    """Project every compact coordinate and drain before the stage owner."""
    from process.provider_directory_artifact_scratch_reader import create_scratch_read_task

    captures_by_task: dict[Any, dict[str, Any]] = {}
    reader_slots = monolith_override("asyncio", asyncio).Semaphore(2)
    reader_tasks = []
    for batch_number, batch in window_coordinates:
        operation = (
            monolith_override(
                "_project_provider_directory_profile_compact_batch", _project_provider_directory_profile_compact_batch
            )(
                build,
                batch,
                profile_count_sql=profile_count_sql,
                profile_sql_args_by_name=profile_sql_args_by_name,
                profile_params_by_name=profile_params_by_name,
            )
            if reader_capture_by_phase is None
            else monolith_override("_project_owned_profile_compact_batch", _project_owned_profile_compact_batch)(
                build,
                batch,
                profile_count_sql,
                profile_sql_args_by_name,
                profile_params_by_name,
                captures_by_task,
                batch_number,
                reader_slots,
            )
        )
        reader_tasks.append(
            (batch_number, create_scratch_read_task(monolith_module(), operation, reader_slots=reader_slots))
        )
    try:
        projections = await monolith_override(
            "_gather_provider_directory_profile_tasks", _gather_provider_directory_profile_tasks
        )([task for _, task in reader_tasks])
    finally:
        if reader_capture_by_phase is not None:
            reader_capture_by_phase["projections"] = monolith_override(
                "_profile_preflight_projection_capture", _profile_preflight_projection_capture
            )(reader_tasks, captures_by_task)
            reader_capture_by_phase["native_readers"] = [
                (build, batch, coordinate, task, captures_by_task.get(task))
                for (coordinate, task), (_, batch) in zip(reader_tasks, window_coordinates, strict=True)
            ]
    if (
        reader_capture_by_phase is not None
        and reader_capture_by_phase["projections"]["status"] != "committed_measured_mixed_unclassified"
    ):
        raise RuntimeError("provider_directory_profile_compact_preflight_capture_incomplete")
    return {batch_number: projection for (batch_number, _), projection in zip(reader_tasks, projections, strict=True)}


async def _preflight_profile_compact_stage_capacity(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileCompactBatch]],
    projection_by_batch: Mapping[int, _ProviderDirectoryProfileEvidenceProjection],
) -> Mapping[int, _ProviderDirectoryProfileEvidenceProjection]:
    """Preserve the original compact stage count and reservation sequence."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    profile_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        build.profile_stage,
    )
    existing_rows = int(await monolith_override("db", db).scalar(f"SELECT count(*) FROM {profile_stage_ref};") or 0)
    projected_rows, projected_logical_bytes = monolith_override(
        "_profile_projection_totals", _profile_projection_totals
    )(projection_by_batch)
    if existing_rows + projected_rows > admission.geometry.max_profile_rows:
        raise RuntimeError("provider_directory_profile_capacity_profile_rows_projected")
    profile_stage_oid = await monolith_attr("_require_provider_directory_profile_stage_oid")(
        build.schema,
        build.profile_stage,
    )
    await monolith_attr("_project_provider_directory_profile_scratch_window")(
        "profile_stage",
        profile_stage_ref,
        profile_stage_oid,
        inserted_rows=projected_rows,
        inserted_logical_bytes=projected_logical_bytes,
        expected_persistence="p",
    )
    await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
        admission,
        control_operation_counts={
            "profile_payload": len(window_coordinates),
        },
    )
    return projection_by_batch


def _record_profile_compact_preflight_outcome(
    build,
    window_coordinates,
    admission,
    capture_by_phase,
    stage_captures_by_task,
):
    """Retain only this drained compact reader wave, without authority."""
    monolith_override("_retain_profile_preflight_native_outcomes", _retain_profile_preflight_native_outcomes)(
        build, window_coordinates, admission, capture_by_phase, stage_captures_by_task, compact=True
    )
    stage_capture = monolith_override("_profile_preflight_reader_summary", _profile_preflight_reader_summary)(
        stage_captures_by_task.get(monolith_override("asyncio", asyncio).current_task())
    )
    is_complete = (
        capture_by_phase.get("projections", {}).get("status") == "committed_measured_mixed_unclassified"
        and stage_capture["measurement_status"] == "complete"
    )
    admission.wal_tracker.owned_compact_preflight_outcomes[:] = [
        {
            "contract_id": "provider-directory-compact-preflight-reader-capture.v1",
            "build_id": build.build_id,
            "generation_id": build.generation_id,
            "coordinate": {
                "batch_start": window_coordinates[0][0] if window_coordinates else None,
                "batch_end": window_coordinates[-1][0] + 1 if window_coordinates else None,
            },
            "status": "committed_measured_mixed_unclassified" if is_complete else "accounting_incomplete",
            "accounting_authority": False,
            "reservation_refund": False,
            "projection_readers": capture_by_phase.get("projections"),
            "stage_reader": stage_capture,
        }
    ]


async def _preflight_profile_compact_window_capacity(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileCompactBatch]],
    *,
    profile_count_sql: Callable[..., str],
    profile_sql_args_by_name: Mapping[str, Any],
    profile_params_by_name: Mapping[str, Any],
) -> dict[int, _ProviderDirectoryProfileEvidenceProjection]:
    """Project and reserve only after every compact reader has drained."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return {}
    if admission.geometry.bounded_admission:
        admission.wal_tracker.owned_compact_preflight_outcomes.clear()
        admission.wal_tracker.owned_compact_preflight_native_outcomes.clear()
    if not admission.geometry.bounded_admission:
        projections = await monolith_override("_compact_window_projections", _compact_window_projections)(
            build,
            window_coordinates,
            profile_count_sql=profile_count_sql,
            profile_sql_args_by_name=profile_sql_args_by_name,
            profile_params_by_name=profile_params_by_name,
        )
        return await monolith_override(
            "_preflight_profile_compact_stage_capacity", _preflight_profile_compact_stage_capacity
        )(build, window_coordinates, projections)
    capture_by_phase: dict[str, Any] = {}
    stage_captures_by_task: dict[Any, dict[str, Any]] = {}
    try:
        projections = await monolith_override("_compact_window_projections", _compact_window_projections)(
            build,
            window_coordinates,
            profile_count_sql=profile_count_sql,
            profile_sql_args_by_name=profile_sql_args_by_name,
            profile_params_by_name=profile_params_by_name,
            reader_capture_by_phase=capture_by_phase,
        )
        async with monolith_override(
            "_capture_profile_evidence_preflight_reader", _capture_profile_evidence_preflight_reader
        )("compact_stage_preflight", "stage", stage_captures_by_task):
            stage_projection_by_batch = await monolith_override(
                "_preflight_profile_compact_stage_capacity", _preflight_profile_compact_stage_capacity
            )(build, window_coordinates, projections)
        stage_capture = stage_captures_by_task.get(monolith_override("asyncio", asyncio).current_task())
        if (
            stage_capture is None
            or stage_capture.get("reader_task") is not monolith_override("asyncio", asyncio).current_task()
            or stage_capture["measurement_status"] != "complete"
        ):
            raise RuntimeError("provider_directory_profile_compact_preflight_capture_incomplete")
        return stage_projection_by_batch
    finally:
        monolith_override("_record_profile_compact_preflight_outcome", _record_profile_compact_preflight_outcome)(
            build, window_coordinates, admission, capture_by_phase, stage_captures_by_task
        )


async def _execute_profile_compact_checked_statement(
    build, batch, statement_args_by_name, projection, *, reuse_borrowed
):
    """Keep immutable stage and row-projection checks inside the payload transaction."""
    transaction = (
        monolith_attr("_provider_directory_profile_capacity_transaction")(reuse_borrowed=True)
        if reuse_borrowed
        else monolith_attr("_provider_directory_profile_capacity_transaction")()
    )
    async with transaction:
        await monolith_attr("_assert_provider_directory_profile_stage_storage_identity")(
            build,
            stage_table=build.profile_stage,
            stage_field="profile_stage",
        )
        affected_rows = await monolith_override(
            "_execute_provider_directory_profile_compact_statement",
            _execute_provider_directory_profile_compact_statement,
        )(build, batch, **statement_args_by_name)
        if projection is not None and affected_rows > projection.projected_rows:
            raise RuntimeError("provider_directory_profile_compact_projection_exceeded")
    return affected_rows


def _record_compact_worker_outcome(admission, build, coordinate, outcome, failure, window, statements):
    """Retain the original native owner and its exact current-window custody."""
    task = monolith_override("asyncio", asyncio).current_task()
    owned_by_field = {
        "task": task,
        "outcome": outcome,
        "capture": None,
        "build": build,
        "batch": coordinate[1],
        "coordinate": coordinate[0],
        "statement_custody": statements[0] if len(statements) == 1 else None,
        "original_statement_custody": statements[0] if len(statements) == 1 else None,
        "admission": admission,
        "window": window,
    }
    admission.wal_tracker.owned_compact_worker_outcomes[task] = owned_by_field
    try:
        owned_by_field["capture"] = monolith_override(
            "_profile_owned_transaction_capture", _profile_owned_transaction_capture
        )(outcome, failure)
    except BaseException:
        if failure is None:
            raise
        failure.add_note("provider_directory_profile_compact_capture_failed")


async def _execute_provider_directory_profile_compact_batch(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileCompactBatch,
    *,
    copy_profiles_sql: str,
    profile_insert_sql: Callable[..., str],
    profile_sql_args_by_name: Mapping[str, Any],
    profile_params_by_name: Mapping[str, Any],
    projection: _ProviderDirectoryProfileEvidenceProjection | None = None,
    batch_number: int | None = None,
) -> int:
    """Execute the original compact statement and retain its owned native outcome."""
    statement_args_by_name = dict(
        copy_profiles_sql=copy_profiles_sql,
        profile_insert_sql=profile_insert_sql,
        profile_sql_args_by_name=profile_sql_args_by_name,
        profile_params_by_name=profile_params_by_name,
    )
    if monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get() is None:
        affected_rows = await monolith_override(
            "_execute_provider_directory_profile_compact_statement",
            _execute_provider_directory_profile_compact_statement,
        )(build, batch, **statement_args_by_name)
        if projection is not None and affected_rows > projection.projected_rows:
            raise RuntimeError("provider_directory_profile_compact_projection_exceeded")
        return affected_rows
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if getattr(getattr(admission, "geometry", None), "bounded_admission", False) is not True:
        return await monolith_override(
            "_execute_profile_compact_checked_statement", _execute_profile_compact_checked_statement
        )(build, batch, statement_args_by_name, projection, reuse_borrowed=False)
    statements = []
    token = monolith_attr("_PROFILE_COMPACT_STATEMENT_WAL").set(
        (monolith_override("asyncio", asyncio).current_task(), statements)
    )
    try:
        return await monolith_override("_execute_owned_compact_payload", _execute_owned_compact_payload)(
            admission, build, (batch_number, batch), statement_args_by_name, projection, statements
        )
    finally:
        monolith_attr("_PROFILE_COMPACT_STATEMENT_WAL").reset(token)


async def _execute_owned_compact_payload(admission, build, coordinate, statement_args_by_name, projection, statements):
    """Preserve the original terminal owner and primary failure with its root witness."""
    batch = coordinate[1]
    window = monolith_attr("_PROFILE_CAPACITY_MUTATION_WINDOW").get()
    outcome = None
    body_failure = None
    try:
        async with monolith_override("profile_owned_wal", profile_owned_wal).registry_owned_wal_transaction(
            monolith_override("db", db)
        ) as outcome:
            try:
                affected_rows = await monolith_override(
                    "_execute_profile_compact_checked_statement", _execute_profile_compact_checked_statement
                )(build, batch, statement_args_by_name, projection, reuse_borrowed=True)
            except BaseException as failure:
                body_failure = failure
                raise
    except BaseException as failure:
        native_outcome = getattr(failure, "outcome", outcome)
        monolith_override("_record_compact_worker_outcome", _record_compact_worker_outcome)(
            admission, build, coordinate, native_outcome, failure, window, statements
        )
        if body_failure is not None:
            raise body_failure from None
        raise
    monolith_override("_record_compact_worker_outcome", _record_compact_worker_outcome)(
        admission, build, coordinate, outcome, None, window, statements
    )
    return affected_rows


def _is_current_compact_worker(owned_by_field, admission, window, task, build, coordinate):
    """Match original custody without attaching stale work to another wave."""
    return (
        isinstance(window, tuple)
        and len(window) == 2
        and window[1] == "profile_stage"
        and isinstance(owned_by_field, dict)
        and owned_by_field.get("task") is task
        and owned_by_field.get("build") is build
        and owned_by_field.get("batch") is coordinate[1]
        and type(owned_by_field.get("coordinate")) is int
        and type(coordinate[0]) is int
        and owned_by_field.get("coordinate") == coordinate[0]
        and owned_by_field.get("admission") is admission
        and owned_by_field.get("window") is window
    )


def _is_measured_compact_outcome(outcome):
    """Require the same genuine native completion facts as preflight readers."""
    return (
        isinstance(outcome, monolith_override("profile_owned_wal", profile_owned_wal).OwnedWalTransaction)
        and outcome.is_committed
        and outcome.cleanup_complete
        and outcome.status == "committed_measured"
        and isinstance(outcome.measurement, monolith_override("BackendWalDiagnosticResult", BackendWalDiagnosticResult))
        and outcome.measurement.baseline.identity == outcome.measurement.final.identity
        and outcome.retained_pid == outcome.measurement.final.identity.pid
        and outcome.retained_driver is not None
    )


def _compact_worker_wave_summary(
    build, window_coordinates, tasks, captures, native_workers, matched_workers, unconsumed_workers
):
    """Describe only drained matching work, without authority or refunds."""
    return {
        "contract_id": "provider-directory-compact-owned-worker-capture.v1",
        "relation_class": "profile_stage",
        "generation_id": build.generation_id,
        "build_id": monolith_attr("_provider_directory_profile_build_id")(build),
        "coordinate": {"batch_start": window_coordinates[0][0], "batch_end": window_coordinates[-1][0] + 1},
        "expected_workers": len(tasks),
        "matched_workers": matched_workers,
        "unconsumed_workers": unconsumed_workers,
        "drained_workers": sum(task.done() for task in set(tasks)),
        "status": "committed_measured_mixed_unclassified"
        if tasks
        and len(set(tasks)) == len(tasks)
        and len({number for number, _ in window_coordinates}) == len(tasks)
        and matched_workers == len(tasks)
        and all(
            monolith_override("_is_measured_compact_outcome", _is_measured_compact_outcome)(
                worker["owner"].get("outcome")
            )
            for worker in native_workers
        )
        and not unconsumed_workers
        and all(
            task.done() and capture.get("measurement_status") == "complete"
            for task, capture in zip(tasks, captures, strict=True)
        )
        else "accounting_incomplete",
        "accounting_authority": False,
        "reservation_refund": False,
        "workers": captures,
    }


def _compact_worker_capture(owned_by_field, is_matched, task):
    """Validate original native and statement custody before any complete summary."""
    capture = owned_by_field.get("capture") if is_matched else None
    outcome = owned_by_field.get("outcome") if is_matched else None
    if not isinstance(capture, dict):
        capture = monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)(
            None, None
        )
    elif capture.get("measurement_status") == "complete" and (
        not monolith_override("_is_measured_compact_outcome", _is_measured_compact_outcome)(outcome)
        or owned_by_field.get("statement_custody") is not owned_by_field.get("original_statement_custody")
        or not monolith_override("profile_payload_custody", profile_payload_custody).matches(
            monolith_module(), owned_by_field.get("statement_custody"), outcome, task
        )
    ):
        capture = monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)(
            outcome
            if isinstance(outcome, monolith_override("profile_owned_wal", profile_owned_wal).OwnedWalTransaction)
            else None,
            None,
        )
        capture["status"] = "committed_accounting_incomplete" if capture["committed"] else "accounting_incomplete"
        capture["measurement_status"], capture["measurement"] = "incomplete", None
    return capture


def _consume_profile_compact_worker_outcomes(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    build: _ProviderDirectoryProfileBuild,
    tasks: list[asyncio.Task[int]],
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileCompactBatch]],
) -> None:
    """Keep this drained wave; unknown outstanding workers prevent reuse."""
    tracker = admission.wal_tracker
    window = monolith_attr("_PROFILE_CAPACITY_MUTATION_WINDOW").get()
    captures, native_workers = [], []
    native_by_field = {
        "build": build,
        "window": window,
        "admission": admission,
        "coordinates": tuple(window_coordinates),
        "status": "incomplete",
        "workers": native_workers,
        "accounting_authority": False,
        "reservation_refund": False,
    }
    tracker.owned_compact_wave_native_outcomes[:] = [native_by_field]
    matched_workers = 0
    for task, (number, batch) in zip(tasks, window_coordinates, strict=True):
        owned_by_field = tracker.owned_compact_worker_outcomes.get(task)
        native_workers.append({"coordinate": number, "task": task, "owner": owned_by_field})
        is_matched = monolith_override("_is_current_compact_worker", _is_current_compact_worker)(
            owned_by_field, admission, window, task, build, (number, batch)
        )
        if is_matched:
            tracker.owned_compact_worker_outcomes.pop(task)
        capture = monolith_override("_compact_worker_capture", _compact_worker_capture)(
            owned_by_field, is_matched, task
        )
        matched_workers += is_matched
        captures.append(
            {
                "batch_number": number,
                "kind": batch.kind,
                "npi_start": batch.npi_start,
                "npi_end": batch.npi_end,
                **capture,
            }
        )
    summary_by_field = monolith_override("_compact_worker_wave_summary", _compact_worker_wave_summary)(
        build,
        window_coordinates,
        tasks,
        captures,
        native_workers,
        matched_workers,
        len(tracker.owned_compact_worker_outcomes),
    )
    tracker.owned_compact_wave_outcomes[:] = [summary_by_field]
    if summary_by_field["status"] == "committed_measured_mixed_unclassified":
        native_by_field["status"] = "complete"


async def _run_profile_compact_window(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileCompactBatch]],
    context: _ProfileCompactStageContext,
    projection_by_batch: Mapping[int, _ProviderDirectoryProfileEvidenceProjection],
) -> list[int]:
    """Run the existing task budget and consume captures only after exact drain."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    is_bounded = getattr(getattr(admission, "geometry", None), "bounded_admission", False) is True
    if is_bounded:
        if admission.wal_tracker.owned_compact_worker_outcomes or any(
            wave["status"] != "complete" for wave in admission.wal_tracker.owned_compact_wave_native_outcomes
        ):
            raise RuntimeError("provider_directory_profile_compact_owned_capture_unconsumed")
        admission.wal_tracker.owned_compact_wave_outcomes.clear()
        admission.wal_tracker.owned_compact_wave_native_outcomes.clear()
    tasks = [
        monolith_override("asyncio", asyncio).create_task(
            monolith_override(
                "_execute_provider_directory_profile_compact_batch", _execute_provider_directory_profile_compact_batch
            )(
                build,
                batch,
                copy_profiles_sql=context.copy_profiles_sql,
                profile_insert_sql=context.profile_insert_sql,
                profile_sql_args_by_name=context.profile_sql_args_by_name,
                profile_params_by_name=context.profile_params_by_name,
                projection=projection_by_batch.get(number),
                batch_number=number,
            )
        )
        for number, batch in window_coordinates
    ]
    failure = None
    try:
        return await monolith_override(
            "_gather_provider_directory_profile_tasks", _gather_provider_directory_profile_tasks
        )(tasks)
    except BaseException as error:
        failure = error
        raise
    finally:
        if is_bounded:
            try:
                monolith_override("_consume_profile_compact_worker_outcomes", _consume_profile_compact_worker_outcomes)(
                    admission, build, tasks, window_coordinates
                )
            except BaseException:
                if failure is None:
                    raise
            else:
                if (
                    failure is None
                    and admission.wal_tracker.owned_compact_wave_outcomes[0]["status"]
                    != "committed_measured_mixed_unclassified"
                ):
                    raise RuntimeError("provider_directory_profile_compact_owned_capture_incomplete")


async def _execute_provider_directory_profile_compact_statement(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileCompactBatch,
    *,
    copy_profiles_sql: str,
    profile_insert_sql: Callable[..., str],
    profile_sql_args_by_name: Mapping[str, Any],
    profile_params_by_name: Mapping[str, Any],
) -> int:
    """Execute one immutable compact-plan coordinate."""

    if batch.kind == "copy":
        return await monolith_override("_execute_compact_insert", _execute_compact_insert)(
            copy_profiles_sql,
            source_ids=list(build.source_ids),
            retained_source_ids=list(build.retained_source_ids),
            profile_as_of=build.profile_as_of,
        )
    if batch.kind != "npi" or batch.npi_start is None or batch.npi_end is None:
        raise RuntimeError("provider_directory_profile_compact_batch_invalid")
    return await monolith_override("_execute_compact_insert", _execute_compact_insert)(
        profile_insert_sql(
            **profile_sql_args_by_name,
            npi_start=batch.npi_start,
            npi_end=batch.npi_end,
        ),
        **profile_params_by_name,
        profile_npi_start=batch.npi_start,
        profile_npi_end=batch.npi_end,
    )


async def _execute_compact_insert(statement, **params):
    """Retain this worker's single exact compact INSERT and root witness."""
    capture = monolith_attr("_PROFILE_COMPACT_STATEMENT_WAL").get()
    if capture is None:
        return monolith_override("_coerce_rowcount", _coerce_rowcount)(
            await monolith_override("db", db).status(statement, **params)
        )
    task, statements = capture
    if task is not monolith_override("asyncio", asyncio).current_task() or statements:
        raise RuntimeError("provider_directory_profile_compact_statement_owner_invalid")
    custody = monolith_override("profile_payload_custody", profile_payload_custody).statement(statement, params)
    statements.append(custody)
    return await monolith_override("profile_payload_custody", profile_payload_custody).execute(
        monolith_module(), custody
    )
