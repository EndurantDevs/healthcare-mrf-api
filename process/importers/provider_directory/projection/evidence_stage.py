# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile evidence window execution and stage population."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from typing import Any

from db.models import (
    ProviderDirectoryDatasetAffiliationOrganization,
    ProviderDirectoryDatasetResource,
    ProviderDirectoryEndpoint,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryOrganization,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryPractitioner,
    ProviderDirectoryPractitionerRole,
    ProviderDirectorySource,
    db,
)
from process import provider_directory_owned_wal_transaction as profile_owned_wal
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_target_wal_witness as profile_statement_wal
from process.importers.provider_directory.compat import monolith_attr, monolith_logger, monolith_override
from process.importers.provider_directory.projection.evidence_batch import (
    _advance_profile_evidence_batch_progress,
    _execute_profile_evidence_batch,
    _gather_provider_directory_profile_tasks,
    _log_profile_evidence_batch_started,
    _preflight_profile_evidence_window_capacity,
    _prepare_profile_evidence_bucket_indexes,
    _profile_evidence_statement_capture,
    _profile_owned_transaction_capture,
    _provider_directory_profile_frozen_wave_end,
    _provider_directory_profile_window_end,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBatchPlan as _ProviderDirectoryProfileBatchPlan,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCapacityAdmission as _ProviderDirectoryProfileCapacityAdmission,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceBatch as _ProviderDirectoryProfileEvidenceBatch,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceProjection as _ProviderDirectoryProfileEvidenceProjection,
)
from process.provider_directory_backend_wal_diagnostic import BackendWalDiagnosticResult

__all__ = (
    "_consume_bounded_evidence_outcomes",
    "_consume_profile_evidence_worker_outcomes",
    "_evidence_worker_capture",
    "_execute_bounded_evidence_window",
    "_execute_bounded_profile_evidence_plan",
    "_execute_owned_profile_evidence_batch",
    "_finish_profile_evidence_window",
    "_initialize_profile_evidence_plan",
    "_is_current_evidence_worker",
    "_is_measured_evidence_outcome",
    "_populate_provider_directory_profile_evidence_stage",
    "_profile_evidence_window_end",
    "_record_profile_evidence_worker_outcome",
    "_run_profile_evidence_window",
    "_start_profile_evidence_window",
    "_validate_profile_evidence_artifact_scope",
)


def _profile_evidence_window_end(
    build: _ProviderDirectoryProfileBuild,
    batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...],
    batch_number: int,
) -> int:
    """Return the frozen or configured end of one evidence wave."""
    frozen_waves = build.batch_plan.evidence_waves if build.batch_plan is not None else ()
    if frozen_waves:
        return monolith_override(
            "_provider_directory_profile_frozen_wave_end", _provider_directory_profile_frozen_wave_end
        )(
            frozen_waves,
            start_batch=batch_number,
            total_batches=len(batches),
        )
    return monolith_override("_provider_directory_profile_window_end", _provider_directory_profile_window_end)(
        batches,
        batch_number,
        monolith_attr("_provider_directory_profile_evidence_window_size")(),
    )


async def _start_profile_evidence_window(
    build: _ProviderDirectoryProfileBuild,
    batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...],
    batch_number: int,
    window_end: int,
    prepared_relations: set[str],
) -> tuple[
    list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    dict[int, float],
]:
    """Log and prepare every coordinate in one evidence wave."""
    window_coordinates = list(enumerate(batches[batch_number:window_end], batch_number))
    started_at_by_batch: dict[int, float] = {}
    for window_batch_number, batch in window_coordinates:
        started_at_by_batch[window_batch_number] = monolith_override("time", time).monotonic()
        monolith_override("_log_profile_evidence_batch_started", _log_profile_evidence_batch_started)(
            batch,
            window_batch_number,
            len(batches),
        )
        await monolith_override("_prepare_profile_evidence_bucket_indexes", _prepare_profile_evidence_bucket_indexes)(
            build,
            batch,
            prepared_relations,
        )
    return window_coordinates, started_at_by_batch


async def _validate_profile_evidence_artifact_scope(
    build: _ProviderDirectoryProfileBuild,
    prepared_relations: set[str],
) -> None:
    """Recheck admitted artifact scratch after bucket-index preparation."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None and prepared_relations:
        await monolith_attr("_assert_provider_directory_profile_capacity_scratch")(
            "artifact_scope",
            (
                monolith_attr("_unscoped_qt")(build.schema, relation_name)
                for relation_name in (monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get().values())
            ),
        )


async def _finish_profile_evidence_window(
    build: _ProviderDirectoryProfileBuild,
    batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...],
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    affected_rows_by_batch: list[Any],
    started_at_by_batch: Mapping[int, float],
    *,
    checkpointed: bool,
    start_batch: int,
) -> None:
    """Advance, log, and capacity-check one completed evidence wave."""
    for (window_batch_number, batch), affected_rows in zip(
        window_coordinates,
        affected_rows_by_batch,
        strict=True,
    ):
        if checkpointed:
            await monolith_override(
                "_advance_profile_evidence_batch_progress", _advance_profile_evidence_batch_progress
            )(
                build,
                batch,
                batch_number=window_batch_number,
                total_batches=len(batches),
                start_batch=start_batch,
            )
        monolith_logger().info(
            "Completed Provider Directory Profile evidence batch %d/%d rows=%d elapsed_seconds=%.3f",
            window_batch_number + 1,
            len(batches),
            affected_rows,
            monolith_override("time", time).monotonic() - started_at_by_batch[window_batch_number],
        )
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None:
        evidence_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(
            build,
            build.evidence_stage,
        )
        evidence_rows = int(
            await monolith_override("db", db).scalar(f"SELECT count(*) FROM {evidence_stage_ref};") or 0
        )
        await monolith_attr("_assert_provider_directory_profile_capacity_scratch")(
            "evidence_stage",
            (evidence_stage_ref,),
            observed_rows=evidence_rows,
            maximum_rows=admission.geometry.max_evidence_rows,
        )


def _record_profile_evidence_worker_outcome(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    worker: asyncio.Task[Any],
    outcome: profile_owned_wal.OwnedWalTransaction | None,
    failure: BaseException | None,
    statement_witness: profile_statement_wal.TargetStatementWalWitness | None = None,
    *,
    build: _ProviderDirectoryProfileBuild,
    coordinate: tuple[int | None, _ProviderDirectoryProfileEvidenceBatch],
    window: Any,
) -> None:
    """Keep bounded workers' original custody before diagnostic serialization."""
    is_bounded = getattr(getattr(admission, "geometry", None), "bounded_admission", False) is True
    owned_by_field = {
        "task": monolith_override("asyncio", asyncio).current_task(),
        "outcome": outcome,
        "statement_witness": statement_witness,
        "capture": None,
        "build": build,
        "batch": coordinate[1],
        "coordinate": coordinate[0],
        "admission": admission,
        "window": window,
    }
    if is_bounded:
        admission.wal_tracker.owned_evidence_worker_outcomes[worker] = owned_by_field
    try:
        capture_by_field = monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)(
            outcome, failure
        )
        measurement = (
            outcome.measurement
            if outcome is not None and capture_by_field["measurement_status"] == "complete"
            else None
        )
        capture_by_field.update(
            monolith_override("_profile_evidence_statement_capture", _profile_evidence_statement_capture)(
                measurement, statement_witness
            )
        )
        if capture_by_field["committed"] and capture_by_field["statement_reconciliation_status"] != "complete":
            capture_by_field["status"] = "committed_accounting_incomplete"
    except BaseException:
        if failure is None:
            raise
        failure.add_note("provider_directory_profile_evidence_capture_failed")
    else:
        if is_bounded:
            owned_by_field["capture"] = capture_by_field
        else:
            admission.wal_tracker.owned_evidence_worker_outcomes[worker] = capture_by_field


async def _execute_owned_profile_evidence_batch(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
    copy_sql: Any,
    sql_refs: Mapping[str, str],
    projection: _ProviderDirectoryProfileEvidenceProjection | None,
    *,
    batch_number: int | None = None,
) -> int:
    """Own one existing evidence worker through its commit and final capture."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return await monolith_override("_execute_profile_evidence_batch", _execute_profile_evidence_batch)(
            build, batch, copy_sql, sql_refs, projection
        )
    outcome = None
    worker = monolith_override("asyncio", asyncio).current_task()
    witnesses = []
    window = monolith_attr("_PROFILE_CAPACITY_MUTATION_WINDOW").get()
    token = monolith_attr("_PROFILE_EVIDENCE_STATEMENT_WAL").set((worker, witnesses))
    try:
        try:
            async with monolith_override("profile_owned_wal", profile_owned_wal).registry_owned_wal_transaction(
                monolith_override("db", db)
            ) as outcome:
                affected_rows = await monolith_override(
                    "_execute_profile_evidence_batch", _execute_profile_evidence_batch
                )(build, batch, copy_sql, sql_refs, projection)
        except BaseException as failure:
            monolith_override("_record_profile_evidence_worker_outcome", _record_profile_evidence_worker_outcome)(
                admission,
                worker,
                getattr(failure, "outcome", outcome),
                failure,
                witnesses[0] if len(witnesses) == 1 else None,
                build=build,
                coordinate=(batch_number, batch),
                window=window,
            )
            raise
        monolith_override("_record_profile_evidence_worker_outcome", _record_profile_evidence_worker_outcome)(
            admission,
            worker,
            outcome,
            None,
            witnesses[0] if len(witnesses) == 1 else None,
            build=build,
            coordinate=(batch_number, batch),
            window=window,
        )
        return affected_rows
    finally:
        monolith_attr("_PROFILE_EVIDENCE_STATEMENT_WAL").reset(token)


def _is_current_evidence_worker(owned_by_field, admission, window, task, build, coordinate):
    """Match the original task, source batch and mutation-window custody."""
    return (
        isinstance(window, tuple)
        and len(window) == 2
        and window[1] == "evidence_stage"
        and isinstance(owned_by_field, dict)
        and owned_by_field.get("task") is task
        and owned_by_field.get("build") is build
        and type(owned_by_field.get("coordinate")) is int
        and type(coordinate[0]) is int
        and owned_by_field.get("coordinate") == coordinate[0]
        and owned_by_field.get("batch") is coordinate[1]
        and owned_by_field.get("admission") is admission
        and owned_by_field.get("window") is window
    )


def _is_measured_evidence_outcome(outcome):
    """Require genuine confirmed native completion, never serialized status alone."""
    return (
        isinstance(outcome, monolith_override("profile_owned_wal", profile_owned_wal).OwnedWalTransaction)
        and outcome.is_committed
        and outcome.cleanup_complete
        and outcome.status == "committed_measured"
        and isinstance(outcome.measurement, monolith_override("BackendWalDiagnosticResult", BackendWalDiagnosticResult))
        and outcome.measurement.baseline.identity == outcome.measurement.final.identity
    )


def _evidence_worker_capture(owned_by_field, is_matched):
    """Fail diagnostics closed when original native or statement evidence is absent."""
    capture_by_field = owned_by_field.get("capture") if is_matched else None
    outcome = owned_by_field.get("outcome") if is_matched else None
    witness = owned_by_field.get("statement_witness") if is_matched else None
    if not isinstance(capture_by_field, dict):
        return monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)(None, None)
    if capture_by_field.get("measurement_status") == "complete" and (
        outcome is None
        or not monolith_override("_is_measured_evidence_outcome", _is_measured_evidence_outcome)(outcome)
        or not isinstance(
            witness, monolith_override("profile_statement_wal", profile_statement_wal).TargetStatementWalWitness
        )
        or monolith_override("_profile_evidence_statement_capture", _profile_evidence_statement_capture)(
            outcome.measurement, witness
        )["statement_reconciliation_status"]
        != "complete"
    ):
        capture_by_field = dict(capture_by_field)
        capture_by_field["status"] = (
            "committed_accounting_incomplete"
            if isinstance(outcome, monolith_override("profile_owned_wal", profile_owned_wal).OwnedWalTransaction)
            and outcome.is_committed
            else "accounting_incomplete"
        )
        capture_by_field["measurement_status"], capture_by_field["measurement"] = "incomplete", None
    return capture_by_field


def _consume_bounded_evidence_outcomes(admission, build, tasks, window_coordinates):
    """Consume exact matches once; retain unknown work and only the current wave."""
    tracker = admission.wal_tracker
    window = monolith_attr("_PROFILE_CAPACITY_MUTATION_WINDOW").get()
    native_workers, captures = [], []
    native_by_field = {
        "build": build,
        "admission": admission,
        "window": window,
        "coordinates": tuple(window_coordinates),
        "status": "incomplete",
        "workers": native_workers,
        "accounting_authority": False,
        "reservation_refund": False,
    }
    tracker.owned_evidence_wave_native_outcomes[:] = [native_by_field]
    matched_workers = 0
    for task, (number, batch) in zip(tasks, window_coordinates, strict=True):
        owned_by_field = tracker.owned_evidence_worker_outcomes.get(task)
        native_workers.append({"coordinate": number, "task": task, "owner": owned_by_field})
        is_matched = monolith_override("_is_current_evidence_worker", _is_current_evidence_worker)(
            owned_by_field, admission, window, task, build, (number, batch)
        )
        if is_matched:
            tracker.owned_evidence_worker_outcomes.pop(task)
        matched_workers += is_matched
        captures.append(
            monolith_override("_evidence_worker_capture", _evidence_worker_capture)(owned_by_field, is_matched)
        )
    complete = (
        bool(tasks)
        and len(set(tasks)) == len(tasks)
        and len({number for number, _ in window_coordinates}) == len(tasks)
        and matched_workers == len(tasks)
        and not tracker.owned_evidence_worker_outcomes
        and all(
            task.done()
            and capture.get("status") == "committed_measured"
            and capture.get("measurement_status") == "complete"
            for task, capture in zip(tasks, captures, strict=True)
        )
    )
    if complete:
        native_by_field["status"] = "complete"
    return captures, complete, matched_workers, len(tracker.owned_evidence_worker_outcomes)


def _consume_profile_evidence_worker_outcomes(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    build: _ProviderDirectoryProfileBuild,
    tasks: list[asyncio.Task[Any]],
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
) -> dict[str, Any]:
    """Consume every drained worker's evidence, including unknown exposure."""
    tracker = admission.wal_tracker
    if getattr(getattr(admission, "geometry", None), "bounded_admission", False) is True:
        captures, complete, matched_workers, unconsumed_workers = monolith_override(
            "_consume_bounded_evidence_outcomes", _consume_bounded_evidence_outcomes
        )(admission, build, tasks, window_coordinates)
    else:
        captures = []
        for task in tasks:
            capture = tracker.owned_evidence_worker_outcomes.pop(task, None)
            if capture is None:
                capture = monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)(
                    None, None
                )
            captures.append(capture)
        complete = (
            bool(tasks)
            and len(set(tasks)) == len(tasks)
            and all(task.done() for task in tasks)
            and all(
                capture["status"] == "committed_measured" and capture["measurement_status"] == "complete"
                for capture in captures
            )
        )
        matched_workers, unconsumed_workers = len(tasks), len(tracker.owned_evidence_worker_outcomes)
    wave_outcome_by_field = {
        "contract_id": "provider-directory-evidence-owned-worker-capture.v2",
        "coordinate": {"batch_start": window_coordinates[0][0], "batch_end": window_coordinates[-1][0] + 1},
        "expected_workers": len(tasks),
        "matched_workers": matched_workers,
        "unconsumed_workers": unconsumed_workers,
        "drained_workers": sum(task.done() for task in set(tasks)),
        "status": "committed_measured_mixed_unclassified" if complete else "accounting_incomplete",
        "accounting_authority": False,
        "reservation_refund": False,
        "workers": captures,
    }
    tracker.owned_evidence_wave_outcomes[:] = [wave_outcome_by_field]
    return wave_outcome_by_field


async def _run_profile_evidence_window(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    copy_evidence_sql: Any,
    evidence_sql_refs_by_name: Mapping[str, str],
    projection_by_batch: Mapping[int, _ProviderDirectoryProfileEvidenceProjection],
) -> list[Any]:
    """Execute all fact coordinates in one admitted evidence wave."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if getattr(getattr(admission, "geometry", None), "bounded_admission", False) is True:
        if admission.wal_tracker.owned_evidence_worker_outcomes or any(
            wave["status"] != "complete" for wave in admission.wal_tracker.owned_evidence_wave_native_outcomes
        ):
            raise RuntimeError("provider_directory_profile_evidence_owned_capture_unconsumed")
        admission.wal_tracker.owned_evidence_wave_outcomes.clear()
        admission.wal_tracker.owned_evidence_wave_native_outcomes.clear()
    consume_outcomes = monolith_override(
        "_consume_profile_evidence_worker_outcomes", _consume_profile_evidence_worker_outcomes
    )
    exec_owned = monolith_override("_execute_owned_profile_evidence_batch", _execute_owned_profile_evidence_batch)
    gather_tasks = monolith_override(
        "_gather_provider_directory_profile_tasks", _gather_provider_directory_profile_tasks
    )
    asyncio_mod = monolith_override("asyncio", asyncio)
    _observe_profile_capacity_wave = monolith_attr("_observe_profile_capacity_wave")
    stage_ref = monolith_attr("_provider_directory_profile_build_ref")(build, build.evidence_stage)
    wave_coords = {"batch_start": window_coordinates[0][0], "batch_end": window_coordinates[-1][0] + 1}
    async with _observe_profile_capacity_wave(
        "evidence", {"evidence_stage": stage_ref}, coordinate_by_field=wave_coords
    ):
        admission = monolith_attr("_provider_directory_profile_capacity_admission")()
        tasks = [
            asyncio_mod.create_task(
                exec_owned(
                    build,
                    batch,
                    copy_evidence_sql,
                    evidence_sql_refs_by_name,
                    projection_by_batch.get(window_batch_number),
                    batch_number=window_batch_number,
                )
            )
            for window_batch_number, batch in window_coordinates
        ]
        try:
            affected_rows = await gather_tasks(tasks)
        except BaseException as failure:
            if admission is not None:
                try:
                    consume_outcomes(admission, build, tasks, window_coordinates)
                except BaseException:
                    failure.add_note("provider_directory_profile_evidence_consume_failed")
            raise
        if admission is not None:
            wave_outcome = consume_outcomes(admission, build, tasks, window_coordinates)
            if wave_outcome["status"] != "committed_measured_mixed_unclassified":
                raise RuntimeError("provider_directory_profile_evidence_owned_capture_incomplete")
        return affected_rows


async def _initialize_profile_evidence_plan(
    build: _ProviderDirectoryProfileBuild,
    batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...],
    start_batch: int,
    checkpointed: bool,
) -> None:
    """Validate and publish the starting evidence checkpoint coordinate."""
    if start_batch < 0 or start_batch > len(batches):
        raise RuntimeError("provider_directory_profile_evidence_checkpoint_invalid")
    if checkpointed:
        await monolith_attr("_mark_provider_directory_profile_batch_progress")(
            build,
            phase="evidence",
            completed_batches=start_batch,
            total_batches=len(batches),
            resumed_from_batch=start_batch,
        )


async def _execute_bounded_evidence_window(build, window_coordinates, copy_evidence_sql, evidence_sql_refs_by_name):
    """Admit, execute, and settle one prepared evidence window."""
    _profile_capacity_mutation_window = monolith_attr("_profile_capacity_mutation_window")
    async with _profile_capacity_mutation_window(
        "evidence_stage", (monolith_attr("_provider_directory_profile_build_ref")(build, build.evidence_stage),)
    ):
        _preflight_profile_evidence = monolith_override(
            "_preflight_profile_evidence_window_capacity", _preflight_profile_evidence_window_capacity
        )
        projection_by_batch = await _preflight_profile_evidence(build, window_coordinates, evidence_sql_refs_by_name)
        _run_profile_evidence_window = monolith_override(
            "_run_profile_evidence_window", globals()["_run_profile_evidence_window"]
        )
        affected_rows_by_batch = await _run_profile_evidence_window(
            build,
            window_coordinates,
            copy_evidence_sql,
            evidence_sql_refs_by_name,
            projection_by_batch,
        )
    return affected_rows_by_batch


async def _execute_bounded_profile_evidence_plan(
    build: _ProviderDirectoryProfileBuild,
    batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...],
    *,
    start_batch: int,
    checkpointed: bool,
    copy_evidence_sql: Any,
    evidence_sql_refs_by_name: Mapping[str, str],
) -> None:
    """Execute one bounded evidence plan from its durable checkpoint."""
    await monolith_override("_initialize_profile_evidence_plan", _initialize_profile_evidence_plan)(
        build,
        batches,
        start_batch,
        checkpointed,
    )
    prepared_relations: set[str] = set()
    batch_number = start_batch
    while batch_number < len(batches):
        window_end = monolith_override("_profile_evidence_window_end", _profile_evidence_window_end)(
            build,
            batches,
            batch_number,
        )
        window_coordinates, started_at_by_batch = await monolith_override(
            "_start_profile_evidence_window", _start_profile_evidence_window
        )(
            build,
            batches,
            batch_number,
            window_end,
            prepared_relations,
        )
        await monolith_override("_validate_profile_evidence_artifact_scope", _validate_profile_evidence_artifact_scope)(
            build,
            prepared_relations,
        )
        _execute_bounded_evidence_window = monolith_override(
            "_execute_bounded_evidence_window", globals()["_execute_bounded_evidence_window"]
        )
        affected_rows_by_batch = await _execute_bounded_evidence_window(
            build,
            window_coordinates,
            copy_evidence_sql,
            evidence_sql_refs_by_name,
        )
        await monolith_override("_finish_profile_evidence_window", _finish_profile_evidence_window)(
            build,
            batches,
            window_coordinates,
            affected_rows_by_batch,
            started_at_by_batch,
            checkpointed=checkpointed,
            start_batch=start_batch,
        )
        batch_number = window_end


def _profile_evidence_sql_refs(
    build: _ProviderDirectoryProfileBuild,
    evidence_stage_ref: str,
) -> dict[str, str]:
    qt_fn = monolith_attr("_qt")
    payload_rel_fn = monolith_attr("_artifact_payload_relation")
    return {
        "target_ref": evidence_stage_ref,
        "source_ref": qt_fn(
            build.schema, monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
        ),
        "practitioner_ref": qt_fn(
            build.schema,
            monolith_override("ProviderDirectoryPractitioner", ProviderDirectoryPractitioner).__tablename__,
        ),
        "role_ref": qt_fn(
            build.schema,
            monolith_override("ProviderDirectoryPractitionerRole", ProviderDirectoryPractitionerRole).__tablename__,
        ),
        "organization_ref": qt_fn(
            build.schema,
            monolith_override("ProviderDirectoryOrganization", ProviderDirectoryOrganization).__tablename__,
        ),
        "affiliation_ref": qt_fn(
            build.schema,
            monolith_override(
                "ProviderDirectoryOrganizationAffiliation", ProviderDirectoryOrganizationAffiliation
            ).__tablename__,
        ),
        "affiliation_organization_ref": payload_rel_fn(
            build.schema,
            monolith_override(
                "ProviderDirectoryDatasetAffiliationOrganization", ProviderDirectoryDatasetAffiliationOrganization
            ),
            build.named_datasets,
        ),
        "service_ref": qt_fn(
            build.schema,
            monolith_override("ProviderDirectoryHealthcareService", ProviderDirectoryHealthcareService).__tablename__,
        ),
        "endpoint_ref": qt_fn(
            build.schema, monolith_override("ProviderDirectoryEndpoint", ProviderDirectoryEndpoint).__tablename__
        ),
        "dataset_resource_ref": payload_rel_fn(
            build.schema,
            monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource),
            build.named_datasets,
        ),
    }


async def _finalize_profile_evidence_stage_capacity(
    build: _ProviderDirectoryProfileBuild,
    evidence_stage_ref: str,
    *,
    checkpointed: bool,
) -> None:
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if capacity_admission is not None:
        await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
            capacity_admission,
            control_operation_counts={"evidence_stage_analyze": 1},
        )
    await monolith_attr("_provider_directory_profile_capacity_status")(f"ANALYZE {evidence_stage_ref};")
    if capacity_admission is not None:
        evidence_rows = int(
            await monolith_override("db", db).scalar(f"SELECT count(*) FROM {evidence_stage_ref};") or 0
        )
        await monolith_attr("_assert_provider_directory_profile_capacity_scratch")(
            "evidence_stage",
            (evidence_stage_ref,),
            observed_rows=evidence_rows,
            maximum_rows=capacity_admission.geometry.max_evidence_rows,
        )
    if checkpointed:
        await monolith_attr("_mark_profile_build_checkpoint_state")(build, "evidence_complete")


async def _populate_provider_directory_profile_evidence_stage(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_evidence_target: bool,
    bounded: bool = False,
    start_batch: int = 0,
    checkpointed: bool = False,
    batch_plan: _ProviderDirectoryProfileBatchPlan | None = None,
) -> None:
    """Populate one registered evidence stage and build serving indexes."""
    include_copy_batch = monolith_attr("_is_profile_copy_batch_required")(
        source_ids=build.source_ids,
        retained_source_ids=build.retained_source_ids,
        has_existing_artifacts=has_evidence_target,
    )
    evidence_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(build, build.evidence_stage)
    artifact_mod = monolith_override("profile_artifact", profile_artifact)
    copy_evidence_sql = artifact_mod.copy_existing_evidence_sql(
        source_ref=monolith_attr("_provider_directory_profile_build_ref")(build, artifact_mod.PROFILE_EVIDENCE_TABLE),
        target_ref=evidence_stage_ref,
    )
    evidence_sql_refs_by_name = _profile_evidence_sql_refs(build, evidence_stage_ref)
    if not bounded:
        active_db = monolith_override("db", db)
        if include_copy_batch:
            await active_db.status(
                copy_evidence_sql,
                source_ids=list(build.source_ids),
                retained_source_ids=list(build.retained_source_ids),
                profile_as_of=build.profile_as_of,
            )
        await active_db.status(
            artifact_mod.profile_evidence_insert_sql(**evidence_sql_refs_by_name),
            source_ids=list(build.source_ids),
            dataset_ids=list(build.dataset_ids),
            profile_as_of=build.profile_as_of,
        )
    else:
        evidence_batches = (
            batch_plan.evidence_batches
            if batch_plan is not None
            else monolith_attr("_provider_directory_profile_evidence_batches")(
                build, has_existing_artifacts=has_evidence_target
            )
        )
        await monolith_override("_execute_bounded_profile_evidence_plan", _execute_bounded_profile_evidence_plan)(
            build,
            evidence_batches,
            start_batch=start_batch,
            checkpointed=checkpointed,
            copy_evidence_sql=copy_evidence_sql,
            evidence_sql_refs_by_name=evidence_sql_refs_by_name,
        )
    await _finalize_profile_evidence_stage_capacity(build, evidence_stage_ref, checkpointed=checkpointed)
