# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile evidence batch execution and preflight capacity helpers."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Mapping
from typing import Any

from db.models import db
from process import provider_directory_owned_wal_transaction as profile_owned_wal
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_control_custody as profile_control_custody
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process import provider_directory_profile_target_wal_witness as profile_statement_wal
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.projection.bucket_index import _assert_provider_directory_profile_bucket_index
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCompactBatch as _ProviderDirectoryProfileCompactBatch,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceBatch as _ProviderDirectoryProfileEvidenceBatch,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceProjection as _ProviderDirectoryProfileEvidenceProjection,
)
from process.provider_directory_backend_wal_diagnostic import BackendWalDiagnosticResult

__all__ = (
    "_advance_profile_evidence_batch_progress",
    "_assert_evidence_batch_storage",
    "_capture_profile_evidence_preflight_reader",
    "_evidence_window_projections",
    "_execute_profile_evidence_batch",
    "_execute_profile_evidence_batch_statement",
    "_execute_profile_evidence_insert_statement",
    "_gather_provider_directory_profile_tasks",
    "_is_native_preflight_reader_complete",
    "_log_profile_evidence_batch_started",
    "_native_preflight_projection_entries",
    "_preflight_profile_evidence_stage_capacity",
    "_preflight_profile_evidence_window_capacity",
    "_prepare_profile_evidence_bucket_indexes",
    "_profile_evidence_batch_params",
    "_profile_evidence_statement_capture",
    "_profile_evidence_transaction_capture",
    "_profile_owned_transaction_capture",
    "_profile_preflight_projection_capture",
    "_profile_preflight_reader_summary",
    "_profile_projection_totals",
    "_project_owned_profile_evidence_batch",
    "_project_profile_evidence_batch",
    "_project_profile_evidence_batch_with_capacity",
    "_provider_directory_profile_frozen_wave_end",
    "_provider_directory_profile_window_end",
    "_resolve_evidence_batch_projection",
    "_retain_profile_preflight_native_outcomes",
)


async def _execute_profile_evidence_batch(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
    copy_evidence_sql: Any,
    evidence_sql_refs_by_name: Mapping[str, str],
    projection: _ProviderDirectoryProfileEvidenceProjection | None = None,
) -> int:
    """Execute one bounded evidence batch under finite session limits."""

    if monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get() is None:
        return await monolith_override(
            "_execute_profile_evidence_batch_statement", _execute_profile_evidence_batch_statement
        )(
            build,
            batch,
            copy_evidence_sql,
            evidence_sql_refs_by_name,
            projection,
        )
    transaction = (
        monolith_attr("_provider_directory_profile_capacity_transaction")(reuse_borrowed=True)
        if monolith_override("db", db)._transaction_binding(borrowed_only=True) is not None
        else monolith_attr("_provider_directory_profile_capacity_transaction")()
    )
    async with transaction:
        return await monolith_override(
            "_execute_profile_evidence_batch_statement", _execute_profile_evidence_batch_statement
        )(
            build,
            batch,
            copy_evidence_sql,
            evidence_sql_refs_by_name,
            projection,
        )


async def _assert_evidence_batch_storage(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
) -> None:
    """Reverify stage and scoped bucket indexes before evidence DML."""
    if monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get() is None:
        return
    await monolith_attr("_assert_provider_directory_profile_stage_storage_identity")(
        build,
        stage_table=build.evidence_stage,
        stage_field="evidence_stage",
    )
    if batch.role_bucket_count <= 1:
        return
    for relation_name in monolith_attr("_provider_directory_profile_bucket_relations")(batch.fact_type):
        await monolith_override(
            "_assert_provider_directory_profile_bucket_index", _assert_provider_directory_profile_bucket_index
        )(
            build.schema,
            relation_name,
            lock_relation=True,
        )


def _profile_evidence_batch_params(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
) -> dict[str, Any]:
    """Return exact SQL parameters for one immutable fact coordinate."""
    params_by_name = {
        "source_ids": [batch.source_id],
        "dataset_ids": [batch.dataset_id],
        "profile_as_of": build.profile_as_of,
    }
    if batch.role_bucket_count > 1:
        params_by_name.update(
            {
                "profile_role_bucket_count": batch.role_bucket_count,
                "profile_role_bucket": batch.role_bucket,
            }
        )
    return params_by_name


async def _resolve_evidence_batch_projection(
    batch: _ProviderDirectoryProfileEvidenceBatch,
    evidence_sql_refs_by_name: Mapping[str, str],
    params_by_name: Mapping[str, Any],
    projection: _ProviderDirectoryProfileEvidenceProjection | None,
) -> _ProviderDirectoryProfileEvidenceProjection | None:
    """Use a supplied projection or compute one under capacity admission."""
    if projection is not None:
        return projection
    if monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get() is None:
        return None
    return await monolith_override("_project_profile_evidence_batch", _project_profile_evidence_batch)(
        batch,
        evidence_sql_refs_by_name,
        params_by_name,
    )


async def _execute_profile_evidence_insert_statement(
    insert_sql: Any,
    params_by_name: Mapping[str, Any],
    *,
    maximum_rows: int | None = None,
) -> int:
    """Observe either existing fact or retained-copy INSERT under its owner."""
    statement_capture = monolith_attr("_PROFILE_EVIDENCE_STATEMENT_WAL").get()
    if statement_capture is None:
        return monolith_override("_coerce_rowcount", _coerce_rowcount)(
            await monolith_override("db", db).status(insert_sql, **params_by_name)
        )
    worker, witnesses = statement_capture
    if worker is not monolith_override("asyncio", asyncio).current_task() or witnesses:
        raise RuntimeError("provider_directory_profile_evidence_statement_owner_invalid")
    witness = await monolith_override("profile_statement_wal", profile_statement_wal).execute_evidence_statement(
        monolith_override("db", db),
        insert_sql,
        params_by_name,
        maximum_rows=maximum_rows,
    )
    witnesses.append(witness)
    return witness.affected_rows


async def _execute_profile_evidence_batch_statement(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
    copy_evidence_sql: Any,
    evidence_sql_refs_by_name: Mapping[str, str],
    projection: _ProviderDirectoryProfileEvidenceProjection | None,
) -> int:
    """Execute one bounded evidence batch and return its affected rows."""
    await monolith_override("_assert_evidence_batch_storage", _assert_evidence_batch_storage)(build, batch)
    if batch.kind == "copy":
        return await monolith_override(
            "_execute_profile_evidence_insert_statement", _execute_profile_evidence_insert_statement
        )(
            copy_evidence_sql,
            {
                "source_ids": list(build.source_ids),
                "retained_source_ids": list(build.retained_source_ids),
                "profile_as_of": build.profile_as_of,
            },
        )
    if batch.kind != "fact" or not batch.source_id or not batch.dataset_id or not batch.fact_type:
        raise RuntimeError("provider_directory_profile_evidence_batch_invalid")
    insert_params_by_name = monolith_override("_profile_evidence_batch_params", _profile_evidence_batch_params)(
        build, batch
    )
    resolved_projection = await monolith_override(
        "_resolve_evidence_batch_projection", _resolve_evidence_batch_projection
    )(
        batch,
        evidence_sql_refs_by_name,
        insert_params_by_name,
        projection,
    )
    insert_sql = monolith_override("profile_artifact", profile_artifact).profile_evidence_insert_sql(
        **evidence_sql_refs_by_name,
        fact_type=batch.fact_type,
        role_bucket_count=batch.role_bucket_count,
        role_bucket=batch.role_bucket,
    )
    inserted_rows = await monolith_override(
        "_execute_profile_evidence_insert_statement", _execute_profile_evidence_insert_statement
    )(
        insert_sql,
        insert_params_by_name,
        maximum_rows=None if resolved_projection is None else resolved_projection.projected_rows,
    )
    if resolved_projection is not None and inserted_rows > resolved_projection.projected_rows:
        raise RuntimeError("provider_directory_profile_evidence_projection_exceeded")
    return inserted_rows


async def _project_profile_evidence_batch(
    batch: _ProviderDirectoryProfileEvidenceBatch,
    evidence_sql_refs_by_name: Mapping[str, str],
    insert_params_by_name: Mapping[str, Any],
) -> _ProviderDirectoryProfileEvidenceProjection:
    """Count the exact normalized rows and bytes before one fact insert."""

    projection_row = await monolith_override("db", db).first(
        monolith_override("profile_artifact", profile_artifact).profile_evidence_count_sql(
            **evidence_sql_refs_by_name,
            fact_type=batch.fact_type,
            role_bucket_count=batch.role_bucket_count,
            role_bucket=batch.role_bucket,
        ),
        **insert_params_by_name,
    )
    if projection_row is None:
        raise RuntimeError("provider_directory_profile_evidence_projection_missing")
    projection_map = monolith_attr("_pagination_checkpoint_row_mapping")(projection_row)
    try:
        projected_rows = int(projection_map["projected_rows"])
        projected_logical_bytes = int(projection_map["projected_logical_bytes"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("provider_directory_profile_evidence_projection_invalid") from exc
    if projected_rows < 0 or projected_logical_bytes < 0:
        raise RuntimeError("provider_directory_profile_evidence_projection_invalid")
    return monolith_override(
        "_ProviderDirectoryProfileEvidenceProjection", _ProviderDirectoryProfileEvidenceProjection
    )(
        projected_rows=projected_rows,
        projected_logical_bytes=projected_logical_bytes,
    )


async def _project_profile_evidence_batch_with_capacity(
    batch: _ProviderDirectoryProfileEvidenceBatch,
    evidence_sql_refs_by_name: Mapping[str, str],
    insert_params_by_name: Mapping[str, Any],
) -> _ProviderDirectoryProfileEvidenceProjection:
    from process.provider_directory_generic_source_policy import is_source_storage_required

    async with monolith_override("profile_scope_copy", profile_scope_copy).prepared_read_transaction(monolith_module()):
        async with monolith_attr("_provider_directory_profile_capacity_transaction")(
            reuse_borrowed=is_source_storage_required()
        ):
            return await monolith_override("_project_profile_evidence_batch", _project_profile_evidence_batch)(
                batch, evidence_sql_refs_by_name, insert_params_by_name
            )


async def _prepare_profile_evidence_bucket_indexes(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
    prepared_relations: set[str],
) -> None:
    """Prepare each scoped bucket index once for one evidence plan."""
    if batch.role_bucket_count <= 1:
        return
    for relation_name in monolith_attr("_provider_directory_profile_bucket_relations")(batch.fact_type):
        if relation_name in prepared_relations:
            continue
        await monolith_attr("_prepare_provider_directory_profile_bucket_index")(
            build.schema,
            relation_name,
        )
        prepared_relations.add(relation_name)


def _log_profile_evidence_batch_started(
    batch: _ProviderDirectoryProfileEvidenceBatch,
    batch_number: int,
    total_batches: int,
) -> None:
    """Log the exact bounded evidence coordinate before execution."""
    monolith_logger().info(
        "Starting Provider Directory Profile evidence batch %d/%d kind=%s source_id=%s fact_type=%s role_bucket=%d/%d",
        batch_number + 1,
        total_batches,
        batch.kind,
        batch.source_id or "-",
        batch.fact_type or "-",
        batch.role_bucket + 1,
        batch.role_bucket_count,
    )


async def _advance_profile_evidence_batch_progress(
    build: _ProviderDirectoryProfileBuild,
    batch: _ProviderDirectoryProfileEvidenceBatch,
    *,
    batch_number: int,
    total_batches: int,
    start_batch: int,
) -> None:
    """Advance the durable checkpoint and publish committed progress."""
    await monolith_attr("_advance_provider_directory_profile_build_checkpoint")(
        build,
        phase="evidence",
        expected_batch=batch_number,
        total_batches=total_batches,
    )
    await monolith_attr("_mark_provider_directory_profile_batch_progress")(
        build,
        phase="evidence",
        completed_batches=batch_number + 1,
        total_batches=total_batches,
        resumed_from_batch=start_batch,
        batch=batch,
    )


def _provider_directory_profile_window_end(
    batches: tuple[
        _ProviderDirectoryProfileEvidenceBatch | _ProviderDirectoryProfileCompactBatch,
        ...,
    ],
    start_batch: int,
    window_size: int,
) -> int:
    """Return one copy-safe half-open execution window."""

    if start_batch >= len(batches):
        return start_batch
    if batches[start_batch].kind == "copy":
        return start_batch + 1
    return min(start_batch + window_size, len(batches))


def _provider_directory_profile_frozen_wave_end(
    waves: tuple[tuple[int, int], ...],
    *,
    start_batch: int,
    total_batches: int,
) -> int:
    """Return the immutable wave boundary containing a resume cursor."""

    for wave_start, wave_end in waves:
        if 0 <= wave_start < wave_end <= total_batches and wave_start <= start_batch < wave_end:
            return wave_end
    if start_batch == total_batches:
        return start_batch
    raise RuntimeError("provider_directory_profile_checkpoint_wave_invalid")


async def _gather_provider_directory_profile_tasks(
    tasks: list[asyncio.Task[Any]],
) -> list[Any]:
    """Gather one bounded window and cancel siblings on first failure."""
    asyncio_mod = monolith_override("asyncio", asyncio)
    gathered = asyncio_mod.gather(*tasks)
    try:
        return list(await asyncio_mod.shield(gathered))
    except BaseException:
        for task in tasks:
            task.cancel()
        cleanup = asyncio_mod.gather(*tasks, return_exceptions=True)
        # Repeated owner cancellation must not interrupt a worker's rollback.
        while not cleanup.done():
            try:
                await asyncio_mod.shield(cleanup)
            except asyncio_mod.CancelledError:
                continue
        cleanup.result()
        if gathered.done() and not gathered.cancelled():
            gathered.exception()
        raise


def _record_preflight_reader_capture(
    captures_by_task: dict[Any, dict[str, Any]],
    capture_by_field: dict[str, Any],
    *,
    scope: str,
    coordinate: int | str,
    task: Any,
    native_outcome: Any,
    reader_admission: Any,
    reader_window: Any,
) -> None:
    capture_by_field.update(
        reader_scope=scope,
        coordinate=coordinate,
        reader_task=task,
        native_outcome=native_outcome,
        reader_admission=reader_admission,
        reader_window=reader_window,
    )
    captures_by_task[task] = capture_by_field


def _preflight_reader_owner() -> Any:
    from process.provider_directory_generic_source_policy import is_source_storage_required
    from process.provider_directory_profile_source_wal import source_owned_wal_transaction

    if is_source_storage_required():
        return source_owned_wal_transaction(monolith_module())
    return monolith_override("profile_owned_wal", profile_owned_wal).registry_owned_wal_transaction(
        monolith_override("db", db)
    )


@contextlib.asynccontextmanager
async def _capture_profile_evidence_preflight_reader(
    scope: str,
    coordinate: int | str,
    captures_by_task: dict[Any, dict[str, Any]],
) -> AsyncGenerator[None]:
    """Retain one preflight reader through native commit and cleanup."""
    reader_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    reader_window = monolith_attr("_PROFILE_CAPACITY_MUTATION_WINDOW").get()
    asyncio_mod = monolith_override("asyncio", asyncio)
    capture_tx = monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)
    outcome = None
    body_failure = None
    try:
        async with _preflight_reader_owner() as outcome:
            try:
                async with (
                    monolith_override("profile_scope_copy", profile_scope_copy).prepared_read_transaction(
                        monolith_module()
                    ),
                    monolith_attr("_provider_directory_profile_capacity_transaction")(reuse_borrowed=True),
                ):
                    yield
            except BaseException as failure:
                body_failure = failure
                raise
    except BaseException as failure:
        native_outcome = getattr(failure, "outcome", outcome)
        _record_preflight_reader_capture(
            captures_by_task,
            capture_tx(native_outcome, failure),
            scope=scope,
            coordinate=coordinate,
            task=asyncio_mod.current_task(),
            native_outcome=native_outcome,
            reader_admission=reader_admission,
            reader_window=reader_window,
        )
        if isinstance(failure, asyncio_mod.CancelledError):
            raise
        if body_failure is not None:
            raise body_failure from None
        raise
    capture_by_field = capture_tx(outcome, None)
    _record_preflight_reader_capture(
        captures_by_task,
        capture_by_field,
        scope=scope,
        coordinate=coordinate,
        task=asyncio_mod.current_task(),
        native_outcome=outcome,
        reader_admission=reader_admission,
        reader_window=reader_window,
    )
    if capture_by_field["measurement_status"] != "complete":
        raise RuntimeError("provider_directory_profile_evidence_preflight_capture_incomplete")


async def _project_owned_profile_evidence_batch(
    batch: _ProviderDirectoryProfileEvidenceBatch,
    evidence_sql_refs_by_name: Mapping[str, str],
    params_by_name: Mapping[str, Any],
    captures_by_task: dict[Any, dict[str, Any]],
    coordinate: int,
    reader_slots: asyncio.Semaphore,
) -> _ProviderDirectoryProfileEvidenceProjection:
    """Observe one existing source projection on its independent driver."""
    from process.provider_directory_artifact_scratch_reader import projection_slot

    async with projection_slot(reader_slots):
        async with monolith_override(
            "_capture_profile_evidence_preflight_reader", _capture_profile_evidence_preflight_reader
        )("projection", coordinate, captures_by_task):
            return await monolith_override("_project_profile_evidence_batch", _project_profile_evidence_batch)(
                batch, evidence_sql_refs_by_name, params_by_name
            )


def _profile_preflight_reader_summary(capture_by_field: Mapping[str, Any] | None) -> dict[str, Any]:
    """Strip task objects while retaining missing and committed outcomes."""
    if capture_by_field is None:
        return monolith_override("_profile_owned_transaction_capture", _profile_owned_transaction_capture)(None, None)
    return {
        name: value
        for name, value in capture_by_field.items()
        if name not in {"reader_task", "native_outcome", "reader_admission", "reader_window"}
    }


def _profile_preflight_projection_capture(
    reader_tasks: list[tuple[int, asyncio.Task[Any]]],
    captures_by_task: Mapping[Any, Mapping[str, Any]],
) -> dict[str, Any]:
    """Cover every drained reader with its exact task-owned outcome."""
    tasks = [task for _, task in reader_tasks]
    is_complete = (
        bool(tasks)
        and len(set(tasks)) == len(tasks)
        and len({coordinate for coordinate, _ in reader_tasks}) == len(tasks)
    )
    for coordinate, task in reader_tasks:
        capture_by_field = captures_by_task.get(task)
        is_complete = is_complete and task.done() and capture_by_field is not None
        if capture_by_field is not None:
            is_complete = is_complete and capture_by_field.get("reader_task") is task
            is_complete = is_complete and capture_by_field.get("coordinate") == coordinate
            is_complete = is_complete and capture_by_field["measurement_status"] == "complete"
    return {
        "status": "committed_measured_mixed_unclassified" if is_complete else "accounting_incomplete",
        "expected_readers": len(tasks),
        "drained_readers": sum(task.done() for task in set(tasks)),
        "readers": [
            monolith_override("_profile_preflight_reader_summary", _profile_preflight_reader_summary)(
                captures_by_task.get(task)
            )
            for _, task in reader_tasks
        ],
    }


async def _evidence_window_projections(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    evidence_sql_refs_by_name: Mapping[str, str],
    *,
    reader_capture_by_phase: dict[str, Any] | None = None,
) -> dict[int, _ProviderDirectoryProfileEvidenceProjection]:
    """Project every fact coordinate in one frozen evidence wave."""
    from process.provider_directory_artifact_scratch_reader import create_scratch_read_task

    captures_by_task: dict[Any, dict[str, Any]] = {}
    reader_slots = monolith_override("asyncio", asyncio).Semaphore(2)
    reader_tasks = []
    for batch_number, batch in window_coordinates:
        params_by_name = {
            "source_ids": [batch.source_id],
            "dataset_ids": [batch.dataset_id],
            "profile_as_of": build.profile_as_of,
            **(
                {"profile_role_bucket_count": batch.role_bucket_count, "profile_role_bucket": batch.role_bucket}
                if batch.role_bucket_count > 1
                else {}
            ),
        }
        operation = (
            monolith_override(
                "_project_profile_evidence_batch_with_capacity", _project_profile_evidence_batch_with_capacity
            )(batch, evidence_sql_refs_by_name, params_by_name)
            if reader_capture_by_phase is None
            else monolith_override("_project_owned_profile_evidence_batch", _project_owned_profile_evidence_batch)(
                batch, evidence_sql_refs_by_name, params_by_name, captures_by_task, batch_number, reader_slots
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
        raise RuntimeError("provider_directory_profile_evidence_preflight_capture_incomplete")
    return {batch_number: projection for (batch_number, _), projection in zip(reader_tasks, projections, strict=True)}


def _profile_projection_totals(
    projections_by_batch: Mapping[
        int,
        _ProviderDirectoryProfileEvidenceProjection,
    ],
) -> tuple[int, int]:
    """Return total rows and logical bytes across one frozen wave."""
    return (
        sum(projection.projected_rows for projection in projections_by_batch.values()),
        sum(projection.projected_logical_bytes for projection in projections_by_batch.values()),
    )


async def _preflight_profile_evidence_stage_capacity(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    projection_by_batch: Mapping[int, _ProviderDirectoryProfileEvidenceProjection],
) -> Mapping[int, _ProviderDirectoryProfileEvidenceProjection]:
    """Preserve the actual stage count and complete existing reservation checks."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    evidence_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        build.evidence_stage,
    )
    existing_rows = int(await monolith_override("db", db).scalar(f"SELECT count(*) FROM {evidence_stage_ref};") or 0)
    projected_rows, projected_logical_bytes = monolith_override(
        "_profile_projection_totals", _profile_projection_totals
    )(projection_by_batch)
    if existing_rows + projected_rows > admission.geometry.max_evidence_rows:
        raise RuntimeError("provider_directory_profile_capacity_evidence_rows_projected")
    evidence_stage_oid = await monolith_attr("_require_provider_directory_profile_stage_oid")(
        build.schema,
        build.evidence_stage,
    )
    await monolith_attr("_project_provider_directory_profile_scratch_window")(
        "evidence_stage",
        evidence_stage_ref,
        evidence_stage_oid,
        inserted_rows=projected_rows,
        inserted_logical_bytes=projected_logical_bytes,
        expected_persistence="p",
    )
    await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
        admission,
        control_operation_counts={
            "evidence_payload": len(window_coordinates),
        },
    )
    return projection_by_batch


def _native_preflight_projection_entries(build, window_coordinates, capture_by_phase):
    """Match every retained projection to its original build and batch."""
    native_projection_entries = capture_by_phase.get("native_readers", [])
    expected_coordinates = tuple(window_coordinates)
    reader_entries = []
    is_complete = bool(expected_coordinates) and len(native_projection_entries) == len(expected_coordinates)
    seen_tasks, seen_coordinates = set(), set()
    for index, (reader_build, batch, coordinate, task, capture) in enumerate(native_projection_entries):
        is_matched = (
            index < len(expected_coordinates)
            and reader_build is build
            and expected_coordinates[index][0] == coordinate
            and expected_coordinates[index][1] is batch
        )
        is_complete = is_complete and is_matched and task not in seen_tasks and coordinate not in seen_coordinates
        seen_tasks.add(task)
        seen_coordinates.add(coordinate)
        reader_entries.append((coordinate, task, capture))
    return is_complete, expected_coordinates, reader_entries


def _is_native_preflight_reader_complete(coordinate, task, capture, admission, window, compact):
    """Validate the exact current reader and its genuine measured outcome."""
    outcome = None if capture is None else capture.get("native_outcome")
    scope = (
        ("compact_stage_preflight" if compact else "stage_preflight")
        if coordinate == "stage"
        else ("compact_projection" if compact else "projection")
    )
    is_matched = (
        capture is not None
        and capture.get("reader_task") is task
        and capture.get("coordinate") == coordinate
        and capture.get("reader_scope") == scope
        and capture.get("reader_admission") is admission
        and capture.get("reader_window") is window
    )
    is_measured = (
        isinstance(outcome, monolith_override("profile_owned_wal", profile_owned_wal).OwnedWalTransaction)
        and outcome.is_committed
        and outcome.cleanup_complete
        and outcome.status == "committed_measured"
        and isinstance(outcome.measurement, monolith_override("BackendWalDiagnosticResult", BackendWalDiagnosticResult))
        and outcome.measurement.baseline.identity == outcome.measurement.final.identity
    )
    is_drained = coordinate == "stage" or capture is not None and task.done()
    return is_matched and is_measured and is_drained


def _retain_profile_preflight_native_outcomes(
    build,
    window_coordinates,
    admission,
    capture_by_phase,
    stage_captures_by_task,
    *,
    compact,
):
    """Keep current native inputs diagnostically, without replacing JSON guards."""
    is_complete, expected_coordinates, reader_entries = monolith_override(
        "_native_preflight_projection_entries", _native_preflight_projection_entries
    )(build, window_coordinates, capture_by_phase)
    stage_capture_by_field = stage_captures_by_task.get(monolith_override("asyncio", asyncio).current_task())
    reader_entries.append(("stage", monolith_override("asyncio", asyncio).current_task(), stage_capture_by_field))
    window = monolith_attr("_PROFILE_CAPACITY_MUTATION_WINDOW").get()
    is_complete = is_complete and isinstance(window, tuple) and len(window) == 2
    is_complete = is_complete and window[1] == ("profile_stage" if compact else "evidence_stage")
    native_readers = []
    for coordinate, task, capture in reader_entries:
        is_reader_complete = monolith_override(
            "_is_native_preflight_reader_complete", _is_native_preflight_reader_complete
        )(coordinate, task, capture, admission, window, compact)
        is_complete = is_complete and is_reader_complete
        outcome = None if capture is None else capture.get("native_outcome")
        native_readers.append({"coordinate": coordinate, "task": task, "outcome": outcome, "capture": capture})
    retained_by_field = {
        "build": build,
        "window": window,
        "admission": admission,
        "coordinates": expected_coordinates,
        "status": "complete" if is_complete else "incomplete",
        "readers": native_readers,
        "accounting_authority": False,
        "reservation_refund": False,
    }
    current_native_outcomes = (
        admission.wal_tracker.owned_compact_preflight_native_outcomes
        if compact
        else admission.wal_tracker.owned_evidence_preflight_native_outcomes
    )
    current_native_outcomes[:] = [retained_by_field]


def _record_evidence_preflight_outcomes(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    admission: Any,
    capture_by_phase: dict[str, Any],
    stage_captures_by_task: dict[Any, dict[str, Any]],
) -> None:
    monolith_override("_retain_profile_preflight_native_outcomes", _retain_profile_preflight_native_outcomes)(
        build, window_coordinates, admission, capture_by_phase, stage_captures_by_task, compact=False
    )
    stage_capture = monolith_override("_profile_preflight_reader_summary", _profile_preflight_reader_summary)(
        stage_captures_by_task.get(monolith_override("asyncio", asyncio).current_task())
    )
    is_complete = (
        capture_by_phase.get("projections", {}).get("status") == "committed_measured_mixed_unclassified"
        and stage_capture["measurement_status"] == "complete"
    )
    admission.wal_tracker.owned_evidence_preflight_outcomes[:] = [
        {
            "contract_id": "provider-directory-evidence-preflight-reader-capture.v1",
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


async def _preflight_profile_evidence_window_capacity(
    build: _ProviderDirectoryProfileBuild,
    window_coordinates: list[tuple[int, _ProviderDirectoryProfileEvidenceBatch]],
    evidence_sql_refs_by_name: Mapping[str, str],
) -> Mapping[int, _ProviderDirectoryProfileEvidenceProjection]:
    """Project and reserve capacity after every admitted reader has drained."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return {}
    if admission.geometry.bounded_admission:
        admission.wal_tracker.owned_evidence_preflight_outcomes.clear()
        admission.wal_tracker.owned_evidence_preflight_native_outcomes.clear()
    if any(batch.kind != "fact" for _, batch in window_coordinates):
        raise RuntimeError("provider_directory_profile_capacity_copy_batch_unsupported")
    window_proj = monolith_override("_evidence_window_projections", _evidence_window_projections)
    stage_cap = monolith_override(
        "_preflight_profile_evidence_stage_capacity", _preflight_profile_evidence_stage_capacity
    )
    if not admission.geometry.bounded_admission:
        projections = await window_proj(build, window_coordinates, evidence_sql_refs_by_name)
        return await stage_cap(build, window_coordinates, projections)
    capture_by_phase: dict[str, Any] = {}
    stage_captures_by_task: dict[Any, dict[str, Any]] = {}
    asyncio_mod = monolith_override("asyncio", asyncio)
    capture_reader = monolith_override(
        "_capture_profile_evidence_preflight_reader", _capture_profile_evidence_preflight_reader
    )
    try:
        projections = await window_proj(
            build, window_coordinates, evidence_sql_refs_by_name, reader_capture_by_phase=capture_by_phase
        )
        async with capture_reader("stage_preflight", "stage", stage_captures_by_task):
            stage_projection_by_batch = await stage_cap(build, window_coordinates, projections)
        current_task = asyncio_mod.current_task()
        stage_capture = stage_captures_by_task.get(current_task)
        if (
            stage_capture is None
            or stage_capture.get("reader_task") is not current_task
            or stage_capture["measurement_status"] != "complete"
        ):
            raise RuntimeError("provider_directory_profile_evidence_preflight_capture_incomplete")
        return stage_projection_by_batch
    finally:
        _record_evidence_preflight_outcomes(
            build, window_coordinates, admission, capture_by_phase, stage_captures_by_task
        )


def _profile_evidence_transaction_capture(measurement: BackendWalDiagnosticResult) -> dict[str, Any]:
    """Keep owned record totals distinct from the shared physical LSN span."""
    return {
        "units": "native_record_bytes",
        "wal_record_bytes": str(measurement.wal_bytes_delta),
        "wal_records": measurement.wal_records_delta,
        "wal_fpi": measurement.wal_fpi_delta,
        "global_physical_lsn_span": measurement.global_insert_lsn_span,
    }


def _profile_evidence_statement_capture(
    measurement: BackendWalDiagnosticResult | None,
    statement_witness: profile_statement_wal.TargetStatementWalWitness | None,
) -> dict[str, Any]:
    """Reconcile raw counters without assigning the remainder to a WAL class."""
    capture_by_field = {
        "statement_measurement": None,
        "unclassified_record_residual": None,
        "statement_reconciliation_status": "incomplete",
    }
    if statement_witness is None:
        return capture_by_field
    capture_by_field["statement_measurement"] = {
        "scope": "evidence_stage_insert_statement",
        "units": "native_record_bytes",
        "affected_rows": statement_witness.affected_rows,
        "wal_record_bytes": statement_witness.wal_record_bytes,
        "wal_records": statement_witness.wal_records,
        "wal_fpi": statement_witness.wal_fpi,
    }
    if measurement is not None:
        residual_by_counter = {
            "wal_record_bytes": measurement.wal_bytes_delta - statement_witness.wal_record_bytes,
            "wal_records": measurement.wal_records_delta - statement_witness.wal_records,
            "wal_fpi": measurement.wal_fpi_delta - statement_witness.wal_fpi,
        }
        if all(delta >= 0 and delta == int(delta) for delta in residual_by_counter.values()):
            capture_by_field["unclassified_record_residual"] = {
                "scope": "unclassified_transaction_remainder",
                "units": "native_record_bytes",
                **{name: int(delta) for name, delta in residual_by_counter.items()},
            }
            capture_by_field["statement_reconciliation_status"] = "complete"
    return capture_by_field


def _profile_owned_transaction_capture(
    outcome: profile_owned_wal.OwnedWalTransaction | None,
    failure: BaseException | None,
) -> dict[str, Any]:
    """Describe one owned native outcome without granting accounting authority."""
    monolith_override("profile_control_custody", profile_control_custody).consume_owned_groups(
        monolith_module(), outcome, failure
    )
    committed = None if outcome is None else outcome.is_committed
    measurement = None if outcome is None else outcome.measurement
    measured = (
        outcome is not None
        and outcome.status == "committed_measured"
        and outcome.cleanup_complete
        and committed
        and isinstance(measurement, monolith_override("BackendWalDiagnosticResult", BackendWalDiagnosticResult))
    )
    status = "accounting_incomplete" if outcome is None else outcome.status
    if committed and not measured:
        status = "committed_accounting_incomplete"
    capture_by_field = {
        "status": status,
        "commit_state": "unobserved" if outcome is None else outcome.commit_state,
        "committed": committed,
        "cleanup_complete": False if outcome is None else outcome.cleanup_complete,
        "measurement_status": "complete" if measured else "incomplete",
        "wal_classification": "mixed_unclassified",
        "accounting_authority": False,
        "reservation_refund": False,
        "failure_type": None if failure is None else type(failure).__name__,
        "measurement": None,
    }
    if measured:
        capture_by_field["measurement"] = monolith_override(
            "_profile_evidence_transaction_capture", _profile_evidence_transaction_capture
        )(measurement)
    return capture_by_field
