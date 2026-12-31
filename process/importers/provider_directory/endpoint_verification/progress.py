# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory stage progress constants, presentation helpers, and durable progress persistence."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from typing import Any

from db.models import ImportRun, db
from process import provider_directory_resource_retry as rest_retry
from process.control_lifecycle import mark_control_run
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import _ProviderDirectoryProfileCapacityAdmission
from process.provider_directory_source_checkpoint_control import persist_control_progress

__all__ = (
    "PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES",
    "_apply_provider_directory_progress_presentation",
    "_can_limit_accept_more",
    "_is_admitted_profile_progress_written",
    "_is_profile_progress_phase_admitted",
    "_mark_provider_directory_progress",
    "_persist_provider_directory_progress",
    "_profile_progress_payload",
    "_provider_directory_import_progress_pct",
    "_provider_directory_import_progress_scope",
    "_provider_directory_progress_details",
    "_reserve_profile_progress",
)


PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG = 10


PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES = 20


PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE = 30


PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT = 40


PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH = 50


PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS = {
    PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG: "provider-directory-catalog",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES: "provider-directory-sources",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE: "provider-directory-probe",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT: "provider-directory-import",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH: "provider-directory-publish",
}


PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL = "_progress_stage_id"


PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL = "_progress_stage_ordinal"


PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL = "_progress_counters"


def _provider_directory_import_progress_pct() -> float:
    """Return the current outer import percentage for a nested operation."""
    progress_pct = monolith_attr("_PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT").get()
    if progress_pct is None:
        return 0.0
    return max(0.0, min(float(progress_pct()), 100.0))


@contextlib.asynccontextmanager
async def _provider_directory_import_progress_scope(
    progress_pct: Callable[[], float],
    cleanup: Callable[[], Awaitable[None]],
) -> AsyncGenerator[None]:
    """Bind nested progress and clear group activity after every exit."""
    progress_pct_token = monolith_attr("_PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT").set(progress_pct)
    try:
        yield
    finally:
        monolith_attr("_PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT").reset(progress_pct_token)
        await cleanup()


def _provider_directory_progress_details(
    details: Mapping[str, Any] | None = None,
    *,
    stage_id: str | None = None,
    stage_ordinal: int | None = None,
    counters: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Attach typed presentation fields to an internal detail mapping."""
    progress_details_by_name = dict(details or {})
    if stage_id is not None:
        progress_details_by_name[
            monolith_override(
                "PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL", PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL
            )
        ] = stage_id
    if stage_ordinal is not None:
        progress_details_by_name[
            monolith_override(
                "PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL", PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL
            )
        ] = int(stage_ordinal)
    if counters is not None:
        progress_details_by_name[
            monolith_override(
                "PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL", PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL
            )
        ] = dict(counters)
    return progress_details_by_name


def _apply_provider_directory_progress_presentation(
    progress_by_name: dict[str, Any],
    progress_details_by_name: dict[str, Any],
) -> None:
    """Move internal stage fields into the public progress payload."""
    stage_id = monolith_attr("_clean_text")(
        progress_details_by_name.pop(
            monolith_override(
                "PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL", PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL
            ),
            None,
        )
    )
    stage_ordinal = progress_details_by_name.pop(
        monolith_override(
            "PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL", PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL
        ),
        None,
    )
    counters = progress_details_by_name.pop(
        monolith_override("PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL", PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL),
        None,
    )
    if stage_ordinal is not None:
        progress_by_name["stage_ordinal"] = int(stage_ordinal)
        stage_id = stage_id or monolith_override(
            "PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS", PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS
        ).get(int(stage_ordinal))
    if stage_id is not None:
        progress_by_name["stage_id"] = stage_id
    if counters is not None:
        progress_by_name["counters"] = dict(counters)


def _profile_progress_payload(
    phase: str,
    done: int,
    total: int,
    overall_pct: float | None,
    message: str,
    details: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build normalized progress and remaining detail mappings."""
    progress_details_by_name = dict(details or {})
    progress_unit = monolith_attr("_clean_text")(progress_details_by_name.pop("_progress_unit", None)) or "steps"
    progress_by_name = {
        "unit": progress_unit,
        "done": done,
        "total": total,
        "pct": (round((done / total) * 100, 2) if overall_pct is None else round(max(0.0, min(overall_pct, 100.0)), 2)),
        "phase": phase,
        "message": message,
    }
    monolith_override(
        "_apply_provider_directory_progress_presentation", _apply_provider_directory_progress_presentation
    )(
        progress_by_name,
        progress_details_by_name,
    )
    if progress_details_by_name:
        progress_by_name["detail"] = progress_details_by_name
    return progress_by_name, progress_details_by_name


async def _reserve_profile_progress(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    phase: str,
    done: int,
    message: str,
    progress_by_name: Mapping[str, Any],
    details_by_name: Mapping[str, Any],
    metrics: Mapping[str, Any] | None,
) -> None:
    """Reserve the exact signed control-row WAL for one progress write."""
    phase_name = "evidence" if phase == monolith_attr("_PROFILE_EVIDENCE_PROGRESS_PHASE") else "profile"
    is_phase_start = done == int(details_by_name.get("resumed_from_batch") or 0)
    operation_name = f"{phase_name}_progress_start" if is_phase_start else f"{phase_name}_import_run_progress"
    monolith_attr("_checked_serialized_metadata_payload_bytes")(
        {
            "status": "running",
            "phase_detail": phase,
            "progress_message": message,
            "progress": progress_by_name,
            "metrics": metrics,
        },
        fixed_row_overhead=4_096,
    )
    await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
        admission,
        control_operation_counts={operation_name: 1},
    )


async def _is_admitted_profile_progress_written(
    run_id: str,
    admission: _ProviderDirectoryProfileCapacityAdmission,
    *,
    phase: str,
    message: str,
    progress_by_name: Mapping[str, Any],
    metrics: Mapping[str, Any] | None,
) -> bool:
    """Lock the signed import-run layout and persist one progress row."""
    async with monolith_attr("_provider_directory_profile_capacity_transaction")(
        reuse_borrowed=True,
        control_identity=("import_run_progress", run_id, phase, progress_by_name, metrics),
    ):
        import_run_ref = monolith_attr("_unscoped_qt")(
            monolith_attr("_schema")(), monolith_override("ImportRun", ImportRun).__tablename__
        )
        await monolith_override("db", db).status(f"LOCK TABLE {import_run_ref} IN ACCESS SHARE MODE;")
        await monolith_attr("_profile_capacity_named_layout")(admission.geometry, "import_run")
        return await monolith_override("mark_control_run", mark_control_run)(
            run_id,
            status="running",
            phase_detail=phase,
            progress_message=message,
            progress=dict(progress_by_name),
            metrics=dict(metrics) if metrics is not None else None,
        )


async def _persist_provider_directory_progress(
    run_id: str,
    admission: _ProviderDirectoryProfileCapacityAdmission | None,
    *,
    phase: str,
    message: str,
    progress_by_name: Mapping[str, Any],
    metrics: Mapping[str, Any] | None,
) -> None:
    """Persist one progress row and enforce signed ownership when admitted."""
    if admission is not None:
        marked = await monolith_override(
            "_is_admitted_profile_progress_written", _is_admitted_profile_progress_written
        )(
            run_id,
            admission,
            phase=phase,
            message=message,
            progress_by_name=progress_by_name,
            metrics=metrics,
        )
    else:
        marked = await monolith_override("persist_control_progress", persist_control_progress)(
            monolith_override("mark_control_run", mark_control_run),
            run_id,
            status="running",
            phase_detail=phase,
            progress_message=message,
            progress=dict(progress_by_name),
            metrics=dict(metrics) if metrics is not None else None,
        )
    if admission is not None and marked is not True:
        raise RuntimeError("provider_directory_profile_capacity_progress_ownership_lost")


def _is_profile_progress_phase_admitted(
    admission: _ProviderDirectoryProfileCapacityAdmission | None,
    phase: str,
) -> bool:
    """Return whether this progress phase may write under admission."""
    return admission is None or phase in {
        monolith_attr("_PROFILE_EVIDENCE_PROGRESS_PHASE"),
        monolith_attr("_PROFILE_COMPACT_PROGRESS_PHASE"),
    }


async def _mark_provider_directory_progress(
    run_id: str | None,
    *,
    phase: str,
    done: int,
    total: int,
    overall_pct: float | None = None,
    message: str,
    details: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
) -> None:
    """Persist one bounded progress observation for the active run."""

    if not run_id:
        return
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if not monolith_override("_is_profile_progress_phase_admitted", _is_profile_progress_phase_admitted)(
        capacity_admission, phase
    ):
        # The signed Profile ledger owns only its bounded nested progress
        # writes. Outer publishing progress remains in memory and the control
        # wrapper records the terminal state after admitted execution.
        return
    monolith_override("rest_retry", rest_retry).update_metrics(monolith_module(), metrics)
    total = max(total, 1)
    done = max(0, min(done, total))
    progress_by_name, progress_details_by_name = monolith_override(
        "_profile_progress_payload", _profile_progress_payload
    )(
        phase,
        done,
        total,
        overall_pct,
        message,
        details,
    )
    if capacity_admission is not None:
        await monolith_override("_reserve_profile_progress", _reserve_profile_progress)(
            capacity_admission,
            phase,
            done,
            message,
            progress_by_name,
            progress_details_by_name,
            metrics,
        )
    try:
        await monolith_override("_persist_provider_directory_progress", _persist_provider_directory_progress)(
            run_id,
            capacity_admission,
            phase=phase,
            message=message,
            progress_by_name=progress_by_name,
            metrics=metrics,
        )
    except Exception as exc:
        if monolith_attr("_provider_directory_profile_capacity_admission")() is not None:
            raise RuntimeError("provider_directory_profile_capacity_progress_update_failed") from exc
        monolith_override("print", print)(f"Provider Directory progress update failed: {type(exc).__name__}: {exc}")


def _can_limit_accept_more(current: int, limit: int) -> bool:
    return limit <= 0 or current < limit
