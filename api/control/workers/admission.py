# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane worker registry, guarded admission, and launch orchestration."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from api import (
    cigna_collection_worker,
    npi_source_worker,
    plan_pricing_worker_policy,
    provider_directory_cms_registry_stop,
    provider_directory_source_publication,
    provider_directory_source_worker,
    scoped_catalog_publisher_worker,
)
from process import mrf_discovery_acquisition_guard as mrf_acquisition
from process.control_lifecycle import _SOURCE_PROFILE_IMPORTERS_BY_MODULE
from process.ptg_parts.ptg_source_attempt_actions import (
    PTGSourceAttemptIdentityError,
    PTGWorkerActionSelection,
)
from process.ptg_parts.ptg_source_attempt_guard import (
    PTGSourceAttemptTerminalError,
    source_file_import_id_from_payload,
)
from process.ptg_parts.ptg_wave_admission_fence import (
    PTG_WAVE_FENCED_IMPORTERS,
    PTGWaveCapacityConflict,
    PTGWaveOwnershipConflict,
)
from process.registry import (
    CONTROL_WORKERS,
    FINISH_WORKERS,
    START_WORKERS,
    WORKERS_BY_CLASS,
    WORKERS_BY_IMPORTER_ROLE,
    WORKERS_BY_QUEUE,
    WorkerSpec,
)


class _AdmittedWorkerRequest(dict[str, Any]):
    """Carry an observed queue identity outside the serialized launch request."""

    admitted_job: tuple[str, str, str, str, str] | None = None
    code_calibration_job: tuple[str, str, str, str, str] | None = None
    cigna_collection_job: object | None = None
    cms_registry_launch: object | None = None
    reference_source_launch: object | None = None
    aca_source_launch: object | None = None
    fhir_source_launch: object | None = None
    ordinary_fhir_overlay_job: tuple[str, str, str, str, str] | None = None
    ordinary_fhir_profile_job: tuple[str, str, str, str, str] | None = None
    ordinary_fhir_profile_lease: object | None = None
    npi_source_launch: object | None = None
    scoped_catalog_admission: bool = False
    factor_publication_job: tuple[str, str, str, str, str] | None = None


_PROVIDER_DIRECTORY_WORKER_CLASS = "process.ProviderDirectoryFHIR"
_PROVIDER_DIRECTORY_MIN_ACTIVE_DEADLINE_SECONDS = 144 * 60 * 60

_START_WORKERS: tuple[WorkerSpec, ...] = START_WORKERS
_FINISH_WORKERS: tuple[WorkerSpec, ...] = FINISH_WORKERS
_WORKERS: tuple[WorkerSpec, ...] = CONTROL_WORKERS
_BY_QUEUE: dict[str, WorkerSpec] = dict(WORKERS_BY_QUEUE)
_BY_WORKER_CLASS: dict[str, WorkerSpec] = dict(WORKERS_BY_CLASS)
_BY_IMPORTER_ROLE: dict[tuple[str, str], WorkerSpec] = dict(WORKERS_BY_IMPORTER_ROLE)
_ENGINE_LABEL = "mrf"
_NON_LAUNCHABLE_CONTROL_RUN_STATUSES = frozenset({"canceling", "succeeded", "failed", "canceled", "dead_letter"})
WORKER_ENSURE_RUN_IDENTITY_CONTRACT = "healthporta.worker-ensure-run-identity.v1"


def _workers_facade():
    import api.control_workers as facade

    return facade


async def _await_worker_launch(task: asyncio.Task[dict[str, Any]]) -> dict[str, Any]:
    """Keep the transaction fence until the threaded launch has settled."""
    pending_cancellation: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            pending_cancellation = exc
    outcome = task.result()
    if pending_cancellation is not None:
        raise pending_cancellation
    return outcome


def worker_registry() -> list[dict[str, Any]]:
    """Return the current state of every registered import worker."""
    workers = _workers_facade()
    from api.control_failed_worker_arq import scrub_public_worker_item

    return [scrub_public_worker_item(workers._worker_state(spec)) for spec in workers._WORKERS]


def ensure_worker(payload: dict[str, Any]) -> dict[str, Any]:
    """Start or locate workers selected by one launch payload."""
    workers = _workers_facade()
    if payload.get("role") == scoped_catalog_publisher_worker.ROLE:
        return workers._worker_ensure_response(
            payload, status="failed", items=[], message="catalog publisher requires guarded admission"
        )
    specs = workers._resolve_specs(payload)
    if not specs:
        importer = str(payload.get("importer") or "").strip()
        queue = str(payload.get("queue") or "").strip()
        return workers._worker_ensure_response(
            payload,
            status="unsupported",
            items=[],
            message=(f"no worker is registered for {queue or importer or 'request'}"),
        )

    worker_entries = [workers._ensure_spec(spec, payload) for spec in specs]
    status = "already_running"
    if any(entry["status"] == "started" for entry in worker_entries):
        status = "started"
    if any(entry["status"] in {"failed", "blocked", "unsupported"} for entry in worker_entries):
        status = "failed"
    return workers._worker_ensure_response(
        payload,
        status=status,
        items=worker_entries,
    )


def _worker_action_selection(
    importer: str,
    selected_specs: list[WorkerSpec],
) -> PTGWorkerActionSelection:
    return PTGWorkerActionSelection(
        request_importer=importer or None,
        allowed_importers=frozenset(
            selected_importer for worker_spec in selected_specs for selected_importer in worker_spec.importers
        ),
        allowed_roles=frozenset(worker_spec.role for worker_spec in selected_specs),
    )


def _failed_worker_admission(
    worker_payload: dict[str, Any],
    message: str,
) -> dict[str, Any]:
    workers = _workers_facade()
    return workers._worker_ensure_response(
        worker_payload,
        status="failed",
        items=[],
        message=message,
    )


async def _admit_worker_ensure(
    worker_payload: dict[str, Any],
    *,
    run_id: str,
    importer: str,
    selected_specs: list[WorkerSpec],
) -> dict[str, Any] | None:
    workers = _workers_facade()
    try:
        requested_source_id = source_file_import_id_from_payload(
            worker_payload,
            required=False,
        )
        admitted_run = await workers.admit_existing_outer_run_action(
            run_id=run_id,
            event_kind="ensure_admitted",
            expected_source_file_import_id=requested_source_id,
            worker_selection=workers._worker_action_selection(
                importer,
                selected_specs,
            ),
        )
    except PTGSourceAttemptIdentityError, ValueError:
        return workers._failed_worker_admission(
            worker_payload,
            "PTG source-attempt identity is invalid or changed",
        )
    except PTGSourceAttemptTerminalError as error:
        return workers._failed_worker_admission(worker_payload, str(error))
    if admitted_run is None:
        return workers._failed_worker_admission(
            worker_payload,
            "control run was not found",
        )
    admitted_status = str(admitted_run.get("status") or "").strip().lower()
    if admitted_status in _NON_LAUNCHABLE_CONTROL_RUN_STATUSES:
        return workers._failed_worker_admission(
            worker_payload,
            f"control run is not launchable: {admitted_status}",
        )
    if str(admitted_run.get("importer") or "") != "ptg" and requested_source_id is not None:
        return workers._failed_worker_admission(
            worker_payload,
            "source-attempt identity requires a PTG import",
        )
    workers._bind_admitted_job(worker_payload, admitted_run)
    return await workers._admit_source_worker_launches(worker_payload, admitted_run)


async def _admit_source_worker_launches(
    worker_payload: dict[str, Any],
    admitted_run: dict[str, Any],
) -> dict[str, Any] | None:
    """Capture exact source-image capabilities only after native job admission."""
    workers = _workers_facade()
    if (
        admitted_run.get("importer")
        in scoped_catalog_publisher_worker.publication.IMPORTERS | scoped_catalog_publisher_worker.writers.IMPORTERS
        and admitted_run.get("status") in {"finalizing", "canceling"}
        and (admitted_run.get("metrics") or {}).get("scoped_catalog_handoff") is not None
    ):
        return workers._failed_worker_admission(worker_payload, "catalog handoff requires the protected continuation")
    if isinstance(worker_payload, _AdmittedWorkerRequest):
        from api.provider_directory_cms_registry_worker import admit_cms_registry_worker_launch

        try:
            worker_payload.cms_registry_launch = await admit_cms_registry_worker_launch(admitted_run)
        except ValueError, RuntimeError:
            return workers._failed_worker_admission(worker_payload, "CMS registry worker admission is unavailable")
        if worker_payload.cms_registry_launch is None:
            try:
                worker_payload.ordinary_fhir_profile_job = provider_directory_source_worker.admit_ordinary_profile_job(
                    admitted_run, worker_payload
                )
                if worker_payload.ordinary_fhir_profile_job is None:
                    worker_payload.fhir_source_launch = (
                        provider_directory_source_worker.admit_fhir_source_worker_launch(admitted_run)
                    )
                    worker_payload.ordinary_fhir_overlay_job = (
                        worker_payload.admitted_job
                        if admitted_run.get("importer") == "provider-directory-fhir"
                        and worker_payload.fhir_source_launch is None
                        else None
                    )
            except ValueError, RuntimeError:
                return workers._failed_worker_admission(worker_payload, "FHIR source worker admission is unavailable")
        return _admit_additional_source_launches(worker_payload, admitted_run)
    return None


def _admit_additional_source_launches(
    worker_payload: _AdmittedWorkerRequest,
    admitted_run: dict[str, Any],
) -> dict[str, Any] | None:
    workers = _workers_facade()
    try:
        worker_payload.npi_source_launch = npi_source_worker.admit_npi_source_worker_launch(admitted_run)
    except ValueError, RuntimeError:
        return workers._failed_worker_admission(worker_payload, "NPI source worker admission is unavailable")
    try:
        worker_payload.reference_source_launch = workers.reference_source_worker.admit_reference_source_worker_launch(
            admitted_run
        )
    except ValueError, RuntimeError:
        return workers._failed_worker_admission(worker_payload, "Reference source worker admission is unavailable")
    try:
        worker_payload.aca_source_launch = workers.registry_aca_source_worker.admit_aca_source_worker_launch(
            admitted_run
        )
    except ValueError, RuntimeError:
        return workers._failed_worker_admission(worker_payload, "ACA source worker admission is unavailable")
    return cigna_collection_worker.admit_collection_worker(admitted_run, worker_payload)


def _entity_address_unified_selection_failure(
    worker_request: dict[str, Any],
    selected_specs: list[WorkerSpec],
    importer: str,
    run_id: str,
) -> dict[str, Any] | None:
    workers = _workers_facade()
    selects_eau = any("entity-address-unified" in spec.importers for spec in selected_specs)
    if not selects_eau and importer != "entity-address-unified":
        return None
    if (selects_eau and importer and importer != "entity-address-unified") or (
        importer == "entity-address-unified" and selected_specs and not selects_eau
    ):
        return workers._failed_worker_admission(
            worker_request, "EntityAddressUnified worker selector conflicts with importer"
        )
    if not run_id:
        return workers._failed_worker_admission(worker_request, "EntityAddressUnified worker launch requires run_id")
    supplied_job_id = str(worker_request.get("job_id") or "").strip()
    expected_job_id = f"entity_address_unified_start_{run_id}"
    if supplied_job_id and supplied_job_id != expected_job_id:
        return workers._failed_worker_admission(worker_request, "EntityAddressUnified job_id conflicts with run_id")
    return None


def _admitted_entity_address_unified_job(spec: WorkerSpec, launch_request: dict[str, Any]) -> str | None:
    if spec.worker_class != "process.EntityAddressUnified":
        return None
    run_id = str(launch_request.get("run_id") or "").strip()
    if not run_id:
        return None
    expected_job_id = f"entity_address_unified_start_{run_id}"
    supplied_job_id = str(launch_request.get("job_id") or "").strip()
    if supplied_job_id and supplied_job_id != expected_job_id:
        return None
    if isinstance(launch_request, _AdmittedWorkerRequest):
        admitted_identity = getattr(launch_request, "admitted_job", None)
        expected_identity = (run_id, "entity-address-unified", spec.queue, "control_single_job_start", expected_job_id)
        if admitted_identity != expected_identity:
            return None
    return expected_job_id


def _bind_admitted_job(worker_request: dict[str, Any], admitted_run: dict[str, Any]) -> None:
    """Retain only real admission coordinates for scoped secret selection."""
    if not isinstance(worker_request, _AdmittedWorkerRequest):
        return
    metrics = admitted_run.get("metrics")
    if not isinstance(metrics, dict):
        return
    run_id = admitted_run.get("run_id")
    importer = admitted_run.get("importer")
    queue = metrics.get("queue")
    function_name = metrics.get("function")
    job_id = metrics.get("job_id")
    if not (
        isinstance(run_id, str)
        and isinstance(importer, str)
        and isinstance(queue, str)
        and isinstance(function_name, str)
        and isinstance(job_id, str)
    ):
        return
    identity: tuple[str, str, str, str, str] = (run_id, importer, queue, function_name, job_id)
    if all(part and part == part.strip() for part in identity):
        worker_request.admitted_job = identity
        params = admitted_run.get("params")
        if (
            identity[1] == "plan-pricing-code-projection"
            and isinstance(params, dict)
            and params.get("operation") == "calibrate"
        ):
            from api.plan_pricing_code_contract import validate_params

            validate_params(params)
            worker_request.code_calibration_job = identity


async def _mrf_worker_selection_failure(
    worker_payload: dict[str, Any],
    selected_specs: list[WorkerSpec],
    importer: str,
    run_id: str,
) -> dict[str, Any] | None:
    workers = _workers_facade()
    selects_mrf = any(mrf_acquisition.IMPORTER in spec.importers for spec in selected_specs)
    if not selects_mrf and importer != mrf_acquisition.IMPORTER:
        return None
    if not run_id or not selects_mrf or importer not in ("", mrf_acquisition.IMPORTER):
        return workers._failed_worker_admission(worker_payload, "MRF acquisition worker requires its admitted run")
    from api.control_imports import get_import_run

    admitted = await get_import_run(run_id)
    try:
        if admitted is None or admitted.get("importer") != mrf_acquisition.IMPORTER:
            raise ValueError("mrf_acquisition_not_admitted")
        await mrf_acquisition.require_acquisition(admitted, require_local=True)
    except ValueError, RuntimeError:
        return workers._failed_worker_admission(worker_payload, "MRF acquisition worker is not admitted")
    return None


async def _selector_admission_failure(
    worker_request: dict[str, Any],
    selected_specs: list[WorkerSpec],
    importer: str,
    run_id: str,
) -> dict[str, Any] | None:
    workers = _workers_facade()
    if sync_failure := (
        workers._nucc_worker_selection_failure(worker_request, selected_specs, importer, run_id)
        or workers._entity_address_unified_selection_failure(worker_request, selected_specs, importer, run_id)
    ):
        return sync_failure
    return await workers._reconcile_eau_before_ensure(worker_request, selected_specs, run_id)


async def _reconcile_eau_before_ensure(
    worker_payload: dict[str, Any],
    selected_specs: list[WorkerSpec],
    run_id: str,
) -> dict[str, Any] | None:
    workers = _workers_facade()
    if not run_id or not any("entity-address-unified" in spec.importers for spec in selected_specs):
        return None
    from api.control_imports import get_import_run

    reconciled_run = await get_import_run(run_id)
    if reconciled_run is None or reconciled_run.get("importer") != "entity-address-unified":
        return None
    reconciled_status = str(reconciled_run.get("status") or "").strip().lower()
    if reconciled_status in _NON_LAUNCHABLE_CONTROL_RUN_STATUSES:
        return workers._failed_worker_admission(worker_payload, f"control run is not launchable: {reconciled_status}")
    return None


async def _guarded_run_ensure(
    worker_payload: _AdmittedWorkerRequest,
    *,
    run_id: str,
    importer: str,
    selected_specs: list[WorkerSpec],
    selects_ptg_family: bool,
) -> tuple[dict[str, Any]] | None:
    workers = _workers_facade()
    if run_id:
        if selects_ptg_family:
            return (
                await workers._guarded_ptg_family_ensure(
                    worker_payload, run_id=run_id, importer=importer, selected_specs=selected_specs
                ),
            )
        if any("provider-directory-fhir" in spec.importers for spec in selected_specs):
            return (
                await provider_directory_cms_registry_stop.guarded_ensure(
                    worker_payload, run_id=run_id, importer=importer, selected_specs=selected_specs
                ),
            )
        admission_failure = await workers._admit_importer_worker_ensure(
            worker_payload, run_id=run_id, importer=importer, selected_specs=selected_specs
        )
        return (admission_failure,) if admission_failure is not None else None
    try:
        requested_source_id = source_file_import_id_from_payload(worker_payload, required=False)
    except ValueError:
        requested_source_id = "invalid"
    if requested_source_id is not None:
        return (workers._failed_worker_admission(worker_payload, "source-attempt worker launch requires run_id"),)
    return None


async def guarded_ensure_worker(
    worker_payload: dict[str, Any],
) -> dict[str, Any]:
    """Persist run/selector admission before any worker launch."""
    workers = _workers_facade()
    admitted_request = _AdmittedWorkerRequest(worker_payload)
    if scoped_catalog_publisher_worker.is_publisher_request(admitted_request):
        return await scoped_catalog_publisher_worker.guarded_ensure(admitted_request)
    importer = str(admitted_request.get("importer") or "").strip()
    run_id = str(admitted_request.get("run_id") or "").strip()
    selected_specs = workers._resolve_specs(admitted_request)
    if failure := await workers._mrf_worker_selection_failure(admitted_request, selected_specs, importer, run_id):
        return failure
    selects_ptg = any("ptg" in spec.importers for spec in selected_specs)
    if failure := await workers._selector_admission_failure(admitted_request, selected_specs, importer, run_id):
        return failure
    selects_ptg_family = any(PTG_WAVE_FENCED_IMPORTERS.intersection(spec.importers) for spec in selected_specs)
    if (selects_ptg and importer and importer != "ptg") or (importer == "ptg" and selected_specs and not selects_ptg):
        return workers._failed_worker_admission(admitted_request, "PTG worker selector conflicts with importer")
    if selects_ptg_family and not run_id:
        return workers._failed_worker_admission(admitted_request, "PTG-family worker launch requires run_id")
    if importer == "nucc" or any("nucc" in spec.importers for spec in selected_specs):
        return await workers._guarded_nucc_ensure(
            admitted_request, run_id=run_id, importer=importer, selected_specs=selected_specs
        )
    if (
        guarded_outcome := await _guarded_run_ensure(
            admitted_request,
            run_id=run_id,
            importer=importer,
            selected_specs=selected_specs,
            selects_ptg_family=selects_ptg_family,
        )
    ) is not None:
        return guarded_outcome[0]
    return await workers.asyncio.to_thread(workers.ensure_worker, admitted_request)


async def _guarded_ptg_family_ensure(
    worker_payload: dict[str, Any],
    *,
    run_id: str,
    importer: str,
    selected_specs: list[WorkerSpec],
) -> dict[str, Any]:
    """Hold the shared capacity lock through PTG admission and worker launch."""
    workers = _workers_facade()
    admitted_request = _AdmittedWorkerRequest(worker_payload)
    async with workers.db.acquire() as connection:
        await workers.acquire_ptg_admission_lock(connection)
        await workers.acquire_control_run_worker_action_lock(connection, run_id)
        try:
            await workers.require_not_wave_owned_run(connection, run_id)
            await workers.require_no_capacity_owning_wave(connection)
        except (PTGWaveCapacityConflict, PTGWaveOwnershipConflict) as exc:
            return workers._failed_worker_admission(admitted_request, str(exc))
        admission_failure = await workers._admit_worker_ensure(
            admitted_request,
            run_id=run_id,
            importer=importer,
            selected_specs=selected_specs,
        )
        if admission_failure is not None:
            return admission_failure
        if any("plan-pricing-projection" in spec.importers for spec in selected_specs):
            from api.plan_pricing_worker_policy import admit_pricing_worker

            admitted_request.factor_publication_job = await admit_pricing_worker(
                connection.raw_connection.driver_connection, run_id
            )
        launch_task = workers.asyncio.create_task(workers.asyncio.to_thread(workers.ensure_worker, admitted_request))
        return await workers._await_worker_launch(launch_task)


def _worker_ensure_response(
    payload: dict[str, Any],
    *,
    status: str,
    items: list[dict[str, Any]],
    message: str | None = None,
) -> dict[str, Any]:
    """Bind successful worker evidence to the exact requested control run."""
    response_by_field: dict[str, Any] = {
        "status": status,
        "items": items,
    }
    if message is not None:
        response_by_field["message"] = message
    run_id = str(payload.get("run_id") or "").strip()
    if not run_id:
        return response_by_field
    response_by_field.update(
        {
            "contract_id": WORKER_ENSURE_RUN_IDENTITY_CONTRACT,
            "run_id": run_id,
            "items": [{**entry, "run_id": run_id} for entry in items],
        }
    )
    return response_by_field


def _worker_state_status(worker_entries: list[dict[str, Any]]) -> str:
    if any(entry.get("job_status") == "failed" for entry in worker_entries):
        return "failed"
    if worker_entries and all(entry.get("job_status") == "succeeded" for entry in worker_entries):
        return "succeeded"
    if worker_entries and all(entry.get("job_status") == "missing" for entry in worker_entries):
        return "missing"
    return "running" if any(entry.get("running") for entry in worker_entries) else "inactive"


def worker_state(payload: dict[str, Any], *, timeout_seconds: float | None = None) -> dict[str, Any]:
    """Return current process or Kubernetes worker state for a launch payload."""
    workers = _workers_facade()
    if payload.get("role") == scoped_catalog_publisher_worker.ROLE:
        return scoped_catalog_publisher_worker.state(payload)
    specs = workers._resolve_specs(payload)
    if not specs:
        importer = str(payload.get("importer") or "").strip()
        queue = str(payload.get("queue") or "").strip()
        return {
            "status": "unsupported",
            "items": [],
            "message": f"no worker is registered for {queue or importer or 'request'}",
        }
    deadline = (time.monotonic() + max(float(timeout_seconds), 0.05)) if timeout_seconds is not None else None
    worker_entries = [
        workers._kubernetes_worker_state(spec, payload, deadline=deadline)
        if deadline is not None and workers._launcher_mode() == "kubernetes"
        else workers._worker_state(spec, payload)
        for spec in specs
    ]
    return {"status": _worker_state_status(worker_entries), "items": worker_entries}


def _resolve_specs(launch_request: dict[str, Any]) -> list[WorkerSpec]:
    workers = _workers_facade()
    worker_class = str(launch_request.get("worker_class") or "").strip()
    queue = str(launch_request.get("queue") or "").strip()
    importer = str(launch_request.get("importer") or "").strip()
    if launch_request.get("role") == provider_directory_source_publication.ROLE:
        try:
            return [
                provider_directory_source_publication.selected_spec(
                    workers._BY_WORKER_CLASS[_PROVIDER_DIRECTORY_WORKER_CLASS], launch_request
                )
            ]
        except ValueError:
            return []
    if importer in _SOURCE_PROFILE_IMPORTERS_BY_MODULE.values() and (
        launch_request.get("role") == "finish" or launch_request.get("status") == "finalizing"
    ):
        selected = workers._BY_WORKER_CLASS.get(worker_class) if worker_class else None
        if worker_class and (selected is None or importer not in selected.importers):
            return []
        return [workers._BY_IMPORTER_ROLE[(importer, "finish")]]
    if worker_class:
        spec = workers._BY_WORKER_CLASS.get(worker_class)
        if spec is None or (queue and spec.queue != queue):
            return []
        return [spec]

    role = str(launch_request.get("role") or "").strip().lower()
    explicit_role = bool(role)
    status = str(launch_request.get("status") or "").strip().lower()
    if not role:
        role = "finish" if status == "finalizing" else "start"
    role_overrides_queue = bool(importer and (explicit_role or status == "finalizing"))
    if queue and not role_overrides_queue:
        spec = workers._BY_QUEUE.get(queue)
        return [spec] if spec is not None else []
    if importer and role == "start" and not explicit_role:
        finished_start_spec = workers._finish_spec_after_completed_start(importer, launch_request)
        if finished_start_spec is not None:
            return [finished_start_spec]
    spec = workers._BY_IMPORTER_ROLE.get((importer, role))
    if spec is not None:
        return [spec]
    if role == "finish":
        return []
    return [workers._BY_IMPORTER_ROLE[(importer, "start")]] if (importer, "start") in workers._BY_IMPORTER_ROLE else []


def _finish_spec_after_completed_start(importer: str, payload: dict[str, Any]) -> WorkerSpec | None:
    workers = _workers_facade()
    if workers._launcher_mode() != "kubernetes":
        return None
    start_spec = workers._BY_IMPORTER_ROLE.get((importer, "start"))
    finish_spec = workers._BY_IMPORTER_ROLE.get((importer, "finish"))
    if start_spec is None or finish_spec is None:
        return None
    state = workers._worker_state(start_spec, payload)
    if state.get("job_status") == "succeeded":
        return finish_spec
    return None


def _source_worker_launch_error(spec: WorkerSpec, launch_request: dict[str, Any]) -> dict[str, Any] | None:
    workers = _workers_facade()
    from api.provider_directory_cms_registry_worker import authorized_cms_registry_worker_launch

    reference_launch = workers.reference_source_worker.authorized_reference_source_worker_launch(spec, launch_request)
    aca_launch = workers.registry_aca_source_worker.authorized_aca_source_worker_launch(spec, launch_request)
    cms_launch = authorized_cms_registry_worker_launch(spec, launch_request)
    fhir_launch = provider_directory_source_worker.authorized_fhir_source_worker_launch(spec, launch_request)
    ordinary_job_id = provider_directory_source_worker.admitted_ordinary_fhir_job(spec, launch_request)
    npi_launch = npi_source_worker.authorized_npi_source_worker_launch(spec, launch_request)
    try:
        provider_directory_source_publication.require_original_stopped(fhir_launch)
    except ValueError, RuntimeError, workers._KubernetesApiError:
        return {"status": "failed", "message": "FHIR publication requires the original worker to be stopped"}
    if npi_launch is None and npi_source_worker.is_ordinary_launch_refused(spec, launch_request):
        return {"status": "failed", "message": "NPI source worker requires exact admitted job"}
    if (
        spec.worker_class == "process.ProviderDirectoryFHIR"
        and cms_launch is None
        and fhir_launch is None
        and ordinary_job_id is None
    ):
        return {"status": "failed", "message": "FHIR source worker requires exact admitted job"}
    if spec.worker_class == "process.RegistryACASource" and aca_launch is None:
        return {"status": "failed", "message": "ACA source worker requires exact admitted job"}
    if spec.worker_class == "process.Geo" and reference_launch is None:
        return {"status": "failed", "message": "Reference source worker requires exact admitted job"}
    if (
        spec.worker_class == "process.EntityAddressUnified"
        and workers._admitted_entity_address_unified_job(spec, launch_request) is None
    ):
        return {"status": "failed", "message": "EntityAddressUnified worker requires exact admitted job"}
    if workers._launcher_mode() != "kubernetes" and (
        any(
            launch is not None
            for launch in (cms_launch, fhir_launch, ordinary_job_id, npi_launch, reference_launch, aca_launch)
        )
        or plan_pricing_worker_policy.is_factor_publication(spec, launch_request)
    ):
        return {"status": "failed", "message": "Source worker requires the configured isolated launcher"}
    return None


def _ensure_spec(spec: WorkerSpec, launch_request: dict[str, Any]) -> dict[str, Any]:
    """Start or reuse a worker on its admitted launcher."""
    workers = _workers_facade()
    if launch_error := _source_worker_launch_error(spec, launch_request):
        return launch_error
    state = workers._worker_state(spec, launch_request)
    from api.control_failed_worker_arq import scrub_public_worker_item

    if state.get("job_status") == "purpose_mismatch":
        return scrub_public_worker_item(
            {**state, "status": "failed", "message": "Existing worker purpose does not match admission"}
        )
    if state["running"]:
        return scrub_public_worker_item({**state, "status": "already_running"})
    if workers._launcher_mode() == "kubernetes":
        return scrub_public_worker_item(workers._ensure_kubernetes_job(spec, launch_request, state))
    return scrub_public_worker_item(workers._ensure_local_process_spec(spec, launch_request, state))


async def _admit_importer_worker_ensure(
    worker_payload: dict[str, Any],
    *,
    run_id: str,
    importer: str,
    selected_specs: list[WorkerSpec],
) -> dict[str, Any] | None:
    workers = _workers_facade()
    if any("provider-directory-fhir" in spec.importers for spec in selected_specs):
        return await provider_directory_cms_registry_stop.guarded_ensure(
            worker_payload,
            run_id=run_id,
            importer=importer,
            selected_specs=selected_specs,
        )
    if any("nucc" in spec.importers for spec in selected_specs):
        return await workers._guarded_nucc_ensure(worker_payload, run_id=run_id, selected_specs=selected_specs)
    return await workers._admit_worker_ensure(
        worker_payload,
        run_id=run_id,
        importer=importer,
        selected_specs=selected_specs,
    )
