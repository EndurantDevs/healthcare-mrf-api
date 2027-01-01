# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Kubernetes Job/Pod state inspection, exact presence, and scoped job verification."""

from __future__ import annotations

import urllib.parse
from typing import Any

from api import (
    cigna_collection_worker,
    npi_source_worker,
    plan_pricing_worker_policy,
    provider_directory_source_publication,
    provider_directory_source_worker,
)
from api.control.workers.admission import _AdmittedWorkerRequest
from process.registry import WorkerSpec


def _workers_facade():
    import api.control_workers as facade

    return facade


def exact_worker_presence(payload: dict[str, Any]) -> dict[str, Any]:
    """Return exact-run Job and Pod counts and terminal-stop proof without mutation."""
    workers = _workers_facade()
    spec = workers._exact_worker_spec(payload)
    if workers._launcher_mode() != "kubernetes" or not workers._is_kubernetes_configured():
        raise RuntimeError("Kubernetes worker lookup is unavailable")
    namespace = workers._kubernetes_namespace()
    selector = workers._kubernetes_label_selector(spec, payload)
    query = urllib.parse.urlencode({"labelSelector": selector})
    jobs = workers._exact_worker_records(f"/apis/batch/v1/namespaces/{namespace}/jobs?{query}")
    pods = workers._exact_worker_records(f"/api/v1/namespaces/{namespace}/pods?{query}")
    return {
        "enabled": True,
        "job_count": len(jobs),
        "pod_count": len(pods),
        "stopped": all(workers._is_terminal_worker_job(job) for job in jobs)
        and all((pod.get("status") or {}).get("phase") in {"Succeeded", "Failed"} for pod in pods),
    }


def _exact_worker_records(path: str) -> list[dict[str, Any]]:
    """Keep malformed API responses from being mistaken for worker absence."""
    workers = _workers_facade()
    response = workers._kubernetes_request("GET", path)
    entries = response.get("items") if isinstance(response, dict) else None
    if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
        raise RuntimeError("exact worker inventory is unavailable")
    return entries


def _is_terminal_worker_job(job: dict[str, Any]) -> bool:
    """Require a terminal Job condition, including after failed retries."""
    status = job.get("status") or {}
    active = status.get("active", 0)
    conditions = status.get("conditions")
    if type(active) is not int or active != 0 or not isinstance(conditions, list):
        return False
    return all(isinstance(condition, dict) for condition in conditions) and any(
        condition.get("type") in {"Complete", "Failed"} and condition.get("status") == "True"
        for condition in conditions
    )


def _exact_worker_spec(payload: dict[str, Any]) -> WorkerSpec:
    workers = _workers_facade()
    run_id = str(payload.get("run_id") or "").strip()
    importer = str(payload.get("importer") or "").strip()
    queue = str(payload.get("queue") or "").strip()
    spec = (
        workers._BY_QUEUE.get(queue)
        if importer == "ptg" and queue
        else workers._BY_IMPORTER_ROLE.get((importer, "start"))
    )
    if not run_id or spec is None or importer not in spec.importers or spec.role != "start":
        raise RuntimeError("exact worker identity is unavailable")
    worker_class = str(payload.get("worker_class") or "").strip()
    if (queue and queue != spec.queue) or (worker_class and worker_class != spec.worker_class):
        raise ValueError("exact worker selector conflicts with importer")
    if payload.get("role") == provider_directory_source_publication.ROLE:
        return provider_directory_source_publication.selected_spec(spec, payload)
    return spec


def _kubernetes_worker_base(spec: WorkerSpec) -> dict[str, Any]:
    """Build the common state fields before querying Kubernetes jobs."""
    workers = _workers_facade()
    return {
        "queue": spec.queue,
        "worker_class": spec.worker_class,
        "importers": list(spec.importers),
        "role": spec.role,
        "running": False,
        "pid": None,
        "launcher": "kubernetes",
        "command": " ".join(workers._worker_command(workers._worker_python(), spec)),
    }


def _is_scoped_job_set_matching(
    spec: WorkerSpec,
    request: dict[str, Any] | None,
    jobs: list[dict[str, Any]],
    *,
    registry_read: bool = False,
) -> bool:
    """Recheck admitted execution before reusing or deleting listed Jobs."""
    workers = _workers_facade()
    from api.provider_directory_cms_registry_worker import (
        authorized_cms_registry_worker_launch,
        is_cms_registry_job_matching,
    )

    source_launch = (
        request.fhir_source_launch
        if isinstance(request, _AdmittedWorkerRequest) and type(request) is _AdmittedWorkerRequest
        else None
    )
    if any(workers._has_broad_worker_secret_reference(job, source_launch) for job in jobs):
        return False
    launch = authorized_cms_registry_worker_launch(spec, request)
    if launch is not None and any(not is_cms_registry_job_matching(job, launch) for job in jobs):
        return False
    reference_launch = workers.reference_source_worker.authorized_reference_source_worker_launch(spec, request)
    if reference_launch is not None and any(
        not workers.reference_source_worker.is_reference_source_job_matching(job, reference_launch) for job in jobs
    ):
        return False
    aca_launch = workers.registry_aca_source_worker.authorized_aca_source_worker_launch(spec, request)
    if aca_launch is not None and any(
        not workers.registry_aca_source_worker.is_aca_source_job_matching(job, aca_launch) for job in jobs
    ):
        return False
    if not (
        provider_directory_source_worker.is_fhir_job_set_matching(spec, request, jobs)
        and cigna_collection_worker.collection_job_set_matches(spec, request, jobs)
        and (registry_read or plan_pricing_worker_policy.release_worker_job_set_matches(spec, request, jobs))
    ):
        return False
    npi_launch = npi_source_worker.authorized_npi_source_worker_launch(spec, request)
    if npi_launch is not None and any(
        not npi_source_worker.is_npi_source_job_matching(job, npi_launch, launch_request=request) for job in jobs
    ):
        return False
    if not registry_read and spec.worker_class == "process.EntityAddressUnified":
        return workers._is_eau_job_set_matching(spec, request, jobs)
    return True


def _job_primary_container(k8s_job: dict[str, Any]) -> dict[str, Any] | None:
    raw_spec = k8s_job.get("spec")
    spec_by_field = raw_spec if isinstance(raw_spec, dict) else {}
    raw_template = spec_by_field.get("template")
    template_by_field = raw_template if isinstance(raw_template, dict) else {}
    raw_pod_spec = template_by_field.get("spec")
    pod_spec_by_field = raw_pod_spec if isinstance(raw_pod_spec, dict) else {}
    containers = pod_spec_by_field.get("containers")
    if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
        return None
    return containers[0]


def _has_pod_uid_downward_env(k8s_job: dict[str, Any]) -> bool:
    workers = _workers_facade()
    container_by_field = workers._job_primary_container(k8s_job)
    env_entries = container_by_field.get("env") if container_by_field is not None else None
    if not isinstance(env_entries, list):
        return False
    pod_uid_entries = [
        env_entry
        for env_entry in env_entries
        if isinstance(env_entry, dict) and env_entry.get("name") == "HLTHPRT_WORKER_POD_UID"
    ]
    if len(pod_uid_entries) != 1:
        return False
    value_from = pod_uid_entries[0].get("valueFrom")
    field_ref = value_from.get("fieldRef") if isinstance(value_from, dict) else None
    return isinstance(field_ref, dict) and field_ref.get("fieldPath") == "metadata.uid"


def _is_control_run_id_env_matching(k8s_job: dict[str, Any], run_id: str) -> bool:
    workers = _workers_facade()
    if not run_id:
        return False
    container_by_field = workers._job_primary_container(k8s_job)
    env_entries = container_by_field.get("env") if container_by_field is not None else None
    if not isinstance(env_entries, list):
        return False
    run_id_entries = [
        env_entry
        for env_entry in env_entries
        if isinstance(env_entry, dict) and env_entry.get("name") == "HLTHPRT_CONTROL_RUN_ID"
    ]
    if len(run_id_entries) != 1 or run_id_entries[0].get("valueFrom") is not None:
        return False
    return str(run_id_entries[0].get("value") or "").strip() == run_id


def _is_eau_active_job_matching(
    spec: WorkerSpec,
    request: dict[str, Any] | None,
    k8s_job: dict[str, Any],
) -> bool:
    workers = _workers_facade()
    request_by_field = request or {}
    expected_target = workers._admitted_entity_address_unified_job(spec, request_by_field)
    run_id = str(request_by_field.get("run_id") or "").strip()
    if (
        expected_target is None
        or not run_id
        or not workers._has_required_job_selector_labels(k8s_job, spec, request_by_field)
    ):
        return False
    from api.control_failed_worker_arq import job_worker_once_target

    return (
        not workers._is_job_deleting(k8s_job)
        and job_worker_once_target(k8s_job, expected_worker_class=spec.worker_class) == expected_target
        and workers._has_pod_uid_downward_env(k8s_job)
        and workers._is_control_run_id_env_matching(k8s_job, run_id)
    )


def _is_eau_terminal_job_matching(
    spec: WorkerSpec,
    request: dict[str, Any] | None,
    k8s_job: dict[str, Any],
) -> bool:
    workers = _workers_facade()
    request_by_field = request or {}
    expected_target = workers._admitted_entity_address_unified_job(spec, request_by_field)
    run_id = str(request_by_field.get("run_id") or "").strip()
    if (
        expected_target is None
        or not run_id
        or not workers._has_required_job_selector_labels(k8s_job, spec, request_by_field)
    ):
        return False
    from api.control_failed_worker_arq import is_legacy_burst_worker_job, job_worker_once_target

    if (
        job_worker_once_target(k8s_job, expected_worker_class=spec.worker_class) == expected_target
        and workers._has_pod_uid_downward_env(k8s_job)
        and workers._is_control_run_id_env_matching(k8s_job, run_id)
    ):
        return True
    return is_legacy_burst_worker_job(k8s_job, expected_worker_class=spec.worker_class, run_id=run_id)


def _is_eau_job_set_matching(
    spec: WorkerSpec,
    request: dict[str, Any] | None,
    jobs: list[dict[str, Any]],
) -> bool:
    workers = _workers_facade()
    for job in jobs:
        if workers._is_terminal_worker_job(job):
            if not workers._is_eau_terminal_job_matching(spec, request, job):
                return False
        elif not workers._is_eau_active_job_matching(spec, request, job):
            return False
    return True


def _kubernetes_worker_state(
    spec: WorkerSpec,
    launch_request: dict[str, Any] | None = None,
    *,
    deadline: float | None = None,
) -> dict[str, Any]:
    """Summarize Kubernetes jobs matching a worker spec and optional run."""
    workers = _workers_facade()
    state_base_dict = workers._kubernetes_worker_base(spec)
    if not workers._is_kubernetes_configured():
        return {
            **state_base_dict,
            "job_name": workers._worker_job_name(spec, launch_request or {}),
            "job_status": "unconfigured",
        }

    selector = workers._kubernetes_label_selector(spec, launch_request or {})
    namespace = workers._kubernetes_namespace()
    path = f"/apis/batch/v1/namespaces/{namespace}/jobs?{urllib.parse.urlencode({'labelSelector': selector})}"
    try:
        body = workers._kubernetes_get_with_deadline(path, deadline=deadline)
    except workers._KubernetesApiError as exc:
        return {
            **state_base_dict,
            "job_name": workers._worker_job_name(spec, launch_request or {}),
            "job_status": "error",
            "message": str(exc),
        }

    raw_job_entries = body.get("items") if isinstance(body, dict) else []
    if not isinstance(raw_job_entries, list):
        raise TypeError("Kubernetes inventory items must be a list")
    jobs = [job_entry for job_entry in raw_job_entries if isinstance(job_entry, dict)]
    if not workers._is_scoped_job_set_matching(spec, launch_request, jobs, registry_read=launch_request is None):
        return {**state_base_dict, "job_status": "purpose_mismatch"}
    request_by_field = launch_request or {}
    state_map = workers._kubernetes_job_state(state_base_dict, jobs, spec, request_by_field)
    if state_map["job_status"] == "failed":
        workers._attach_failed_worker_pod_details(
            state_map, spec, namespace, selector, jobs, request_by_field, deadline=deadline
        )
    return state_map


def _attach_failed_worker_pod_details(
    state_map: dict[str, Any],
    spec: WorkerSpec,
    namespace: str,
    selector: str,
    jobs: list[dict[str, Any]],
    request_by_field: dict[str, Any],
    *,
    deadline: float | None = None,
) -> None:
    workers = _workers_facade()
    failure_by_field, are_all_pods_terminal, dead_pod_uids, pod_count, pod_entries = (
        workers._kubernetes_failed_pod_summary(namespace, selector, deadline=deadline)
    )
    if failure_by_field:
        state_map["failure"] = failure_by_field
    if state_map.get("terminal_failed") is True:
        state_map["terminal_failed"] = are_all_pods_terminal
    state_map["dead_pod_uids"] = dead_pod_uids if are_all_pods_terminal else []
    if pod_count is not None:
        state_map["pod_count"] = pod_count
    state_map["pod_uid_ownership_required"] = bool(jobs) and any(workers._has_pod_uid_downward_env(job) for job in jobs)
    run_id = str(request_by_field.get("run_id") or "").strip()
    if state_map.get("worker_class") == "process.EntityAddressUnified":
        from api.control_failed_worker_arq import is_eau_pod_set_matching, is_legacy_burst_worker_job

        expected_target = workers._admitted_entity_address_unified_job(spec, request_by_field) or ""
        if (
            run_id
            and pod_entries is not None
            and not is_eau_pod_set_matching(jobs, pod_entries, target_job_id=expected_target, run_id=run_id)
        ):
            state_map.update(
                job_status="purpose_mismatch",
                terminal_failed=False,
                dead_pod_uids=[],
                legacy_run_id_verified=False,
            )
            return
        state_map["legacy_run_id_verified"] = bool(jobs) and all(
            is_legacy_burst_worker_job(job, expected_worker_class="process.EntityAddressUnified", run_id=run_id)
            for job in jobs
        )
    else:
        state_map["legacy_run_id_verified"] = (
            bool(jobs) and bool(run_id) and all(workers._is_control_run_id_env_matching(job, run_id) for job in jobs)
        )


def _kubernetes_failed_pod_summary(
    namespace: str,
    selector: str,
    *,
    deadline: float | None = None,
) -> tuple[dict[str, Any] | None, bool, list[str], int | None, list[dict[str, Any]] | None]:
    workers = _workers_facade()
    path = f"/api/v1/namespaces/{namespace}/pods?{urllib.parse.urlencode({'labelSelector': selector})}"
    try:
        body = workers._kubernetes_get_with_deadline(path, deadline=deadline)
    except workers._KubernetesApiError as exc:
        return {"lookup_status": "error", "message": str(exc)}, False, [], None, None
    raw_entries = body.get("items") if isinstance(body, dict) else None
    if not isinstance(raw_entries, list) or any(not isinstance(pod_entry, dict) for pod_entry in raw_entries):
        return None, False, [], None, None
    failures = [
        failure for pod_entry in raw_entries if (failure := workers._pod_container_failure(pod_entry)) is not None
    ]
    are_all_pods_terminal = all(
        isinstance(pod_entry.get("status"), dict) and pod_entry["status"].get("phase") in {"Succeeded", "Failed"}
        for pod_entry in raw_entries
    )
    dead_pod_uids = sorted(
        {
            uid.strip()
            for pod_entry in raw_entries
            if isinstance(pod_entry.get("metadata"), dict)
            and isinstance((uid := pod_entry["metadata"].get("uid")), str)
            and uid.strip()
        }
    )
    return (failures[-1] if failures else None), are_all_pods_terminal, dead_pod_uids, len(raw_entries), raw_entries


def _has_job_condition(job: dict[str, Any], condition_type: str) -> bool:
    status_dict = job.get("status")
    conditions = status_dict.get("conditions") if isinstance(status_dict, dict) else None
    if not isinstance(conditions, list) or any(not isinstance(cond, dict) for cond in conditions):
        return False
    return any(cond.get("type") == condition_type and cond.get("status") == "True" for cond in conditions)


def _is_failed_terminal_worker_job(job: dict[str, Any]) -> bool:
    workers = _workers_facade()
    return workers._is_terminal_worker_job(job) and workers._has_job_condition(job, "Failed")


def _is_complete_terminal_worker_job(job: dict[str, Any]) -> bool:
    workers = _workers_facade()
    return (
        workers._is_terminal_worker_job(job)
        and workers._has_job_condition(job, "Complete")
        and not workers._has_job_condition(job, "Failed")
    )


def _classify_kubernetes_job_status(
    jobs: list[dict[str, Any]],
    *,
    active: int,
    succeeded: int,
    failed: int,
) -> tuple[str, bool]:
    workers = _workers_facade()
    if not jobs:
        return "missing", False
    if active > 0:
        if any(
            workers._has_job_condition(job, "FailureTarget") and not workers._is_failed_terminal_worker_job(job)
            for job in jobs
        ):
            return "failing", False
        return "active", True
    all_complete_terminal = all(workers._is_complete_terminal_worker_job(job) for job in jobs)
    all_legacy_succeeded = (
        failed == 0 and succeeded > 0 and all(not ((job.get("status") or {}).get("conditions")) for job in jobs)
    )
    if all_complete_terminal or all_legacy_succeeded:
        return "succeeded", False
    if any(workers._is_failed_terminal_worker_job(job) for job in jobs):
        return "failed", False
    if any(workers._has_job_condition(job, "FailureTarget") for job in jobs):
        return "failing", False
    if failed > 0:
        return "retrying", False
    return "missing", False


def _kubernetes_job_state(
    state_base_dict: dict[str, Any],
    jobs: list[dict[str, Any]],
    spec: WorkerSpec,
    launch_request: dict[str, Any],
) -> dict[str, Any]:
    """Summarize counts and condition-first status for matching Kubernetes jobs."""
    workers = _workers_facade()
    active = sum(int((job.get("status") or {}).get("active") or 0) for job in jobs)
    succeeded = sum(int((job.get("status") or {}).get("succeeded") or 0) for job in jobs)
    failed = sum(int((job.get("status") or {}).get("failed") or 0) for job in jobs)
    latest = jobs[-1] if jobs else {}
    latest_name = (
        (latest.get("metadata") or {}).get("name") if isinstance(latest, dict) else None
    ) or workers._worker_job_name(spec, launch_request or {})
    job_status, is_running = workers._classify_kubernetes_job_status(
        jobs, active=active, succeeded=succeeded, failed=failed
    )
    return {
        **state_base_dict,
        "running": is_running,
        "job_name": latest_name,
        "job_status": job_status,
        "terminal_failed": bool(jobs) and all(workers._is_failed_terminal_worker_job(job) for job in jobs),
        "active_jobs": active,
        "succeeded_jobs": succeeded,
        "failed_jobs": failed,
    }


def _kubernetes_worker_failure(namespace: str, selector: str) -> dict[str, Any] | None:
    workers = _workers_facade()
    path = f"/api/v1/namespaces/{namespace}/pods?{urllib.parse.urlencode({'labelSelector': selector})}"
    try:
        body = workers._kubernetes_request("GET", path)
    except workers._KubernetesApiError as exc:
        return {"lookup_status": "error", "message": str(exc)}

    pods = workers._kubernetes_pod_records(body)
    failures = [failure for pod in pods if (failure := workers._pod_container_failure(pod)) is not None]
    if not failures:
        return None
    return failures[-1]


def _kubernetes_pod_records(body: dict[str, Any]) -> list[dict[str, Any]]:
    raw_entries = body.get("items") if isinstance(body, dict) else []
    if not isinstance(raw_entries, list):
        raise TypeError("Kubernetes inventory items must be a list")
    return [entry for entry in raw_entries if isinstance(entry, dict)]


def _pod_container_failure(pod: dict[str, Any]) -> dict[str, Any] | None:
    workers = _workers_facade()
    raw_metadata = pod.get("metadata")
    metadata = raw_metadata if isinstance(raw_metadata, dict) else {}
    raw_status = pod.get("status")
    status = raw_status if isinstance(raw_status, dict) else {}
    for container_status in workers._pod_container_statuses(status):
        terminated = workers._container_termination(container_status)
        if not terminated:
            continue
        reason = str(terminated.get("reason") or "").strip()
        exit_code = terminated.get("exitCode")
        if reason == "Completed" and int(exit_code or 0) == 0:
            continue
        return {
            "pod_name": metadata.get("name"),
            "container": container_status.get("name"),
            "reason": reason or None,
            "exitCode": exit_code,
            "message": terminated.get("message"),
            "startedAt": terminated.get("startedAt"),
            "finishedAt": terminated.get("finishedAt"),
        }
    return None


def _pod_container_statuses(status: dict[str, Any]) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for key in ("initContainerStatuses", "containerStatuses"):
        container_list = status.get(key)
        if isinstance(container_list, list):
            entries.extend(entry for entry in container_list if isinstance(entry, dict))
    return entries


def _container_termination(container_status: dict[str, Any]) -> dict[str, Any] | None:
    for state_key in ("state", "lastState"):
        state = container_status.get(state_key)
        if not isinstance(state, dict):
            continue
        terminated = state.get("terminated")
        if isinstance(terminated, dict):
            return terminated
    return None
