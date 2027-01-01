# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Kubernetes Job image selection, creation, verification, and deletion."""

from __future__ import annotations

import urllib.parse
from typing import Any

from api import (
    cigna_collection_worker,
    npi_source_worker,
    plan_pricing_worker_policy,
    provider_directory_source_worker,
)
from api.control.workers.admission import _AdmittedWorkerRequest
from process.registry import WorkerSpec


def _workers_facade():
    import api.control_workers as facade

    return facade


def _configured_worker_job_image(spec: WorkerSpec, launch_request: dict[str, Any] | None = None) -> str:
    """Select optional worker images while preserving the shared fallback."""
    workers = _workers_facade()
    from api.network_import_worker_image import configured_network_import_image

    if network_image := configured_network_import_image(spec, launch_request):
        return network_image
    generic_image = workers.os.getenv("HLTHPRT_WORKER_JOB_IMAGE", "").strip()
    if (
        isinstance(launch_request, _AdmittedWorkerRequest)
        and type(launch_request) is _AdmittedWorkerRequest
        and launch_request.ordinary_fhir_profile_job is not None
        and provider_directory_source_worker.admitted_ordinary_fhir_job(spec, launch_request) is not None
    ):
        image = workers.os.getenv(provider_directory_source_worker.PROFILE_IMAGE_ENV, "").strip() or generic_image
        if provider_directory_source_worker._IMAGE.fullmatch(image) is None:
            raise ValueError("fhir_profile_worker_image_unavailable")
        return image
    collection_image = cigna_collection_worker.configured_collection_worker_image(spec, launch_request)
    if collection_image is not None:
        return collection_image
    if release_image := plan_pricing_worker_policy.configured_release_worker_image(spec, launch_request):
        return release_image
    if (spec.worker_class, spec.importers) == ("process.RegistryFHIRCatalogSync", ("registry-fhir-catalog-sync",)):
        return workers.os.getenv("HLTHPRT_REGISTRY_FHIR_CATALOG_WORKER_IMAGE", "").strip() or generic_image
    if spec.importers == ("mrf-source-discovery",):
        return workers.os.getenv("HLTHPRT_MRF_SOURCE_DISCOVERY_WORKER_IMAGE", "").strip() or generic_image
    if spec.importers == ("npi",):
        return workers.os.getenv("HLTHPRT_NPI_WORKER_IMAGE", "").strip() or generic_image
    return generic_image


def _prepare_kubernetes_worker_job_launch(
    namespace: str,
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    state: dict[str, Any],
) -> dict[str, Any] | None:
    """Clear replaceable terminal Jobs while preserving failed EAU evidence for reconciliation."""
    workers = _workers_facade()
    if spec.worker_class == "process.EntityAddressUnified" and (
        state.get("job_status") in {"failed", "failing"} or state.get("terminal_failed") is True
    ):
        return {**state, "status": "failed", "message": "Failed EntityAddressUnified worker awaits reconciliation"}
    if state.get("job_status") == "succeeded" or state.get("terminal_failed") is True:
        try:
            workers._delete_terminal_kubernetes_worker_jobs(namespace, spec, launch_request)
        except workers._KubernetesApiError as exc:
            if exc.status != 404:
                return {**state, "status": "failed", "message": str(exc)}
    return None


def _resolve_kubernetes_job_image(spec: WorkerSpec, launch_request: dict[str, Any]) -> str:
    workers = _workers_facade()
    from api.provider_directory_cms_registry_worker import authorized_cms_registry_worker_launch

    launch = authorized_cms_registry_worker_launch(spec, launch_request)
    fhir_launch = provider_directory_source_worker.authorized_fhir_source_worker_launch(spec, launch_request)
    launch = fhir_launch if fhir_launch is not None else launch
    npi_launch = npi_source_worker.authorized_npi_source_worker_launch(spec, launch_request)
    launch = npi_launch if npi_launch is not None else launch
    reference_launch = workers.reference_source_worker.authorized_reference_source_worker_launch(spec, launch_request)
    launch = reference_launch if reference_launch is not None else launch
    aca_launch = workers.registry_aca_source_worker.authorized_aca_source_worker_launch(spec, launch_request)
    launch = aca_launch if aca_launch is not None else launch
    return launch.image if launch is not None else workers._configured_worker_job_image(spec, launch_request)


def _handle_existing_kubernetes_job(
    namespace: str,
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    job_name: str,
    state: dict[str, Any],
) -> tuple[str, dict[str, Any] | None]:
    workers = _workers_facade()
    if plan_pricing_worker_policy.is_factor_publication(spec, launch_request):
        try:
            existing = workers._kubernetes_request("GET", f"/apis/batch/v1/namespaces/{namespace}/jobs/{job_name}")
        except workers._KubernetesApiError:
            return "", {**state, "status": "failed", "message": "Existing pricing worker is unavailable"}
        if not plan_pricing_worker_policy.release_worker_job_set_matches(spec, launch_request, [existing]):
            return "", {**state, "status": "failed", "message": "Existing pricing worker differs from admission"}
    if spec.worker_class == "process.EntityAddressUnified":
        return "", workers._verify_existing_eau_kubernetes_job(namespace, spec, launch_request, job_name, state)
    return "exists", None


def _ensure_kubernetes_job(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    state: dict[str, Any],
) -> dict[str, Any]:
    """Create or verify one admitted Kubernetes Job for the requested worker."""
    workers = _workers_facade()
    try:
        provider_directory_source_worker.require_fresh_ordinary_profile_launch(spec, launch_request)
    except ValueError, RuntimeError:
        return {**state, "status": "failed", "message": "Profile worker requires fresh launch capacity"}
    image = _resolve_kubernetes_job_image(spec, launch_request)
    if not image:
        return {**state, "status": "failed", "message": "HLTHPRT_WORKER_JOB_IMAGE is not configured"}

    job = workers._worker_job_manifest(spec, launch_request, image)
    namespace = workers._kubernetes_namespace()
    if prep_failure := workers._prepare_kubernetes_worker_job_launch(namespace, spec, launch_request, state):
        return prep_failure

    status = "started"
    try:
        workers._kubernetes_request("POST", f"/apis/batch/v1/namespaces/{namespace}/jobs", job)
    except workers._KubernetesApiError as exc:
        if exc.status != 409:
            return {**state, "status": "failed", "message": str(exc)}
        status, immediate = _handle_existing_kubernetes_job(
            namespace, spec, launch_request, str(job["metadata"]["name"]), state
        )
        if immediate is not None:
            return immediate
    refreshed = workers._worker_state(spec, launch_request)
    if refreshed.get("job_status") == "purpose_mismatch":
        return {**refreshed, "status": "failed", "message": "Existing worker purpose does not match admission"}
    if status == "exists" and refreshed.get("running"):
        status = "already_running"
    return {**refreshed, "status": status}


def _is_job_deleting(k8s_job: dict[str, Any]) -> bool:
    raw_metadata = k8s_job.get("metadata")
    metadata_by_field = raw_metadata if isinstance(raw_metadata, dict) else {}
    return bool(str(metadata_by_field.get("deletionTimestamp") or "").strip())


def _is_active_owned_job_pod(pod_entry: Any, expected_job_uid: str) -> bool:
    if not isinstance(pod_entry, dict):
        return False
    raw_metadata = pod_entry.get("metadata")
    metadata_by_field = raw_metadata if isinstance(raw_metadata, dict) else {}
    if str(metadata_by_field.get("deletionTimestamp") or "").strip():
        return False
    owner_refs = metadata_by_field.get("ownerReferences")
    if not isinstance(owner_refs, list) or not any(
        isinstance(ref, dict)
        and ref.get("controller") is True
        and str(ref.get("uid") or "").strip() == expected_job_uid
        for ref in owner_refs
    ):
        return False
    status_by_field = pod_entry.get("status")
    return isinstance(status_by_field, dict) and status_by_field.get("phase") in {"Pending", "Running"}


def _has_nonterminal_job_pod(namespace: str, job_name: str, *, expected_job_uid: str) -> bool:
    workers = _workers_facade()
    if not expected_job_uid:
        return False
    selector = urllib.parse.urlencode({"labelSelector": f"job-name={job_name}"})
    try:
        body = workers._kubernetes_request("GET", f"/api/v1/namespaces/{namespace}/pods?{selector}")
    except workers._KubernetesApiError:
        return False
    raw_entries = body.get("items") if isinstance(body, dict) else None
    if not isinstance(raw_entries, list):
        return False
    return any(workers._is_active_owned_job_pod(pod_entry, expected_job_uid) for pod_entry in raw_entries)


def _has_required_job_selector_labels(
    k8s_job: dict[str, Any],
    spec: WorkerSpec,
    launch_request: dict[str, Any],
) -> bool:
    workers = _workers_facade()
    required_by_key = workers._kubernetes_selector_labels(spec, launch_request)
    raw_job_meta = k8s_job.get("metadata")
    job_labels = raw_job_meta.get("labels") if isinstance(raw_job_meta, dict) else None
    raw_spec = k8s_job.get("spec")
    raw_template = raw_spec.get("template") if isinstance(raw_spec, dict) else None
    raw_tpl_meta = raw_template.get("metadata") if isinstance(raw_template, dict) else None
    template_labels = raw_tpl_meta.get("labels") if isinstance(raw_tpl_meta, dict) else None
    if not isinstance(job_labels, dict) or not isinstance(template_labels, dict):
        return False
    return all(
        job_labels.get(key) == expected_value and template_labels.get(key) == expected_value
        for key, expected_value in required_by_key.items()
    )


def _verify_existing_eau_kubernetes_job(
    namespace: str,
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    expected_job_name: str,
    state: dict[str, Any],
) -> dict[str, Any]:
    workers = _workers_facade()
    encoded_name = urllib.parse.quote(expected_job_name, safe="")
    try:
        existing_job_by_field = workers._kubernetes_request(
            "GET", f"/apis/batch/v1/namespaces/{namespace}/jobs/{encoded_name}"
        )
    except workers._KubernetesApiError:
        return {**state, "status": "failed", "message": "Existing EntityAddressUnified worker is unavailable"}
    if not isinstance(existing_job_by_field, dict):
        return {**state, "status": "failed", "message": "Existing EntityAddressUnified worker is unavailable"}
    raw_metadata = existing_job_by_field.get("metadata")
    metadata_by_field = raw_metadata if isinstance(raw_metadata, dict) else {}
    if metadata_by_field.get("name") != expected_job_name:
        return {**state, "status": "failed", "message": "Existing EntityAddressUnified worker is unavailable"}
    if workers._is_job_deleting(existing_job_by_field) or workers._has_job_condition(
        existing_job_by_field, "FailureTarget"
    ):
        return {**state, "status": "failed", "message": "Existing EntityAddressUnified worker is terminating"}
    if not workers._is_scoped_job_set_matching(
        spec, launch_request, [existing_job_by_field]
    ) or not workers._has_required_job_selector_labels(existing_job_by_field, spec, launch_request):
        return {
            **state,
            "job_status": "purpose_mismatch",
            "status": "failed",
            "message": "Existing worker purpose does not match admission",
        }
    refreshed_by_field = workers._kubernetes_job_state(
        workers._kubernetes_worker_base(spec), [existing_job_by_field], spec, launch_request
    )
    if workers._is_terminal_worker_job(existing_job_by_field):
        return {
            **refreshed_by_field,
            "status": "failed",
            "message": "Existing EntityAddressUnified worker is already terminal",
        }
    expected_job_uid = str(metadata_by_field.get("uid") or "").strip()
    if refreshed_by_field["job_status"] not in {"active", "retrying"} and not workers._has_nonterminal_job_pod(
        namespace, expected_job_name, expected_job_uid=expected_job_uid
    ):
        return {
            **refreshed_by_field,
            "status": "failed",
            "message": "Existing EntityAddressUnified worker has no active execution evidence yet; retry shortly",
        }
    return {**refreshed_by_field, "status": "already_running"}


def _delete_terminal_kubernetes_worker_jobs(
    namespace: str,
    spec: WorkerSpec,
    launch_request: dict[str, Any],
) -> None:
    workers = _workers_facade()
    selector = workers._kubernetes_label_selector(spec, launch_request)
    path = f"/apis/batch/v1/namespaces/{namespace}/jobs?{urllib.parse.urlencode({'labelSelector': selector})}"
    jobs_response_by_field = workers._kubernetes_request("GET", path)
    jobs = workers._kubernetes_job_records(jobs_response_by_field)
    if not workers._is_scoped_job_set_matching(spec, launch_request, jobs):
        raise workers._KubernetesApiError(409, "Existing worker purpose does not match admission")
    if spec.worker_class == "process.EntityAddressUnified" and any(
        workers._is_failed_terminal_worker_job(job_entry) or workers._has_job_condition(job_entry, "FailureTarget")
        for job_entry in jobs
    ):
        raise workers._KubernetesApiError(409, "Failed EntityAddressUnified worker awaits reconciliation")
    for job_entry in jobs:
        raw_metadata = job_entry.get("metadata")
        metadata = raw_metadata if isinstance(raw_metadata, dict) else {}
        job_name = str(metadata.get("name") or "").strip()
        raw_status = job_entry.get("status")
        status = raw_status if isinstance(raw_status, dict) else {}
        active_count = int(status.get("active") or 0)
        succeeded_count = int(status.get("succeeded") or 0)
        failed_count = int(status.get("failed") or 0)
        is_terminal_delete_target = workers._is_terminal_worker_job(job_entry) or (
            active_count == 0 and succeeded_count > 0 and failed_count == 0
        )
        if not job_name or not is_terminal_delete_target:
            continue
        uid = metadata.get("uid")
        if not isinstance(uid, str) or not uid:
            raise workers._KubernetesApiError(409, "Existing worker UID is missing")
        try:
            workers._delete_kubernetes_job(namespace, job_name, uid=uid)
        except workers._KubernetesApiError as exc:
            if exc.status != 404:
                raise


def _delete_kubernetes_job(namespace: str, job_name: str, *, uid: str | None = None) -> None:
    workers = _workers_facade()
    encoded = urllib.parse.quote(job_name, safe="")
    delete_options_dict: dict[str, Any] = {
        "apiVersion": "v1",
        "kind": "DeleteOptions",
        "propagationPolicy": "Background",
    }
    if uid is not None:
        delete_options_dict["preconditions"] = {"uid": uid}
    workers._kubernetes_request(
        "DELETE",
        f"/apis/batch/v1/namespaces/{namespace}/jobs/{encoded}",
        delete_options_dict,
    )


def delete_kubernetes_worker_jobs(cancel_request: dict[str, Any]) -> dict[str, Any]:
    """Delete active Kubernetes worker jobs matching a cancel request."""
    workers = _workers_facade()
    if workers._launcher_mode() != "kubernetes":
        return {"enabled": False, "launcher": workers._launcher_mode(), "deleted": 0}

    worker_specs = workers._resolve_specs(cancel_request)
    if not worker_specs:
        return {"enabled": True, "deleted": 0, "reason": "no matching worker spec"}

    namespace = workers._kubernetes_namespace()
    if not workers._is_kubernetes_configured():
        return {
            "enabled": True,
            "namespace": namespace,
            "deleted": 0,
            "error": "kubernetes worker launcher is not configured",
        }

    deletion_entries: list[dict[str, Any]] = []
    deletion_errors: list[dict[str, Any]] = []
    for worker_spec in worker_specs:
        worker_entries, worker_errors = workers._delete_kubernetes_worker_jobs_for_spec(
            namespace, worker_spec, cancel_request
        )
        deletion_entries.extend(worker_entries)
        deletion_errors.extend(worker_errors)

    delete_summary_dict: dict[str, Any] = {
        "enabled": True,
        "namespace": namespace,
        "deleted": sum(1 for entry in deletion_entries if entry.get("deleted")),
        "items": deletion_entries,
    }
    if deletion_errors:
        delete_summary_dict["errors"] = deletion_errors
    return delete_summary_dict


def _delete_kubernetes_worker_jobs_for_spec(
    namespace: str,
    worker_spec: WorkerSpec,
    cancel_request: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Delete cancelable jobs for one worker spec and collect API errors."""
    workers = _workers_facade()
    selector = workers._kubernetes_label_selector(worker_spec, cancel_request)
    path = f"/apis/batch/v1/namespaces/{namespace}/jobs?{urllib.parse.urlencode({'labelSelector': selector})}"
    try:
        body = workers._kubernetes_request("GET", path)
    except workers._KubernetesApiError as exc:
        return [], [{"worker_class": worker_spec.worker_class, "status": exc.status, "error": str(exc)}]

    deletion_entries: list[dict[str, Any]] = []
    deletion_errors: list[dict[str, Any]] = []
    for job_entry in workers._kubernetes_job_records(body):
        deletion_entry, deletion_error = workers._delete_kubernetes_worker_job_record(namespace, worker_spec, job_entry)
        if deletion_entry:
            deletion_entries.append(deletion_entry)
        if deletion_error:
            deletion_errors.append(deletion_error)
    return deletion_entries, deletion_errors


def _kubernetes_job_records(body: dict[str, Any]) -> list[dict[str, Any]]:
    """Return Kubernetes Job records from a list response body."""
    raw_entries = body.get("items") if isinstance(body, dict) else []
    if not isinstance(raw_entries, list):
        raise TypeError("Kubernetes inventory items must be a list")
    return [entry for entry in raw_entries if isinstance(entry, dict)]


def _delete_kubernetes_worker_job_record(
    namespace: str,
    worker_spec: WorkerSpec,
    job_entry: dict[str, Any],
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Delete one active job or report why it was left alone."""
    workers = _workers_facade()
    raw_metadata = job_entry.get("metadata")
    metadata = raw_metadata if isinstance(raw_metadata, dict) else {}
    job_name = str(metadata.get("name") or "").strip()
    if not job_name:
        return None, None
    raw_status = job_entry.get("status")
    status = raw_status if isinstance(raw_status, dict) else {}
    active_count = int(status.get("active") or 0)
    succeeded_count = int(status.get("succeeded") or 0)
    failed_count = int(status.get("failed") or 0)
    if not active_count and (succeeded_count or failed_count):
        return workers._kubernetes_delete_record(job_name, worker_spec, deleted=False, reason="terminal"), None
    try:
        workers._delete_kubernetes_job(namespace, job_name)
    except workers._KubernetesApiError as exc:
        if exc.status == 404:
            return workers._kubernetes_delete_record(job_name, worker_spec, deleted=False, reason="not_found"), None
        return None, {
            "job_name": job_name,
            "worker_class": worker_spec.worker_class,
            "status": exc.status,
            "error": str(exc),
        }
    return workers._kubernetes_delete_record(job_name, worker_spec, deleted=True), None


def _kubernetes_delete_record(
    job_name: str,
    worker_spec: WorkerSpec,
    *,
    deleted: bool,
    reason: str | None = None,
) -> dict[str, Any]:
    """Build the public delete summary for one Kubernetes worker job."""
    deletion_summary_dict: dict[str, Any] = {
        "job_name": job_name,
        "worker_class": worker_spec.worker_class,
        "deleted": deleted,
    }
    if reason:
        deletion_summary_dict["reason"] = reason
    return deletion_summary_dict
