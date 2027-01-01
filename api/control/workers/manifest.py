# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Kubernetes Job manifest, container, environment, and secret-selection helpers."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any

from api import (
    cigna_collection_worker,
    network_import_worker_image,
    npi_source_worker,
    plan_pricing_worker_policy,
    provider_directory_source_publication,
    provider_directory_source_worker,
    worker_config,
)
from process import mrf_discovery_acquisition_guard as mrf_acquisition
from process.control_lifecycle import _SOURCE_PROFILE_IMPORTERS_BY_MODULE
from process.registry import WorkerSpec


def _workers_facade():
    import api.control_workers as facade

    return facade


def _is_code_calibration_job(spec: WorkerSpec, launch_request: dict[str, Any]) -> bool:
    """Only persisted exact admission can select the fixed diagnostic deadline."""
    workers = _workers_facade()
    identity = getattr(launch_request, "code_calibration_job", None)
    return (
        isinstance(launch_request, workers._AdmittedWorkerRequest)
        and identity is not None
        and identity == getattr(launch_request, "admitted_job", None)
        and identity
        == (
            launch_request.get("run_id"),
            "plan-pricing-code-projection",
            "arq:PTGCandidateAudit",
            "control_single_job_start",
            "plan_pricing_code_projection_" + str(launch_request.get("run_id") or ""),
        )
        and spec.worker_class == "process.PTGCandidateAudit"
        and spec.queue == "arq:PTGCandidateAudit"
    )


def _discovery_acquisition_environment(spec: WorkerSpec) -> list[dict[str, str]]:
    workers = _workers_facade()
    if spec.importers != (mrf_acquisition.IMPORTER,):
        return []
    setting = mrf_acquisition.CONTROL_RELATION_ENV
    env_value = workers.os.getenv(setting)
    return [] if env_value is None else [{"name": setting, "value": env_value}]


def _worker_import_id(spec: WorkerSpec, launch_request: dict[str, Any]) -> str:
    """Keep equivalent admitted collection requests on the same source."""
    collection_job = cigna_collection_worker.authorized_collection_worker_job(spec, launch_request)
    if collection_job is not None:
        return collection_job.source_file_import_id
    return str(launch_request.get("import_id") or "").strip()


def _single_job_target_environment(spec: WorkerSpec, launch_request: dict[str, Any]) -> list[dict[str, Any]]:
    workers = _workers_facade()
    target_job_id = workers._single_job_worker_target(spec, launch_request)
    if not target_job_id:
        return []
    entries: list[dict[str, Any]] = [{"name": "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "value": target_job_id}]
    if spec.worker_class == "process.EntityAddressUnified":
        entries.append(
            {
                "name": "HLTHPRT_WORKER_POD_UID",
                "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}},
            }
        )
    return entries


_HOSPITAL_PRICE_US_EGRESS_HOSTS = (
    "cdn.hs.uab.edu,d2cg6hcwj0g0z0.cloudfront.net,"
    "shelteringarmsinstitute.com,bilh.org,ajh.org,bidmilton.org,"
    "bidneedham.org,bidplymouth.org,bidmc.org,exeterhospital.org,"
    "mountauburnhospital.org,nebh.org,winchesterhospital.org,"
    "www.northwell.edu"
)


def _needs_source_policy_env(spec: WorkerSpec, launch_request: dict[str, Any]) -> bool:
    workers = _workers_facade()
    return bool(
        workers._uses_named_nucc_worker(spec)
        or plan_pricing_worker_policy.is_factor_publication(spec, launch_request)
        or set(spec.importers).intersection(_SOURCE_PROFILE_IMPORTERS_BY_MODULE.values())
        or provider_directory_source_worker.authorized_fhir_source_worker_launch(spec, launch_request) is not None
        or npi_source_worker.authorized_npi_source_worker_launch(spec, launch_request) is not None
    )


def _worker_job_environment(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
) -> tuple[list[dict[str, Any]], str]:
    """Build the explicit environment for one worker Job."""
    workers = _workers_facade()
    env_list: list[dict[str, Any]] = [
        {"name": "HLTHPRT_WORKER_LAUNCHER", "value": "process"},
        {"name": "HLTHPRT_IMPORT_NODE_ID", "value": workers.os.getenv("HLTHPRT_IMPORT_NODE_ID", "")},
        {"name": "HLTHPRT_ACTIVE_WORKER_CLASS", "value": spec.worker_class},
        {"name": "HLTHPRT_ACTIVE_WORKER_QUEUE", "value": spec.queue},
    ]
    env_list.extend(workers._discovery_acquisition_environment(spec))
    import_id = workers._worker_import_id(spec, launch_request)
    if import_id:
        env_list.append({"name": "HLTHPRT_IMPORT_ID_OVERRIDE", "value": import_id})
    run_id = str(launch_request.get("run_id") or "").strip()
    if run_id:
        env_list.append({"name": "HLTHPRT_CONTROL_RUN_ID", "value": run_id})
    if _needs_source_policy_env(spec, launch_request):
        policy_setting = "HLTHPRT_SOURCE_PROFILE_ROLE_POLICY_FILE"
        if policy_path := workers.os.environ.get(policy_setting):
            env_list.append({"name": policy_setting, "value": policy_path})
    if workers._is_code_calibration_job(spec, launch_request):
        env_list.append({"name": "HLTHPRT_PTG_CANDIDATE_AUDIT_JOB_TIMEOUT", "value": "385"})
    env_list.extend(network_import_worker_image.network_import_job_environment(spec, launch_request))
    env_list.extend(workers._single_job_target_environment(spec, launch_request))
    if spec.worker_class == "process.PTGHuge":
        env_list.append(
            {
                "name": "HLTHPRT_PTG2_V3_FINALIZER_IDENTITY_MAP_MAX_BYTES",
                "value": "68719476736",
            }
        )
    if spec.worker_class == "process.HospitalPrices":
        env_list.append(
            {
                "name": "HLTHPRT_HOSPITAL_PRICE_US_EGRESS_HOSTS",
                "value": _HOSPITAL_PRICE_US_EGRESS_HOSTS,
            }
        )
    env_list.extend(workers._worker_job_secret_env(spec.worker_class, launch_request=launch_request))
    env_list.extend(provider_directory_source_worker.source_proxy_environment(spec, launch_request, env_list))
    return env_list, run_id


def _apply_source_container_overrides(
    container_dict: dict[str, Any],
    spec: WorkerSpec,
    launch_request: dict[str, Any],
) -> Any:
    workers = _workers_facade()
    from api.provider_directory_cms_registry_worker import COMMAND, authorized_cms_registry_worker_launch

    cms_launch = authorized_cms_registry_worker_launch(spec, launch_request)
    if cms_launch is not None:
        container_dict.update(image=cms_launch.image, command=list(COMMAND), workingDir="/app")
    fhir_launch = provider_directory_source_worker.authorized_fhir_source_worker_launch(spec, launch_request)
    if fhir_launch is not None:
        container_dict.update(
            image=fhir_launch.image, command=list(provider_directory_source_worker.COMMAND), workingDir="/app"
        )
        if type(fhir_launch) is provider_directory_source_worker.FHIRSourcePublicationLaunch:
            container_dict["args"] = ["publish"]
    npi_launch = npi_source_worker.authorized_npi_source_worker_launch(spec, launch_request)
    if npi_launch is not None:
        container_dict.update(image=npi_launch.image, command=list(npi_source_worker.COMMAND), workingDir="/app")
    if resources := workers._worker_job_resources(spec, launch_request):
        container_dict["resources"] = resources
    return fhir_launch


def _worker_job_container(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    image: str,
) -> tuple[dict[str, Any], list[dict[str, Any]], str]:
    """Build the container and volume records for one worker Job."""
    workers = _workers_facade()
    reference_launch = workers.reference_source_worker.authorized_reference_source_worker_launch(spec, launch_request)
    if reference_launch is None:
        env_list, run_id = workers._worker_job_environment(spec, launch_request)
    else:
        env_list, run_id = workers.reference_source_worker.job_environment(reference_launch), reference_launch.run_id

    container_dict: dict[str, Any] = {
        "name": "worker",
        "image": image,
        "imagePullPolicy": workers.os.getenv("HLTHPRT_WORKER_JOB_IMAGE_PULL_POLICY", "IfNotPresent"),
        "workingDir": str(workers._repo_root()),
        "command": workers._worker_command(workers._worker_python(), spec),
        "env": env_list,
        "securityContext": workers._worker_job_container_security_context(),
    }
    fhir_launch = _apply_source_container_overrides(container_dict, spec, launch_request)
    if reference_launch is not None:
        container_dict.update(
            image=reference_launch.image, command=list(workers.reference_source_worker.COMMAND), workingDir="/app"
        )
        return container_dict, [], run_id
    aca_launch = workers.registry_aca_source_worker.authorized_aca_source_worker_launch(spec, launch_request)
    if aca_launch is not None:
        container_dict.update(
            image=aca_launch.image, command=list(workers.registry_aca_source_worker.COMMAND), workingDir="/app"
        )
    env_from_list = workers._worker_container_env_from(fhir_launch)
    if env_from_list:
        container_dict["envFrom"] = env_from_list
    pvc_volumes = workers._worker_job_pvc_volumes(fhir_launch)
    volumes = [
        *pvc_volumes,
        *workers._worker_job_secret_volumes(spec, fhir_launch, launch_request=launch_request),
    ]
    if volumes:
        container_dict["volumeMounts"] = [volume_spec["volumeMount"] for volume_spec in volumes]
    return workers._worker_source_policy_container(container_dict, volumes, fhir_launch), volumes, run_id


def _worker_container_env_from(launch: Any) -> list[dict[str, Any]]:
    """Keep broad Secret imports off Delta observation and reviewed producer workers."""
    workers = _workers_facade()
    environment_refs = workers._worker_job_env_from()
    if provider_directory_source_worker.uses_isolated_delta_environment(launch):
        return [entry for entry in environment_refs if "secretRef" not in entry]
    return environment_refs


def _worker_source_policy_container(
    container_dict: dict[str, Any],
    volumes: list[dict[str, Any]],
    fhir_source_launch: Any,
) -> dict[str, Any]:
    workers = _workers_facade()
    if fhir_source_launch is not None:
        container_dict["env"] = [
            entry
            for entry in container_dict["env"]
            if entry["name"] != "HLTHPRT_SOURCE_PROFILE_ROLE_POLICY_FILE"
            or "value" not in entry
            or workers._is_worker_policy_path_mounted(entry["value"], volumes)
        ]
    if provider_directory_source_worker.uses_isolated_delta_environment(fhir_source_launch):
        container_dict["env"].append({"name": "HLTHPRT_IMPORT_STATUS_EVENT_URL", "value": ""})
    if provider_directory_source_worker.is_delta_review_launch(fhir_source_launch):
        container_dict["env"].append({"name": "SQLITE_TMPDIR", "value": "/tmp"})
    return container_dict


def _is_worker_policy_path_mounted(path: str, volumes: list[dict[str, Any]]) -> bool:
    """Match files in the builder's flat Secret projection, including root subPaths."""
    workers = _workers_facade()
    policy_path = Path(workers.os.path.normpath(path))
    for volume in volumes:
        if "secret" not in volume["volume"]:
            continue
        mount = volume["volumeMount"]
        mount_path = Path(workers.os.path.normpath(mount["mountPath"]))
        if workers.os.path.normpath(mount.get("subPath") or ".") != ".":
            if policy_path == mount_path:
                return True
        elif policy_path.parent == mount_path:
            return True
    return False


def _worker_active_deadline_seconds(spec: WorkerSpec, launch_request: dict[str, Any]) -> int:
    workers = _workers_facade()
    active_deadline_seconds = int(workers.os.getenv("HLTHPRT_WORKER_JOB_ACTIVE_DEADLINE_SECONDS", "0") or "0")
    if active_deadline_seconds > 0 and spec.worker_class == workers._PROVIDER_DIRECTORY_WORKER_CLASS:
        active_deadline_seconds = max(active_deadline_seconds, workers._PROVIDER_DIRECTORY_MIN_ACTIVE_DEADLINE_SECONDS)
    if workers._is_code_calibration_job(spec, launch_request):
        active_deadline_seconds = min(active_deadline_seconds, 415) if active_deadline_seconds > 0 else 415
    if (spec.worker_class, spec.importers) == ("process.RegistryFHIRCatalogSync", ("registry-fhir-catalog-sync",)):
        return 0
    return active_deadline_seconds


def _worker_job_spec(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    container_dict: dict[str, Any],
    volumes: list[dict[str, Any]],
    run_id: str,
) -> tuple[dict[str, str], dict[str, Any]]:
    """Build labels and the Kubernetes Job spec around one container."""
    workers = _workers_facade()
    pod_spec_dict: dict[str, Any] = {
        "restartPolicy": "Never",
        "automountServiceAccountToken": False,
        "securityContext": workers._worker_job_pod_security_context(
            has_group_read_volume=bool(volumes),
        ),
        "containers": [container_dict],
    }
    if priority_class := workers._hospital_worker_priority_class(spec):
        pod_spec_dict["priorityClassName"] = priority_class
    if volumes:
        pod_spec_dict["volumes"] = [volume_spec["volume"] for volume_spec in volumes]
    service_account = workers.os.getenv("HLTHPRT_WORKER_JOB_SERVICE_ACCOUNT", "").strip()
    if service_account:
        pod_spec_dict["serviceAccountName"] = service_account
    pull_secret = workers.os.getenv("HLTHPRT_WORKER_JOB_IMAGE_PULL_SECRET", "").strip()
    if pull_secret:
        pod_spec_dict["imagePullSecrets"] = [{"name": secret_name} for secret_name in workers._csv(pull_secret)]

    labels_by_key = {
        "app.kubernetes.io/name": "healthporta-import-worker",
        "app.kubernetes.io/managed-by": "healthporta-worker-launcher",
        "healthporta.com/engine": workers._ENGINE_LABEL,
        "healthporta.com/worker-class-hash": workers._label_hash(spec.worker_class),
        "healthporta.com/role": spec.role,
    }
    if run_id:
        labels_by_key["healthporta.com/run-id-hash"] = workers._label_hash(run_id)
    job_spec_dict: dict[str, Any] = {
        "backoffLimit": int(workers.os.getenv("HLTHPRT_WORKER_JOB_BACKOFF_LIMIT", "0")),
        "ttlSecondsAfterFinished": int(workers.os.getenv("HLTHPRT_WORKER_JOB_TTL_SECONDS", "86400")),
        "template": {
            "metadata": {"labels": labels_by_key},
            "spec": pod_spec_dict,
        },
    }
    active_deadline_seconds = _worker_active_deadline_seconds(spec, launch_request)
    if active_deadline_seconds > 0:
        job_spec_dict["activeDeadlineSeconds"] = active_deadline_seconds
    replicas = workers._worker_start_replicas(spec)
    if replicas > 1:
        job_spec_dict["parallelism"] = replicas
        job_spec_dict["completions"] = replicas
    return labels_by_key, job_spec_dict


def _hospital_worker_priority_class(spec: WorkerSpec) -> str:
    workers = _workers_facade()
    if spec.worker_class != "process.HospitalPrices":
        return ""
    return workers.os.getenv("HLTHPRT_HOSPITAL_PRICE_WORKER_JOB_PRIORITY_CLASS", "").strip()


def _worker_job_annotations(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    labels_by_key: dict[str, str],
    run_id: str,
) -> dict[str, str]:
    workers = _workers_facade()
    fhir_launch = provider_directory_source_worker.authorized_fhir_source_worker_launch(spec, launch_request)
    annotations_by_key = {
        "healthporta.com/queue": spec.queue,
        "healthporta.com/worker-class": spec.worker_class,
        "healthporta.com/importers": ",".join(spec.importers),
        "healthporta.com/run-id": run_id,
    }
    if (
        labels_by_key.get("healthporta.com/worker-purpose") == plan_pricing_worker_policy.FACTOR_PURPOSE
        and isinstance(launch_request, workers._AdmittedWorkerRequest)
        and launch_request.admitted_job is not None
    ):
        annotations_by_key["healthporta.com/importers"] = launch_request.admitted_job[1]
    if fhir_launch is not None and fhir_launch.retry_of_run_id:
        annotations_by_key["healthporta.com/source-root-run-id"] = fhir_launch.root_run_id
    annotations_by_key.update(provider_directory_source_worker.fresh_route_annotations(spec, launch_request))
    annotations_by_key.update(provider_directory_source_worker.source_proxy_annotations(spec, launch_request))
    return annotations_by_key


def _worker_job_manifest(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    image: str,
) -> dict[str, Any]:
    """Build the Kubernetes Job manifest for one import worker."""
    workers = _workers_facade()
    job_name = workers._worker_job_name(spec, launch_request)
    container_dict, volumes, run_id = workers._worker_job_container(spec, launch_request, image)
    labels_by_key, job_spec_dict = workers._worker_job_spec(spec, launch_request, container_dict, volumes, run_id)
    from api.provider_directory_cms_registry_worker import apply_cms_registry_worker_spec

    pod_spec = job_spec_dict["template"]["spec"]
    apply_cms_registry_worker_spec(spec, launch_request, labels_by_key, pod_spec)
    provider_directory_source_worker.apply_fhir_source_worker_spec(spec, launch_request, labels_by_key, pod_spec)
    npi_source_worker.apply_npi_source_worker_spec(spec, launch_request, labels_by_key, pod_spec)
    workers.reference_source_worker.apply_reference_source_worker_spec(
        spec, launch_request, labels_by_key, job_spec_dict
    )
    plan_pricing_worker_policy.configure_factor_job(spec, launch_request, labels_by_key, job_spec_dict, volumes)
    workers.registry_aca_source_worker.apply_aca_source_worker_spec(spec, launch_request, labels_by_key, pod_spec)
    annotations_by_key = _worker_job_annotations(spec, launch_request, labels_by_key, run_id)
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": job_name,
            "labels": labels_by_key,
            "annotations": annotations_by_key,
        },
        "spec": job_spec_dict,
    }


def _worker_job_env_from() -> list[dict[str, Any]]:
    workers = _workers_facade()
    env_from_list: list[dict[str, Any]] = []
    for name in workers._csv(workers.os.getenv("HLTHPRT_WORKER_JOB_ENV_FROM_CONFIGMAP", "")):
        env_from_list.append({"configMapRef": {"name": name}})
    for name in workers._csv(workers.os.getenv("HLTHPRT_WORKER_JOB_ENV_FROM_SECRET", "")):
        workers._reject_broad_worker_secret(name)
        env_from_list.append({"secretRef": {"name": name}})
    return env_from_list


def _reject_broad_worker_secret(secret_name: str) -> None:
    """Keep route credentials off broad worker environments and volumes."""
    workers = _workers_facade()
    workers._reject_edition_publisher_secret(secret_name)
    pool_secrets = provider_directory_source_worker.configured_source_proxy_pool_secrets()
    if secret_name in pool_secrets:
        raise ValueError("worker_proxy_pool_broad_secret_forbidden")


def _reject_edition_publisher_secret(secret_name: str) -> None:
    if secret_name == provider_directory_source_publication.reserved_edition_secret_name():
        raise ValueError("worker_edition_publisher_secret_forbidden")


def _has_broad_worker_secret_reference(job: dict[str, Any], launch: Any = None) -> bool:
    """Allow the edition Secret only at the admitted publication container's exact keyref."""
    reserved_secrets = set(provider_directory_source_worker.configured_source_proxy_pool_secrets())
    edition_name = provider_directory_source_publication.reserved_edition_secret_name()
    if edition_name:
        reserved_secrets.add(edition_name)
    if not reserved_secrets:
        return False
    try:
        pod = job["spec"]["template"]["spec"]
        containers = [*pod.get("containers", []), *pod.get("initContainers", []), *pod.get("ephemeralContainers", [])]
        if edition_name:
            allowed_entries = []
            if (
                type(launch) is provider_directory_source_worker.FHIRSourcePublicationLaunch
                and launch.edition_secret
                and launch.edition_secret == provider_directory_source_publication.configured_edition_secret()
            ):
                allowed_entries = provider_directory_source_publication.environment(launch)
            if any(
                entry.get("valueFrom", {}).get("secretKeyRef", {}).get("name") == edition_name
                and (container is not pod["containers"][0] or entry not in allowed_entries)
                for container in containers
                for entry in container.get("env", [])
            ):
                return True
        if any(
            reference.get("secretRef", {}).get("name") in reserved_secrets
            for container in containers
            for reference in container.get("envFrom", [])
        ):
            return True
        for volume in pod.get("volumes", []):
            if volume.get("secret", {}).get("secretName") in reserved_secrets:
                return True
            if any(
                reference.get("secret", {}).get("name") in reserved_secrets
                for reference in volume.get("projected", {}).get("sources", [])
            ):
                return True
        return False
    except KeyError, IndexError, AttributeError, TypeError:
        return True


def _worker_job_secret_env_specs() -> list[Any]:
    """Read the selector list from the mounted worker config or legacy variables."""
    workers = _workers_facade()
    if (mounted_config := worker_config.load_worker_config()) is not None:
        return [copy.deepcopy(entry) for entry in mounted_config.secret_env_selectors]

    if path := workers.os.getenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_FILE", "").strip():
        try:
            parsed = json.loads(Path(path).read_text(encoding="utf-8"))
        except OSError, ValueError:
            return []
        return parsed if isinstance(parsed, list) else []

    secret_env_spec_list: list[Any] = []
    part = 1
    while raw := workers.os.getenv(
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON" + ("" if part == 1 else f"_{part}"), ""
    ).strip():
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
        if not isinstance(parsed, list):
            return []
        secret_env_spec_list.extend(parsed)
        part += 1
    return secret_env_spec_list


def _worker_job_secret_env(
    worker_class: str | None = None,
    *,
    launch_request: dict[str, Any] | None = None,
    source_launch: Any = None,
) -> list[dict[str, Any]]:
    """Build explicitly named worker environment values from secret keys."""
    workers = _workers_facade()
    secret_env_spec_list = workers._worker_job_secret_env_specs()

    observed_launch = getattr(launch_request, "fhir_source_launch", None)
    if source_launch is None and provider_directory_source_worker.uses_isolated_delta_environment(observed_launch):
        if worker_class is None or worker_class not in workers._BY_WORKER_CLASS:
            raise KeyError(worker_class)
        source_launch = provider_directory_source_worker.authorized_fhir_source_worker_launch(
            workers._BY_WORKER_CLASS[worker_class],
            launch_request,
        )
    environment_by_name: dict[str, dict[str, Any]] = {}
    for secret_env_spec in secret_env_spec_list:
        if not isinstance(secret_env_spec, dict):
            continue
        if not provider_directory_source_worker.is_observation_secret_allowed(secret_env_spec, source_launch):
            continue
        if not workers._is_worker_class_selected(secret_env_spec, worker_class):
            continue
        if not workers._is_admitted_importer_selected(secret_env_spec, worker_class, launch_request):
            continue
        environment_name = str(secret_env_spec.get("name") or "").strip()
        secret_name = str(secret_env_spec.get("secretName") or secret_env_spec.get("secret_name") or "").strip()
        secret_key = str(secret_env_spec.get("key") or "").strip()
        if not environment_name or not secret_name or not secret_key:
            continue
        workers._reject_edition_publisher_secret(secret_name)
        secret_key_reference_by_field: dict[str, Any] = {
            "name": secret_name,
            "key": secret_key,
        }
        if bool(secret_env_spec.get("optional", False)):
            secret_key_reference_by_field["optional"] = True
        environment_by_name[environment_name] = {
            "name": environment_name,
            "valueFrom": {"secretKeyRef": secret_key_reference_by_field},
        }
    return list(environment_by_name.values())


def _is_hospital_proxy_pool_selector(selection_spec: dict[str, Any], worker_class: str | None) -> bool:
    """Allow an explicit HospitalPrices selector to bind the proxy pool Secret."""
    workers = _workers_facade()
    if worker_class != "process.HospitalPrices":
        return False
    worker_classes = selection_spec.get("workerClasses")
    if worker_classes is None:
        worker_classes = selection_spec.get("worker_classes")
    secret_name = str(selection_spec.get("secretName") or selection_spec.get("secret_name") or "").strip()
    configured_pool_secret = workers.os.getenv(provider_directory_source_worker.PROXY_POOL_SECRET_ENV, "").strip()
    return (
        bool(configured_pool_secret)
        and secret_name == configured_pool_secret
        and worker_classes == ["process.HospitalPrices"]
        and "purposes" not in selection_spec
        and "importers" not in selection_spec
        and "sourceProxyPool" not in selection_spec
        and "sharedForRoutes" not in selection_spec
        and selection_spec.get("optional", False) is False
        and str(selection_spec.get("name") or "").strip() == provider_directory_source_worker.PROXY_POOL_ENV
        and str(selection_spec.get("key") or "").strip() == provider_directory_source_worker.PROXY_POOL_ENV
    )


def _is_admitted_importer_selected(
    selection_spec: dict[str, Any],
    worker_class: str | None,
    launch_request: dict[str, Any] | None,
) -> bool:
    """Require exact single-job admission before selecting importer-scoped secrets."""
    workers = _workers_facade()
    from api.provider_directory_cms_registry_worker import is_cms_registry_secret_selected

    if (
        pricing_selection := plan_pricing_worker_policy.factor_environment_selection(
            selection_spec, worker_class, launch_request
        )
    ) is not None:
        return pricing_selection
    if workers._is_hospital_proxy_pool_selector(selection_spec, worker_class):
        return True
    if selection_spec.get("purposes") == [
        provider_directory_source_worker.PURPOSE
    ] or provider_directory_source_worker.requires_source_proxy_admission(selection_spec):
        return provider_directory_source_worker.is_fhir_source_secret_selected(
            selection_spec, worker_class, launch_request
        )
    if selection_spec.get("purposes") == [npi_source_worker.PURPOSE]:
        return npi_source_worker.is_npi_source_secret_selected(selection_spec, worker_class, launch_request)
    if selection_spec.get("purposes") == [workers.registry_aca_source_worker.PURPOSE]:
        return workers.registry_aca_source_worker.is_aca_source_secret_selected(
            selection_spec, worker_class, launch_request
        )
    if selection_spec.get("purposes") == [workers.reference_source_worker.PURPOSE]:
        return workers.reference_source_worker.is_reference_source_secret_selected(
            selection_spec, worker_class, launch_request
        )
    if not is_cms_registry_secret_selected(selection_spec, worker_class, launch_request):
        return False

    return workers._is_recorded_importer_selected(selection_spec, worker_class, launch_request)


def _is_recorded_importer_selected(
    selection_spec: dict[str, Any],
    worker_class: str | None,
    launch_request: dict[str, Any] | None,
) -> bool:
    workers = _workers_facade()
    if "importers" not in selection_spec:
        return True
    selected = selection_spec["importers"]
    if (
        not isinstance(selected, list)
        or not selected
        or any(not isinstance(name, str) or not name or name != name.strip() for name in selected)
        or not ("workerClasses" in selection_spec or "worker_classes" in selection_spec)
    ):
        raise ValueError("importer-scoped worker secret selector is invalid")
    if launch_request is None:
        return False
    admission = launch_request.admitted_job if isinstance(launch_request, workers._AdmittedWorkerRequest) else None
    importer = admission[1] if admission else launch_request.get("importer")
    if importer not in selected:
        return False
    from api.control_imports import _SINGLE_JOB_ADAPTERS, _enqueue_job_options

    spec = workers._BY_WORKER_CLASS.get(worker_class) if worker_class is not None else None
    adapter = _SINGLE_JOB_ADAPTERS.get(importer, {}) if isinstance(importer, str) else {}
    if (
        admission is None
        or spec is None
        or spec.role != "start"
        or not workers._uses_single_job_worker(spec)
        or importer not in spec.importers
        or launch_request.get("importer", importer) != importer
        or admission[:4] != (launch_request.get("run_id"), importer, spec.queue, "control_single_job_start")
        or admission[4] != workers._single_job_worker_target(spec, launch_request)
        or adapter.get("queue") != spec.queue
        or not adapter.get("job_prefix")
        or admission[4] != _enqueue_job_options(adapter, {"run_id": admission[0]})["_job_id"]
    ):
        raise ValueError("importer-scoped worker secret requires exact admitted job")
    return True


def _worker_job_container_security_context() -> dict[str, Any]:
    return {
        "allowPrivilegeEscalation": False,
        "capabilities": {"drop": ["ALL"]},
    }


def _worker_job_pod_security_context(
    *,
    has_group_read_volume: bool,
) -> dict[str, Any]:
    security_context_dict: dict[str, Any] = {
        "runAsNonRoot": True,
        "runAsUser": 65534,
        "runAsGroup": 65534,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    if has_group_read_volume:
        security_context_dict["fsGroup"] = 65534
        security_context_dict["fsGroupChangePolicy"] = "OnRootMismatch"
    return security_context_dict


def _worker_job_name(spec: WorkerSpec, launch_request: dict[str, Any]) -> str:
    workers = _workers_facade()
    run_id = str(launch_request.get("run_id") or launch_request.get("import_id") or "adhoc").strip()
    seed = f"{workers._ENGINE_LABEL}:{spec.worker_class}:{spec.role}:{run_id}"
    suffix = hashlib.sha1(seed.encode("utf-8")).hexdigest()[:10]
    base = workers._dns_safe(f"hpw-{workers._ENGINE_LABEL}-{spec.worker_class}-{spec.role}")
    return f"{base[:52]}-{suffix}"[:63].rstrip("-")
