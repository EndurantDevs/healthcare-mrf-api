# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Worker resource profiles, PVC mounts, secret volume mounts, and replicas."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from api import plan_pricing_worker_policy, provider_directory_source_worker, worker_config
from process.registry import PROFILE_JOB_RESOURCES_BY_WORKER_CLASS, WorkerSpec


def _workers_facade():
    import api.control_workers as facade

    return facade


def _worker_job_resources(spec: WorkerSpec, payload_by_field: dict[str, Any] | None = None) -> dict[str, Any]:
    workers = _workers_facade()
    profile = workers._worker_job_resource_profile(spec, payload_by_field or {})
    if profile:
        return profile
    profile_resources = PROFILE_JOB_RESOURCES_BY_WORKER_CLASS.get(spec.worker_class)
    if profile_resources is not None:
        return copy.deepcopy(profile_resources)
    requests_dict = {
        key: resource_value
        for key, resource_value in {
            "cpu": workers.os.getenv("HLTHPRT_WORKER_JOB_CPU_REQUEST", "").strip(),
            "memory": workers.os.getenv("HLTHPRT_WORKER_JOB_MEMORY_REQUEST", "").strip(),
        }.items()
        if resource_value
    }
    limits_dict = {
        key: resource_value
        for key, resource_value in {
            "cpu": workers.os.getenv("HLTHPRT_WORKER_JOB_CPU_LIMIT", "").strip(),
            "memory": workers.os.getenv("HLTHPRT_WORKER_JOB_MEMORY_LIMIT", "").strip(),
        }.items()
        if resource_value
    }
    resource_dict: dict[str, Any] = {}
    if requests_dict:
        resource_dict["requests"] = requests_dict
    if limits_dict:
        resource_dict["limits"] = limits_dict
    return resource_dict


def _load_resource_profiles_by_key() -> dict[str, Any]:
    workers = _workers_facade()
    if (mounted_config := worker_config.load_worker_config()) is not None:
        return copy.deepcopy(mounted_config.resource_profiles)
    raw = workers.os.getenv("HLTHPRT_WORKER_JOB_RESOURCE_PROFILES_JSON", "").strip()
    if not raw:
        return {}
    try:
        parsed_by_key = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed_by_key if isinstance(parsed_by_key, dict) else {}


def _worker_job_resource_profile(spec: WorkerSpec, payload: dict[str, Any]) -> dict[str, Any]:
    workers = _workers_facade()
    profiles_by_key = workers._load_resource_profiles_by_key()
    if not profiles_by_key:
        return {}
    resource_class = str(payload.get("resource_class") or "").strip()
    candidates = [
        spec.worker_class,
        spec.queue,
        resource_class,
        f"ptg:{resource_class}" if resource_class else "",
    ]
    for key in candidates:
        if not key:
            continue
        profile = profiles_by_key.get(key)
        if isinstance(profile, dict):
            normalized_resource_dict = workers._normalize_resource_profile(profile)
            if normalized_resource_dict:
                return normalized_resource_dict
    return {}


def _normalize_resource_profile(profile: dict[str, Any]) -> dict[str, Any]:
    resources_by_section: dict[str, Any] = {}
    for section in ("requests", "limits"):
        section_values = profile.get(section)
        if not isinstance(section_values, dict):
            continue
        normalized_resource_dict = {
            key: str(entry_value).strip()
            for key, entry_value in section_values.items()
            if key in {"cpu", "memory"} and str(entry_value).strip()
        }
        if normalized_resource_dict:
            resources_by_section[section] = normalized_resource_dict
    return resources_by_section


def _worker_job_pvc_volumes(launch: Any = None) -> list[dict[str, Any]]:
    workers = _workers_facade()
    is_reviewed_delta = provider_directory_source_worker.is_delta_review_launch(launch)
    claim_name = workers.os.getenv("HLTHPRT_WORKER_JOB_PVC_NAME", "").strip()
    mount_path = workers.os.getenv("HLTHPRT_WORKER_JOB_PVC_MOUNT_PATH", "").strip()
    if not claim_name or not mount_path:
        if is_reviewed_delta:
            raise ValueError("delta_observed_worker_cache_required")
        return []

    claim_by_field: dict[str, str | bool] = {"claimName": claim_name}
    mount_by_field: dict[str, Any] = {"mountPath": mount_path}
    if is_reviewed_delta:
        claim_by_field["readOnly"] = True
        mount_by_field = workers._delta_review_cache_mount(mount_path)
    volume_name = workers.os.getenv("HLTHPRT_WORKER_JOB_PVC_VOLUME_NAME", "import-workdir").strip() or "import-workdir"
    runtime_volumes: list[dict[str, Any]] = []
    if is_reviewed_delta:
        scratch_name = "delta-worker-scratch"
        runtime_volumes.append(
            {
                "volume": {"name": scratch_name, "emptyDir": {"sizeLimit": "8Gi"}},
                "volumeMount": {"name": scratch_name, "mountPath": "/work"},
            }
        )
    return [
        *runtime_volumes,
        {
            "volume": {
                "name": volume_name,
                "persistentVolumeClaim": claim_by_field,
            },
            "volumeMount": {
                "name": volume_name,
                **mount_by_field,
            },
        },
    ]


def _delta_review_cache_mount(mount_path: str) -> dict[str, Any]:
    """Mount only the Delta directory from the existing shared artifact claim."""
    workers = _workers_facade()
    claim_root = Path(mount_path)
    artifact_root = Path(workers.os.getenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    if (
        not claim_root.is_absolute()
        or not artifact_root.is_relative_to(claim_root)
        or ".." in artifact_root.parts
        or ".." in claim_root.parts
    ):
        raise ValueError("delta_observed_worker_cache_required")
    delta_root = artifact_root / "delta-dental-directory"
    return {
        "mountPath": str(delta_root),
        "subPath": str(delta_root.relative_to(claim_root)),
        "readOnly": True,
    }


def _is_worker_class_selected(
    selection_spec: dict[str, Any],
    worker_class: str | None,
) -> bool:
    has_worker_classes = "workerClasses" in selection_spec
    has_worker_classes_alias = "worker_classes" in selection_spec
    if has_worker_classes and has_worker_classes_alias:
        return False
    if not has_worker_classes and not has_worker_classes_alias:
        return True
    selected_worker_classes = selection_spec["workerClasses" if has_worker_classes else "worker_classes"]
    if (
        not isinstance(selected_worker_classes, list)
        or not selected_worker_classes
        or any(
            not isinstance(selected_class, str) or not selected_class.strip()
            for selected_class in selected_worker_classes
        )
    ):
        return False
    return bool(worker_class) and worker_class in {selected_class.strip() for selected_class in selected_worker_classes}


def _worker_job_secret_source(
    mount_spec: dict[str, Any],
    secret_name: str,
) -> dict[str, Any] | None:
    workers = _workers_facade()
    workers._reject_broad_worker_secret(secret_name)
    secret_source_by_field: dict[str, Any] = {"secretName": secret_name}
    if bool(mount_spec.get("optional", False)):
        secret_source_by_field["optional"] = True
    has_default_mode = "defaultMode" in mount_spec
    has_default_mode_alias = "default_mode" in mount_spec
    if has_default_mode and has_default_mode_alias:
        return None
    if not has_default_mode and not has_default_mode_alias:
        return secret_source_by_field
    default_mode = mount_spec["defaultMode" if has_default_mode else "default_mode"]
    if isinstance(default_mode, bool) or not isinstance(default_mode, int) or not 0 <= default_mode <= 0o777:
        return None
    secret_source_by_field["defaultMode"] = default_mode
    return secret_source_by_field


def _is_secret_mount_selected(
    mount_spec: dict[str, Any],
    spec: WorkerSpec,
    launch_request: dict[str, Any] | None,
    fhir_source_launch: Any,
    is_pricing_publisher: bool,
) -> bool:
    workers = _workers_facade()
    if not workers._is_worker_class_selected(mount_spec, spec.worker_class):
        return False
    if plan_pricing_worker_policy.is_factor_selector(mount_spec):
        return plan_pricing_worker_policy.is_factor_reference_selected(
            mount_spec, spec.worker_class, launch_request, volume=True
        )
    if is_pricing_publisher:
        return False
    if (
        "purposes" not in mount_spec
        and "importers" in mount_spec
        and not workers._is_admitted_importer_selected(mount_spec, spec.worker_class, launch_request)
    ):
        return False
    return provider_directory_source_worker.is_worker_secret_volume_allowed(
        mount_spec, spec.worker_class, fhir_source_launch
    )


def _load_secret_volume_mount_specs() -> list[Any]:
    workers = _workers_facade()
    if (mounted_config := worker_config.load_worker_config()) is not None:
        return [copy.deepcopy(entry) for entry in mounted_config.secret_volume_mounts]
    raw = workers.os.getenv("HLTHPRT_WORKER_JOB_SECRET_VOLUME_MOUNTS_JSON", "").strip()
    if not raw:
        return []
    try:
        mount_specs = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return mount_specs if isinstance(mount_specs, list) else []


def _worker_job_secret_volumes(
    spec: WorkerSpec,
    fhir_source_launch: Any = None,
    *,
    launch_request: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Build validated secret mounts for the worker class and admitted importer."""
    workers = _workers_facade()
    mount_specs = workers._load_secret_volume_mount_specs()
    if not mount_specs:
        return []

    volumes: list[dict[str, Any]] = []
    used_names: set[str] = set()
    is_pricing_publisher = plan_pricing_worker_policy.is_factor_publication(spec, launch_request)
    for index, mount_spec in enumerate(mount_specs):
        if not isinstance(mount_spec, dict):
            continue
        if not workers._is_secret_mount_selected(
            mount_spec, spec, launch_request, fhir_source_launch, is_pricing_publisher
        ):
            continue
        secret_name = str(mount_spec.get("secretName") or mount_spec.get("secret_name") or "").strip()
        mount_path = str(mount_spec.get("mountPath") or mount_spec.get("mount_path") or "").strip()
        if not secret_name or not mount_path:
            continue
        secret_dict = workers._worker_job_secret_source(mount_spec, secret_name)
        if secret_dict is None:
            continue
        volume_name = workers._dns_safe(str(mount_spec.get("name") or secret_name))[:54].strip("-") or f"secret-{index}"
        if volume_name in used_names:
            volume_name = f"{volume_name[:50].rstrip('-')}-{index}"
        used_names.add(volume_name)
        volume_mount_dict: dict[str, Any] = {
            "name": volume_name,
            "mountPath": mount_path,
            "readOnly": mount_spec.get("readOnly", mount_spec.get("read_only", True)) is not False,
        }
        sub_path = str(mount_spec.get("subPath") or mount_spec.get("sub_path") or "").strip()
        if sub_path:
            volume_mount_dict["subPath"] = sub_path
        volumes.append(
            {
                "volume": {"name": volume_name, "secret": secret_dict},
                "volumeMount": volume_mount_dict,
            }
        )
    return volumes


def _worker_start_replicas(spec: WorkerSpec) -> int:
    workers = _workers_facade()
    if spec.role != "start" or spec.worker_class == "process.EntityAddressUnified":
        return 1
    for entry in workers._csv(workers.os.getenv("HLTHPRT_WORKER_JOB_START_REPLICAS", "")):
        name, separator, raw_count = entry.partition("=")
        if not separator or name.strip() not in {spec.worker_class, spec.queue}:
            continue
        try:
            return max(1, int(raw_count.strip()))
        except ValueError:
            return 1
    return 1
