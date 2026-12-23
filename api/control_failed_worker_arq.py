# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded ARQ Redis cleanup after terminal Kubernetes worker-job failures."""

from __future__ import annotations

import asyncio
import datetime as dt
import inspect
import logging
import os
import re
import time
import urllib.parse
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from redis.exceptions import WatchError

logger = logging.getLogger(__name__)

_DEFAULT_CLEANUP_TIMEOUT_SECONDS = 5.0
_DEFAULT_PROOF_TIMEOUT_SECONDS = 3.0
_DEFAULT_CLOSE_TIMEOUT_SECONDS = 2.0
_RECOVERY_WINDOW_SECONDS = 24 * 60 * 60
_RECOVERY_COOLDOWN_SECONDS = 30.0
_UNPROVEN_LOCK_COOLDOWN_SECONDS = 600.0
_RECOVERY_CACHE_LIMIT = 1024
_POD_UID_LOCK_PREFIX = "k8s-pod-uid:"
_PYTHON_EXECUTABLE_RE = re.compile(r"^python(?:3(?:\.\d+)?)?$")
_TERMINAL_CLEAN_REASONS = frozenset({None, "result_present", "identity_mismatch", "identity_unavailable"})
_INTERNAL_WORKER_STATE_FIELDS = frozenset(
    {"dead_pod_uids", "pod_uid_ownership_required", "legacy_run_id_verified", "pod_count"}
)
_SOURCE_WORKER_COMMANDS_BY_CLASS: dict[str, tuple[tuple[str, ...], ...]] = {
    "process.Geo": (("/usr/local/bin/reference-source-worker",),),
    "process.NPI": (("/usr/local/bin/npi-source-worker",),),
    "process.ProviderDirectoryFHIR": (
        ("/usr/local/bin/fhir-source-worker",),
        ("/usr/local/bin/fhir-source-worker", "publish"),
        ("/usr/local/bin/cms-registry-source-worker",),
    ),
    "process.RegistryACASource": (("/usr/local/bin/aca-registry-source-worker",),),
}

_CONFIRMED_CLEAN_RUNS: dict[str, float] = {}
_RETRY_AFTER_BY_RUN: dict[str, float] = {}
_BACKGROUND_CLOSE_TASKS: set[asyncio.Task[Any]] = set()
_OBSERVED_POD_UIDS: ContextVar[dict[str, str] | None] = ContextVar("observed_pod_uids", default=None)
_monotonic_now: Callable[[], float] = time.monotonic


@dataclass(frozen=True)
class FailedWorkerArqDeps:
    """Injected identity, proof, ownership, and Redis factories for failed-worker cleanup."""

    resolve_identity: Callable[[dict[str, Any]], tuple[str, str, dict[str, Any], str, str]]
    resolve_canonical_identity: Callable[[dict[str, Any]], tuple[str, str, str, str]]
    is_job_owned: Callable[..., bool]
    resolve_worker_proof: Callable[[dict[str, Any], str, float], Awaitable[dict[str, Any]]]
    create_pool_fn: Callable[..., Any]
    build_redis_settings_fn: Callable[[], Any]
    job_serializer: Any
    job_deserializer: Any


@dataclass(frozen=True)
class _FailedJobTarget:
    run_id: str
    importer: str
    adapter_by_field: dict[str, Any]
    queue: str
    job_id: str


def reset_cleanup_recovery_cache() -> None:
    """Clear bounded in-process cleanup recovery tracking (for tests)."""
    _CONFIRMED_CLEAN_RUNS.clear()
    _RETRY_AFTER_BY_RUN.clear()


def _bounded_cache_put(cache_by_run: dict[str, float], run_id: str, stamp: float) -> None:
    cache_by_run[run_id] = stamp
    while len(cache_by_run) > _RECOVERY_CACHE_LIMIT:
        oldest_run_id = next(iter(cache_by_run))
        cache_by_run.pop(oldest_run_id, None)


def _record_cleanup_state(run_id: str, outcome_by_field: dict[str, Any], *, now_monotonic: float) -> None:
    if not run_id:
        return
    reason = outcome_by_field.get("reason")
    if outcome_by_field.get("redis") is True and reason in _TERMINAL_CLEAN_REASONS:
        _bounded_cache_put(_CONFIRMED_CLEAN_RUNS, run_id, now_monotonic)
        _RETRY_AFTER_BY_RUN.pop(run_id, None)
        return
    cooldown_seconds = (
        _UNPROVEN_LOCK_COOLDOWN_SECONDS if reason == "in_progress_lock_owner_unproven" else _RECOVERY_COOLDOWN_SECONDS
    )
    _bounded_cache_put(_RETRY_AFTER_BY_RUN, run_id, now_monotonic + cooldown_seconds)


def _parse_utc_timestamp(raw_timestamp: Any) -> dt.datetime | None:
    if isinstance(raw_timestamp, dt.datetime):
        parsed = raw_timestamp
    elif isinstance(raw_timestamp, str) and raw_timestamp.strip():
        try:
            parsed = dt.datetime.fromisoformat(raw_timestamp.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=dt.UTC)
    return parsed.astimezone(dt.UTC)


def should_retry_failed_cleanup(
    terminal_run_by_field: dict[str, Any],
    *,
    now_utc: dt.datetime,
    now_monotonic: float | None = None,
) -> bool:
    """Return whether a recently failed worker run is eligible for bounded cleanup recovery."""
    run_id = str(terminal_run_by_field.get("run_id") or "").strip()
    raw_error = terminal_run_by_field.get("error")
    error_by_field = raw_error if isinstance(raw_error, dict) else {}
    if not run_id or terminal_run_by_field.get("status") != "failed":
        return False
    if error_by_field.get("code") != "worker_job_failed":
        return False
    if run_id in _CONFIRMED_CLEAN_RUNS:
        return False
    monotonic_now = _monotonic_now() if now_monotonic is None else now_monotonic
    if monotonic_now < _RETRY_AFTER_BY_RUN.get(run_id, 0.0):
        return False
    finished_at = _parse_utc_timestamp(terminal_run_by_field.get("finished_at"))
    if finished_at is None:
        return False
    utc_now = now_utc.replace(tzinfo=dt.UTC) if now_utc.tzinfo is None else now_utc.astimezone(dt.UTC)
    age_seconds = (utc_now - finished_at).total_seconds()
    return -300.0 <= age_seconds <= _RECOVERY_WINDOW_SECONDS


def is_kubernetes_cleanup_available() -> bool:
    """Return whether Kubernetes worker inspection is active in this process."""
    from api import control_workers as workers

    return workers._launcher_mode() == "kubernetes" and workers._is_kubernetes_configured()


def _container_command_tokens(container: dict[str, Any]) -> list[str] | None:
    command = container.get("command")
    args = container.get("args")
    if command is not None and not isinstance(command, list):
        return None
    if args is not None and not isinstance(args, list):
        return None
    raw_tokens = [*(command or []), *(args or [])]
    if not raw_tokens or any(not isinstance(token, str) for token in raw_tokens):
        return None
    return raw_tokens


def is_reconcilable_worker_run_status(run_by_field: dict[str, Any]) -> bool:
    """Return whether a control run status is eligible for terminal worker-failure sync."""
    status = run_by_field.get("status")
    if status in {"starting", "running", "finalizing"}:
        return True
    if status != "queued" or run_by_field.get("importer") != "entity-address-unified":
        return False
    raw_metrics = run_by_field.get("metrics")
    return isinstance(raw_metrics, dict) and bool(str(raw_metrics.get("job_id") or "").strip())


def _is_valid_worker_python_token(token: str, configured_python: str) -> bool:
    normalized = token.strip()
    if not normalized:
        return False
    if configured_python and normalized == configured_python:
        return True
    return _PYTHON_EXECUTABLE_RE.fullmatch(os.path.basename(normalized)) is not None


def _has_exact_literal_env(container: dict[str, Any], name: str, expected_value: str) -> bool:
    if not expected_value:
        return False
    env_entries = container.get("env")
    if not isinstance(env_entries, list):
        return False
    matching_entries = [entry for entry in env_entries if isinstance(entry, dict) and entry.get("name") == name]
    if len(matching_entries) != 1 or matching_entries[0].get("valueFrom") is not None:
        return False
    raw_value = matching_entries[0].get("value")
    return isinstance(raw_value, str) and raw_value.strip() == expected_value


def _pod_primary_container(k8s_pod: dict[str, Any]) -> dict[str, Any] | None:
    raw_pod_spec = k8s_pod.get("spec")
    pod_spec_dict = raw_pod_spec if isinstance(raw_pod_spec, dict) else {}
    containers = pod_spec_dict.get("containers")
    if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
        return None
    return containers[0]


def _is_legacy_burst_container(
    container: dict[str, Any],
    *,
    expected_worker_class: str,
    configured_python: str,
) -> bool:
    tokens = _container_command_tokens(container)
    if tokens is None or len(tokens) != 5:
        return False
    if not _is_valid_worker_python_token(tokens[0], configured_python) or os.path.basename(tokens[1]) != "main.py":
        return False
    if tokens[2] != "worker" or tokens[3] != expected_worker_class or tokens[4] != "--burst":
        return False
    env_entries = container.get("env")
    if env_entries is None:
        return True
    if not isinstance(env_entries, list):
        return False
    return not any(
        isinstance(entry, dict) and entry.get("name") in {"HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "HLTHPRT_WORKER_POD_UID"}
        for entry in env_entries
    )


def _is_fixed_source_worker_container(
    container: dict[str, Any],
    *,
    expected_worker_class: str,
    target_job_id: str,
    run_id: str,
) -> bool:
    allowed_commands = _SOURCE_WORKER_COMMANDS_BY_CLASS.get(expected_worker_class)
    tokens = _container_command_tokens(container)
    if not allowed_commands or tokens is None or tuple(tokens) not in allowed_commands:
        return False
    return _has_exact_literal_env(
        container, "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", target_job_id
    ) and _has_exact_literal_env(container, "HLTHPRT_CONTROL_RUN_ID", run_id)


def _is_untargeted_worker_once_container(
    container: dict[str, Any],
    *,
    expected_worker_class: str,
    run_id: str,
    configured_python: str,
) -> bool:
    tokens = _container_command_tokens(container)
    if tokens is None or len(tokens) != 4:
        return False
    if not _is_valid_worker_python_token(tokens[0], configured_python) or os.path.basename(tokens[1]) != "main.py":
        return False
    if tokens[2] != "worker-once" or tokens[3].strip() != expected_worker_class:
        return False
    env_entries = container.get("env")
    if not isinstance(env_entries, list):
        return False
    if any(
        isinstance(entry, dict) and entry.get("name") == "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID" for entry in env_entries
    ):
        return False
    return _has_exact_literal_env(container, "HLTHPRT_CONTROL_RUN_ID", run_id)


def is_legacy_burst_worker_job(k8s_job: dict[str, Any], *, expected_worker_class: str, run_id: str) -> bool:
    """Return whether a Job is an explicit legacy --burst worker for the exact class and run_id."""
    from api import control_workers as workers

    container = workers._job_primary_container(k8s_job)
    if container is None or not run_id:
        return False
    return _is_legacy_burst_container(
        container,
        expected_worker_class=expected_worker_class,
        configured_python=workers._worker_python(),
    ) and _has_exact_literal_env(container, "HLTHPRT_CONTROL_RUN_ID", run_id)


def _has_container_pod_uid_env(container: dict[str, Any]) -> bool:
    env_entries = container.get("env")
    if not isinstance(env_entries, list):
        return False
    pod_uid_entries = [
        entry for entry in env_entries if isinstance(entry, dict) and entry.get("name") == "HLTHPRT_WORKER_POD_UID"
    ]
    if len(pod_uid_entries) != 1:
        return False
    value_from = pod_uid_entries[0].get("valueFrom")
    field_ref = value_from.get("fieldRef") if isinstance(value_from, dict) else None
    return isinstance(field_ref, dict) and field_ref.get("fieldPath") == "metadata.uid"


def is_eau_pod_matching(k8s_pod: dict[str, Any], *, target_job_id: str, run_id: str) -> bool:
    """Return whether a Pod is a targeted Pod-UID EntityAddressUnified worker for the exact run."""
    container = _pod_primary_container(k8s_pod)
    if container is None or not target_job_id or not run_id:
        return False
    return (
        _pod_worker_once_target(k8s_pod, expected_worker_class="process.EntityAddressUnified") == target_job_id
        and _has_exact_literal_env(container, "HLTHPRT_CONTROL_RUN_ID", run_id)
        and _has_container_pod_uid_env(container)
    )


def is_eau_pod_set_matching(
    run_jobs: list[dict[str, Any]],
    run_pods: list[dict[str, Any]],
    *,
    target_job_id: str,
    run_id: str,
) -> bool:
    """Validate that listed EAU Pods match the exact mode and identity of their listed EAU Jobs."""
    if not run_jobs or not run_id:
        return False
    if all(
        is_legacy_burst_worker_job(k8s_job, expected_worker_class="process.EntityAddressUnified", run_id=run_id)
        for k8s_job in run_jobs
    ):
        return all(
            _is_legacy_burst_worker_pod(k8s_pod, expected_worker_class="process.EntityAddressUnified", run_id=run_id)
            for k8s_pod in run_pods
        )
    return all(is_eau_pod_matching(k8s_pod, target_job_id=target_job_id, run_id=run_id) for k8s_pod in run_pods)


def _is_legacy_burst_worker_pod(k8s_pod: dict[str, Any], *, expected_worker_class: str, run_id: str) -> bool:
    from api import control_workers as workers

    container = _pod_primary_container(k8s_pod)
    if container is None or not run_id:
        return False
    return _is_legacy_burst_container(
        container,
        expected_worker_class=expected_worker_class,
        configured_python=workers._worker_python(),
    ) and _has_exact_literal_env(container, "HLTHPRT_CONTROL_RUN_ID", run_id)


@contextmanager
def capture_durable_pod_uids():
    """Capture durable worker_pod_uid values observed during one request-scoped read."""
    observed_by_run: dict[str, str] = {}
    token = _OBSERVED_POD_UIDS.set(observed_by_run)
    try:
        yield observed_by_run
    finally:
        _OBSERVED_POD_UIDS.reset(token)


def record_observed_pod_uid(run_id: str, durable_progress_by_field: Any) -> None:
    """Record or clear a run's durable worker_pod_uid when an enclosing cancel read requested it."""
    observed_by_run = _OBSERVED_POD_UIDS.get()
    if observed_by_run is None or not run_id:
        return
    pod_uid = durable_progress_by_field.get("worker_pod_uid") if isinstance(durable_progress_by_field, dict) else None
    if type(pod_uid) is str and pod_uid and pod_uid == pod_uid.strip():
        observed_by_run[run_id] = pod_uid
    else:
        observed_by_run.pop(run_id, None)


def record_observed_run_pod_uid(run_id: str, durable_run: Any) -> None:
    """Refresh captured worker_pod_uid from a freshly re-read durable control run."""
    raw_progress = (
        durable_run.get("progress") if isinstance(durable_run, dict) else getattr(durable_run, "progress", None)
    )
    record_observed_pod_uid(run_id, raw_progress)


def progress_with_preserved_pod_uid(
    current_progress_by_field: Any,
    durable_pod_uid: str | None,
) -> dict[str, Any]:
    """Attach a captured durable worker_pod_uid to a progress mapping copy for persistence."""
    progress_by_field = dict(current_progress_by_field) if isinstance(current_progress_by_field, dict) else {}
    if durable_pod_uid and "worker_pod_uid" not in progress_by_field:
        progress_by_field["worker_pod_uid"] = durable_pod_uid
    return progress_by_field


def scrub_public_progress(progress_by_field: Any) -> Any:
    """Return a shallow copy of progress without internal pod-ownership metadata."""
    if not isinstance(progress_by_field, dict) or "worker_pod_uid" not in progress_by_field:
        return progress_by_field
    return {key: value for key, value in progress_by_field.items() if key != "worker_pod_uid"}


def scrub_public_run(run_by_field: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of a run payload without internal pod-ownership metadata."""
    raw_progress = run_by_field.get("progress")
    if not isinstance(raw_progress, dict) or "worker_pod_uid" not in raw_progress:
        return run_by_field
    return {**run_by_field, "progress": scrub_public_progress(raw_progress)}


def scrub_public_worker_item(worker_entry_by_field: dict[str, Any]) -> dict[str, Any]:
    """Return a worker-status entry without internal reconciliation ownership metadata."""
    return {key: value for key, value in worker_entry_by_field.items() if key not in _INTERNAL_WORKER_STATE_FIELDS}


def scrub_public_worker_status(worker_status_by_field: dict[str, Any]) -> dict[str, Any]:
    """Return a worker-status payload without internal reconciliation ownership metadata."""
    raw_entries = worker_status_by_field.get("items")
    if not isinstance(raw_entries, list):
        return dict(worker_status_by_field)
    return {
        **worker_status_by_field,
        "items": [scrub_public_worker_item(entry) if isinstance(entry, dict) else entry for entry in raw_entries],
    }


def _container_worker_once_target(containers: Any, *, expected_worker_class: str | None = None) -> str | None:
    from api import control_workers as workers

    if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
        return None
    container = containers[0]
    tokens = _container_command_tokens(container)
    if tokens is None or len(tokens) != 4 or "--burst" in tokens:
        return None
    if (
        not _is_valid_worker_python_token(tokens[0], workers._worker_python())
        or os.path.basename(tokens[1]) != "main.py"
    ):
        return None
    if tokens[2] != "worker-once":
        return None
    candidate_class = tokens[3].strip()
    if not candidate_class or candidate_class.startswith("-"):
        return None
    if expected_worker_class is not None and candidate_class != expected_worker_class:
        return None
    env_entries = container.get("env")
    if not isinstance(env_entries, list):
        return None
    target_entries = [
        entry
        for entry in env_entries
        if isinstance(entry, dict) and entry.get("name") == "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"
    ]
    if len(target_entries) != 1 or target_entries[0].get("valueFrom") is not None:
        return None
    raw_value = target_entries[0].get("value")
    return raw_value.strip() if isinstance(raw_value, str) and raw_value.strip() else None


def job_worker_once_target(k8s_job: dict[str, Any], *, expected_worker_class: str | None = None) -> str | None:
    """Return the exact targeted job_id for a worker-once Kubernetes Job, else None."""
    raw_spec = k8s_job.get("spec")
    spec_dict = raw_spec if isinstance(raw_spec, dict) else {}
    raw_template = spec_dict.get("template")
    template_dict = raw_template if isinstance(raw_template, dict) else {}
    raw_pod_spec = template_dict.get("spec")
    pod_spec_dict = raw_pod_spec if isinstance(raw_pod_spec, dict) else {}
    return _container_worker_once_target(pod_spec_dict.get("containers"), expected_worker_class=expected_worker_class)


def _pod_worker_once_target(k8s_pod: dict[str, Any], *, expected_worker_class: str | None = None) -> str | None:
    raw_pod_spec = k8s_pod.get("spec")
    pod_spec_dict = raw_pod_spec if isinstance(raw_pod_spec, dict) else {}
    return _container_worker_once_target(pod_spec_dict.get("containers"), expected_worker_class=expected_worker_class)


def _pod_uid(k8s_pod: dict[str, Any]) -> str | None:
    raw_meta = k8s_pod.get("metadata")
    meta_dict = raw_meta if isinstance(raw_meta, dict) else {}
    uid = meta_dict.get("uid")
    return uid.strip() if isinstance(uid, str) and uid.strip() else None


def _parse_pod_uid_lock_owner(raw_lock_value: Any) -> str | None:
    if isinstance(raw_lock_value, bytes):
        try:
            lock_text = raw_lock_value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    elif isinstance(raw_lock_value, str):
        lock_text = raw_lock_value
    else:
        return None
    if not lock_text.startswith(_POD_UID_LOCK_PREFIX):
        return None
    owner_uid = lock_text[len(_POD_UID_LOCK_PREFIX) :].strip()
    return owner_uid or None


def _is_terminal_pod(k8s_pod: dict[str, Any]) -> bool:
    status_dict = k8s_pod.get("status")
    return isinstance(status_dict, dict) and status_dict.get("phase") in {"Succeeded", "Failed"}


def _unproven_worker_proof(reason: str) -> dict[str, Any]:
    return {
        "enabled": False,
        "stopped": False,
        "failed_terminal": False,
        "job_count": 0,
        "pod_count": 0,
        "class_isolated": False,
        "can_delete_in_progress_lock": False,
        "dead_pod_uids": [],
        "reason": reason,
    }


def _bounded_k8s_records(workers_mod: Any, path: str, deadline: float) -> list[dict[str, Any]]:
    remaining_seconds = deadline - _monotonic_now()
    if remaining_seconds <= 0.0:
        raise TimeoutError("Kubernetes cleanup proof deadline exceeded")
    response = workers_mod._kubernetes_request("GET", path, timeout_seconds=remaining_seconds)
    raw_entries = response.get("items") if isinstance(response, dict) else None
    if not isinstance(raw_entries, list) or any(not isinstance(entry, dict) for entry in raw_entries):
        raise RuntimeError("exact worker inventory is unavailable")
    return raw_entries


@dataclass(frozen=True)
class _PreTerminalizationCheck:
    allowed_pod_uids: set[str]
    should_reap_unclaimed: bool
    requires_k8s_proof: bool
    timeout_seconds: float


def _dead_pod_uids_for_lock_proof(
    workers_mod: Any,
    run_jobs: list[dict[str, Any]],
    run_pods: list[dict[str, Any]],
    expected_owner_pod_uid: str | None,
) -> list[str]:
    dead_pod_uids = [uid for k8s_pod in run_pods if (uid := _pod_uid(k8s_pod)) is not None]
    if dead_pod_uids:
        return dead_pod_uids
    if (
        not run_pods
        and expected_owner_pod_uid
        and all(workers_mod._has_pod_uid_downward_env(k8s_job) for k8s_job in run_jobs)
    ):
        return [expected_owner_pod_uid]
    return []


def _is_source_inventory_matching(
    workers_mod: Any,
    spec: Any,
    run_jobs: list[dict[str, Any]],
    run_pods: list[dict[str, Any]],
    target_job_id: str,
    run_id: str,
) -> bool:
    job_containers = [workers_mod._job_primary_container(k8s_job) for k8s_job in run_jobs]
    pod_containers = [_pod_primary_container(k8s_pod) for k8s_pod in run_pods]
    all_containers = [*job_containers, *pod_containers]
    if any(container is None for container in all_containers):
        return False
    non_null_containers = [container for container in all_containers if container is not None]
    if all(
        _is_fixed_source_worker_container(
            container, expected_worker_class=spec.worker_class, target_job_id=target_job_id, run_id=run_id
        )
        for container in non_null_containers
    ):
        return True
    configured_python = workers_mod._worker_python()
    return all(
        _is_untargeted_worker_once_container(
            container,
            expected_worker_class=spec.worker_class,
            run_id=run_id,
            configured_python=configured_python,
        )
        for container in non_null_containers
    )


def _is_cleanup_run_inventory_matching(
    workers_mod: Any,
    spec: Any,
    worker_request_by_field: dict[str, Any],
    run_jobs: list[dict[str, Any]],
    run_pods: list[dict[str, Any]],
    target_job_id: str,
) -> bool:
    """Validate that listed Jobs and Pods belong to the exact single-job worker and run."""
    if not workers_mod._uses_single_job_worker(spec):
        return True
    if not target_job_id:
        return False
    run_id = str(worker_request_by_field.get("run_id") or "").strip()
    is_eau = spec.worker_class == "process.EntityAddressUnified"
    if is_eau and not all(
        workers_mod._has_required_job_selector_labels(k8s_job, spec, worker_request_by_field) for k8s_job in run_jobs
    ):
        return False
    all_worker_once = all(
        job_worker_once_target(k8s_job, expected_worker_class=spec.worker_class) == target_job_id
        and (
            not is_eau
            or (
                workers_mod._has_pod_uid_downward_env(k8s_job)
                and workers_mod._is_control_run_id_env_matching(k8s_job, run_id)
            )
        )
        for k8s_job in run_jobs
    ) and all(
        (
            is_eau_pod_matching(k8s_pod, target_job_id=target_job_id, run_id=run_id)
            if is_eau
            else _pod_worker_once_target(k8s_pod, expected_worker_class=spec.worker_class) == target_job_id
        )
        for k8s_pod in run_pods
    )
    if all_worker_once:
        return True
    all_legacy_burst = all(
        is_legacy_burst_worker_job(k8s_job, expected_worker_class=spec.worker_class, run_id=run_id)
        for k8s_job in run_jobs
    ) and all(
        _is_legacy_burst_worker_pod(k8s_pod, expected_worker_class=spec.worker_class, run_id=run_id)
        for k8s_pod in run_pods
    )
    if all_legacy_burst or is_eau:
        return all_legacy_burst
    return _is_source_inventory_matching(workers_mod, spec, run_jobs, run_pods, target_job_id, run_id)


def _single_job_isolation_proof(
    workers_mod: Any,
    spec: Any,
    namespace: str,
    run_jobs: list[dict[str, Any]],
    run_pods: list[dict[str, Any]],
    target_job_id: str,
    deadline: float,
    expected_owner_pod_uid: str | None = None,
) -> tuple[bool, bool, list[str]]:
    if not target_job_id or not workers_mod._uses_single_job_worker(spec):
        return False, False, []
    queue_owners = [worker_spec for worker_spec in workers_mod._WORKERS if worker_spec.queue == spec.queue]
    if len(queue_owners) != 1:
        return False, False, []
    if not all(
        job_worker_once_target(k8s_job, expected_worker_class=spec.worker_class) == target_job_id
        for k8s_job in run_jobs
    ):
        return False, False, []
    if not all(
        _pod_worker_once_target(k8s_pod, expected_worker_class=spec.worker_class) == target_job_id
        for k8s_pod in run_pods
    ):
        return False, False, []
    class_query = urllib.parse.urlencode({"labelSelector": workers_mod._kubernetes_label_selector(spec, {})})
    class_jobs = _bounded_k8s_records(
        workers_mod, f"/apis/batch/v1/namespaces/{namespace}/jobs?{class_query}", deadline
    )
    class_pods = _bounded_k8s_records(workers_mod, f"/api/v1/namespaces/{namespace}/pods?{class_query}", deadline)
    for k8s_job in class_jobs:
        if workers_mod._is_terminal_worker_job(k8s_job):
            continue
        active_target = job_worker_once_target(k8s_job, expected_worker_class=spec.worker_class)
        if not active_target or active_target == target_job_id:
            return False, False, []
    for k8s_pod in class_pods:
        if _is_terminal_pod(k8s_pod):
            continue
        active_target = _pod_worker_once_target(k8s_pod, expected_worker_class=spec.worker_class)
        if not active_target or active_target == target_job_id:
            return False, False, []
    dead_pod_uids = _dead_pod_uids_for_lock_proof(workers_mod, run_jobs, run_pods, expected_owner_pod_uid)
    return True, bool(dead_pod_uids), dead_pod_uids


def failed_worker_cleanup_proof(
    worker_request_by_field: dict[str, Any],
    *,
    target_job_id: str,
    timeout_seconds: float = _DEFAULT_PROOF_TIMEOUT_SECONDS,
    expected_owner_pod_uid: str | None = None,
) -> dict[str, Any]:
    """Collect affirmative Kubernetes terminal-failure and lock-ownership proof within one deadline."""
    from api import control_workers as workers

    try:
        deadline = _monotonic_now() + max(float(timeout_seconds), 0.05)
        spec = workers._exact_worker_spec(worker_request_by_field)
        if workers._launcher_mode() != "kubernetes" or not workers._is_kubernetes_configured():
            return _unproven_worker_proof("kubernetes_unavailable")
        namespace = workers._kubernetes_namespace()
        run_query = urllib.parse.urlencode(
            {"labelSelector": workers._kubernetes_label_selector(spec, worker_request_by_field)}
        )
        run_jobs = _bounded_k8s_records(workers, f"/apis/batch/v1/namespaces/{namespace}/jobs?{run_query}", deadline)
        run_pods = _bounded_k8s_records(workers, f"/api/v1/namespaces/{namespace}/pods?{run_query}", deadline)
        if not run_jobs or not _is_cleanup_run_inventory_matching(
            workers, spec, worker_request_by_field, run_jobs, run_pods, target_job_id
        ):
            return _unproven_worker_proof("job_target_mismatch" if run_jobs else "job_missing")
        is_stopped = all(workers._is_terminal_worker_job(k8s_job) for k8s_job in run_jobs) and all(
            _is_terminal_pod(k8s_pod) for k8s_pod in run_pods
        )
        is_failed_terminal = is_stopped and all(workers._is_failed_terminal_worker_job(k8s_job) for k8s_job in run_jobs)
        is_class_isolated, can_delete_lock, dead_pod_uids = (
            _single_job_isolation_proof(
                workers,
                spec,
                namespace,
                run_jobs,
                run_pods,
                target_job_id,
                deadline,
                expected_owner_pod_uid=expected_owner_pod_uid,
            )
            if is_failed_terminal
            else (False, False, [])
        )
        if _monotonic_now() >= deadline:
            return _unproven_worker_proof("TimeoutError")
        return {
            "enabled": True,
            "stopped": is_stopped,
            "failed_terminal": is_failed_terminal,
            "job_count": len(run_jobs),
            "pod_count": len(run_pods),
            "class_isolated": is_class_isolated,
            "can_delete_in_progress_lock": can_delete_lock,
            "dead_pod_uids": dead_pod_uids,
        }
    except Exception as exc:
        logger.warning("Failed-worker Kubernetes cleanup proof unavailable error=%s", type(exc).__name__)
        return _unproven_worker_proof(type(exc).__name__)


async def _close_pool_quietly(redis_pool: Any) -> None:
    try:
        aclose = getattr(redis_pool, "aclose", None)
        if callable(aclose):
            maybe_coro = aclose(close_connection_pool=True)
            if inspect.isawaitable(maybe_coro):
                await maybe_coro
    except Exception:
        logger.debug("Background ARQ Redis pool close failed", exc_info=True)


async def close_redis_pool(
    redis_pool: Any,
    *,
    timeout_seconds: float = _DEFAULT_CLOSE_TIMEOUT_SECONDS,
) -> None:
    """Close a real ARQ Redis pool safely within the remaining timeout budget."""
    if redis_pool is None:
        return
    aclose = getattr(redis_pool, "aclose", None)
    if not callable(aclose):
        return
    if timeout_seconds <= 0.0:
        close_task = asyncio.create_task(_close_pool_quietly(redis_pool))
        _BACKGROUND_CLOSE_TASKS.add(close_task)
        close_task.add_done_callback(_BACKGROUND_CLOSE_TASKS.discard)
        return
    try:
        maybe_coro = aclose(close_connection_pool=True)
        if inspect.isawaitable(maybe_coro):
            async with asyncio.timeout(timeout_seconds):
                await maybe_coro
    except Exception:
        logger.warning("ARQ Redis pool close failed", exc_info=True)


def _is_worker_status_eligible(
    worker_status_by_field: dict[str, Any],
    failed_entry_by_field: dict[str, Any],
    *,
    expected_queue: str,
    has_cms_attempt: bool,
) -> bool:
    if has_cms_attempt or not isinstance(failed_entry_by_field, dict) or not isinstance(worker_status_by_field, dict):
        return False
    failed_queue = str(failed_entry_by_field.get("queue") or "").strip()
    if not failed_queue or failed_queue != expected_queue:
        return False
    raw_entries = worker_status_by_field.get("items")
    if not isinstance(raw_entries, list) or not raw_entries:
        return False
    for entry in raw_entries:
        if not isinstance(entry, dict):
            return False
        if entry.get("running") is not False:
            return False
        active_jobs = entry.get("active_jobs")
        if type(active_jobs) is not int or active_jobs != 0:
            return False
    return True


def _is_worker_proof_eligible(worker_proof_by_field: dict[str, Any]) -> bool:
    if not isinstance(worker_proof_by_field, dict):
        return False
    job_count = worker_proof_by_field.get("job_count")
    dead_pod_uids = worker_proof_by_field.get("dead_pod_uids")
    has_valid_isolation = (
        "class_isolated" not in worker_proof_by_field or type(worker_proof_by_field.get("class_isolated")) is bool
    )
    return (
        worker_proof_by_field.get("enabled") is True
        and worker_proof_by_field.get("stopped") is True
        and worker_proof_by_field.get("failed_terminal") is True
        and type(job_count) is int
        and job_count >= 1
        and has_valid_isolation
        and type(worker_proof_by_field.get("can_delete_in_progress_lock")) is bool
        and isinstance(dead_pod_uids, list)
        and all(isinstance(uid, str) and bool(uid.strip()) for uid in dead_pod_uids)
    )


def _fast_fail_redis_settings(build_redis_settings_fn: Callable[[], Any]) -> Any:
    settings = build_redis_settings_fn()
    settings.conn_retries = 0
    current_timeout = getattr(settings, "conn_timeout", _DEFAULT_CLOSE_TIMEOUT_SECONDS)
    settings.conn_timeout = min(max(int(current_timeout or _DEFAULT_CLOSE_TIMEOUT_SECONDS), 1), 2)
    return settings


def _is_canonical_expired_identity(
    terminal_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    deps: FailedWorkerArqDeps,
) -> bool:
    try:
        _run_id, _importer, canonical_queue, canonical_job_id = deps.resolve_canonical_identity(terminal_run_by_field)
    except Exception:
        return False
    if (job_target.queue, job_target.job_id) != (canonical_queue, canonical_job_id):
        return False
    raw_metrics = terminal_run_by_field.get("metrics")
    metrics_by_name = raw_metrics if isinstance(raw_metrics, dict) else {}
    persisted_queue = str(metrics_by_name.get("queue") or "").strip()
    return not persisted_queue or persisted_queue == job_target.queue


def _watched_ownership_refusal(
    raw_job_bytes: bytes | None,
    terminal_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    deps: FailedWorkerArqDeps,
) -> dict[str, Any] | None:
    queue, job_id = job_target.queue, job_target.job_id
    if raw_job_bytes is None:
        if not _is_canonical_expired_identity(terminal_run_by_field, job_target, deps):
            return {"redis": True, "queue": queue, "job_id": job_id, "removed": False, "reason": "identity_unavailable"}
        return None
    if not deps.is_job_owned(
        raw_job_bytes,
        adapter=job_target.adapter_by_field,
        run_id=job_target.run_id,
        importer=job_target.importer,
    ):
        return {"redis": True, "queue": queue, "job_id": job_id, "removed": False, "reason": "identity_mismatch"}
    return None


async def _proof_refusal_under_watch(
    terminal_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    deps: FailedWorkerArqDeps,
    *,
    lock_owner_uid: str | None,
    proof_deadline: float,
    require_class_isolation: bool = False,
) -> dict[str, Any] | None:
    queue, job_id = job_target.queue, job_target.job_id
    remaining_seconds = proof_deadline - _monotonic_now()
    if remaining_seconds <= 0.05:
        return {"redis": False, "queue": queue, "job_id": job_id, "removed": False, "reason": "TimeoutError"}
    async with asyncio.timeout(remaining_seconds):
        worker_proof_by_field = await deps.resolve_worker_proof(terminal_run_by_field, job_id, remaining_seconds)
    if _monotonic_now() >= proof_deadline:
        return {"redis": False, "queue": queue, "job_id": job_id, "removed": False, "reason": "TimeoutError"}
    if not _is_worker_proof_eligible(worker_proof_by_field):
        return {
            "redis": False,
            "queue": queue,
            "job_id": job_id,
            "removed": False,
            "skipped": True,
            "reason": "worker_state_not_eligible",
        }
    is_class_isolated = bool(
        worker_proof_by_field.get("class_isolated", worker_proof_by_field["can_delete_in_progress_lock"])
    )
    if require_class_isolation and not is_class_isolated:
        return {
            "redis": True,
            "queue": queue,
            "job_id": job_id,
            "removed": False,
            "reason": "worker_class_not_isolated",
        }
    if lock_owner_uid is not None:
        if not bool(worker_proof_by_field["can_delete_in_progress_lock"]):
            return {
                "redis": True,
                "queue": queue,
                "job_id": job_id,
                "removed": False,
                "reason": "in_progress_lock_owner_unproven",
            }
        if lock_owner_uid not in worker_proof_by_field["dead_pod_uids"]:
            return {
                "redis": True,
                "queue": queue,
                "job_id": job_id,
                "removed": False,
                "reason": "in_progress_lock_owner_mismatch",
            }
    return None


async def _execute_failed_worker_cleanup(
    pipe: Any,
    terminal_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    deps: FailedWorkerArqDeps,
    *,
    proof_deadline: float,
) -> dict[str, Any]:
    queue, job_id = job_target.queue, job_target.job_id
    job_key, retry_key = f"arq:job:{job_id}", f"arq:retry:{job_id}"
    in_progress_key, result_key = f"arq:in-progress:{job_id}", f"arq:result:{job_id}"
    await pipe.watch(job_key, retry_key, in_progress_key, result_key)
    if bool(await pipe.exists(result_key)):
        return {"redis": True, "queue": queue, "job_id": job_id, "removed": False, "reason": "result_present"}
    raw_lock_bytes = await pipe.get(in_progress_key)
    has_in_progress = raw_lock_bytes is not None
    lock_owner_uid = _parse_pod_uid_lock_owner(raw_lock_bytes) if has_in_progress else None
    if has_in_progress and lock_owner_uid is None:
        return {
            "redis": True,
            "queue": queue,
            "job_id": job_id,
            "removed": False,
            "reason": "in_progress_lock_owner_unproven",
        }
    raw_job_bytes = await pipe.get(job_key)
    is_payload_absent = raw_job_bytes is None
    if refusal := _watched_ownership_refusal(raw_job_bytes, terminal_run_by_field, job_target, deps):
        return refusal
    has_queue_member = (await pipe.zscore(queue, job_id)) is not None
    has_retry_key = bool(await pipe.exists(retry_key))
    if not (has_queue_member or not is_payload_absent or has_retry_key or has_in_progress):
        return {"redis": True, "queue": queue, "job_id": job_id, "removed": False, "deleted_keys": 0}
    if proof_refusal := await _proof_refusal_under_watch(
        terminal_run_by_field, job_target, deps, lock_owner_uid=lock_owner_uid, proof_deadline=proof_deadline
    ):
        return proof_refusal
    removable_keys = ([job_key] if not is_payload_absent else []) + [retry_key]
    if has_in_progress:
        removable_keys.append(in_progress_key)
    pipe.multi()
    pipe.zrem(queue, job_id)
    pipe.delete(*removable_keys)
    removed_count, deleted_count = await pipe.execute()
    outcome_by_field: dict[str, Any] = {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": int(removed_count or 0) > 0,
        "deleted_keys": int(deleted_count or 0),
    }
    if is_payload_absent:
        outcome_by_field["payload_absent"] = True
    return outcome_by_field


def _log_cleanup_outcome(job_target: _FailedJobTarget, outcome_by_field: dict[str, Any]) -> None:
    if outcome_by_field.get("removed") or int(outcome_by_field.get("deleted_keys") or 0) > 0:
        logger.info(
            "Removed failed-worker ARQ state run_id=%s queue=%s job_id=%s removed=%s deleted_keys=%s",
            job_target.run_id,
            job_target.queue,
            job_target.job_id,
            outcome_by_field.get("removed"),
            outcome_by_field.get("deleted_keys"),
        )
    elif outcome_by_field.get("reason"):
        logger.warning(
            "Skipped failed-worker ARQ cleanup run_id=%s queue=%s job_id=%s reason=%s",
            job_target.run_id,
            job_target.queue,
            job_target.job_id,
            outcome_by_field.get("reason"),
        )
    else:
        logger.debug(
            "No failed-worker ARQ residue found run_id=%s queue=%s job_id=%s",
            job_target.run_id,
            job_target.queue,
            job_target.job_id,
        )


async def _run_cleanup_session(
    terminal_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    deps: FailedWorkerArqDeps,
    *,
    timeout_seconds: float,
) -> dict[str, Any]:
    queue, job_id = job_target.queue, job_target.job_id
    redis_pool: Any = None
    session_deadline = _monotonic_now() + max(float(timeout_seconds), 0.05)
    proof_deadline = min(session_deadline, _monotonic_now() + _DEFAULT_PROOF_TIMEOUT_SECONDS)
    try:
        async with asyncio.timeout(max(session_deadline - _monotonic_now(), 0.01)):
            redis_pool = await deps.create_pool_fn(
                _fast_fail_redis_settings(deps.build_redis_settings_fn),
                job_serializer=deps.job_serializer,
                job_deserializer=deps.job_deserializer,
            )
            async with redis_pool.pipeline(transaction=True) as pipe:
                outcome_by_field = await _execute_failed_worker_cleanup(
                    pipe,
                    terminal_run_by_field,
                    job_target,
                    deps,
                    proof_deadline=proof_deadline,
                )
        _log_cleanup_outcome(job_target, outcome_by_field)
        return outcome_by_field
    except WatchError:
        logger.warning(
            "Failed-worker ARQ cleanup aborted by concurrent change run_id=%s queue=%s job_id=%s",
            job_target.run_id,
            queue,
            job_id,
        )
        return {"redis": False, "queue": queue, "job_id": job_id, "removed": False, "reason": "watch_conflict"}
    except Exception as exc:
        logger.warning(
            "Failed-worker ARQ cleanup unavailable run_id=%s queue=%s job_id=%s error=%s",
            job_target.run_id,
            queue,
            job_id,
            type(exc).__name__,
        )
        return {"redis": False, "queue": queue, "job_id": job_id, "removed": False, "reason": type(exc).__name__}
    finally:
        close_budget = min(max(session_deadline - _monotonic_now(), 0.0), _DEFAULT_CLOSE_TIMEOUT_SECONDS)
        await close_redis_pool(redis_pool, timeout_seconds=close_budget)


def worker_failure_progress(cms_attempt: Any, *, worker_pod_uid: str | None = None) -> dict[str, Any]:
    """Retain original CMS or worker-pod ownership alongside generic failed-Job progress."""
    progress_dict: dict[str, Any] = {"unit": "run", "total": 1, "done": 1, "pct": 100, "message": "worker job failed"}
    if cms_attempt is not None:
        progress_dict.update(attempt_id=cms_attempt.attempt_id, attempt_started_at=cms_attempt.attempt_started_at)
    if worker_pod_uid:
        progress_dict["worker_pod_uid"] = worker_pod_uid
    return progress_dict


def worker_job_failure_error(worker_entry_by_field: dict[str, Any]) -> dict[str, Any]:
    """Build the durable worker_job_failed error payload from Kubernetes worker evidence."""
    raw_failure = worker_entry_by_field.get("failure")
    failure_by_field = raw_failure if isinstance(raw_failure, dict) else {}
    job_name = str(worker_entry_by_field.get("job_name") or "worker job")
    reason = str(failure_by_field.get("reason") or worker_entry_by_field.get("job_status") or "failed").strip()
    message = f"Kubernetes worker job {job_name} failed"
    if reason:
        message = f"{message}: {reason}"
    error_dict: dict[str, Any] = {
        "code": "worker_job_failed",
        "message": message,
        "reason": reason or "failed",
        "job_name": worker_entry_by_field.get("job_name"),
        "worker_class": worker_entry_by_field.get("worker_class"),
        "queue": worker_entry_by_field.get("queue"),
        "job_status": worker_entry_by_field.get("job_status"),
        "kubernetes_evidence": {"items": [scrub_public_worker_item(worker_entry_by_field)]},
    }
    if "exitCode" in failure_by_field:
        error_dict["exitCode"] = failure_by_field.get("exitCode")
    return error_dict


async def resolve_failed_worker_proof(
    terminal_run_by_field: dict[str, Any],
    target_job_id: str,
    timeout_seconds: float = _DEFAULT_PROOF_TIMEOUT_SECONDS,
    *,
    build_worker_request: Callable[[dict[str, Any]], dict[str, Any] | None],
) -> dict[str, Any]:
    """Run bounded Kubernetes cleanup proof lookup off the event loop."""
    worker_request_by_field = build_worker_request(terminal_run_by_field)
    if not worker_request_by_field:
        return _unproven_worker_proof("worker_request_unavailable")
    raw_progress = terminal_run_by_field.get("progress")
    expected_owner_pod_uid = (
        str(raw_progress.get("worker_pod_uid") or "").strip() if isinstance(raw_progress, dict) else ""
    ) or None
    return await asyncio.to_thread(
        failed_worker_cleanup_proof,
        worker_request_by_field,
        target_job_id=target_job_id,
        timeout_seconds=timeout_seconds,
        expected_owner_pod_uid=expected_owner_pod_uid,
    )


async def _is_watched_pre_terminalization_owned(
    pipe: Any,
    candidate_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    ownership_check: _PreTerminalizationCheck,
    deps: FailedWorkerArqDeps,
    *,
    proof_deadline: float,
) -> bool:
    """Validate ownership under WATCH and commit either reap or read-only EXEC verification."""
    job_id = job_target.job_id
    job_key, retry_key = f"arq:job:{job_id}", f"arq:retry:{job_id}"
    in_progress_key, result_key = f"arq:in-progress:{job_id}", f"arq:result:{job_id}"
    await pipe.watch(job_key, retry_key, in_progress_key, result_key)
    if bool(await pipe.exists(result_key)):
        return False
    raw_lock_bytes = await pipe.get(in_progress_key)
    lock_owner_uid = _parse_pod_uid_lock_owner(raw_lock_bytes) if raw_lock_bytes is not None else None
    if raw_lock_bytes is not None and (
        lock_owner_uid is None or lock_owner_uid not in ownership_check.allowed_pod_uids
    ):
        return False
    if ownership_check.should_reap_unclaimed:
        return await _is_unclaimed_queued_job_reaped(
            pipe,
            candidate_run_by_field,
            job_target,
            deps,
            lock_owner_uid=lock_owner_uid,
            has_in_progress=raw_lock_bytes is not None,
            proof_deadline=proof_deadline,
        )
    if ownership_check.requires_k8s_proof:
        proof_refusal = await _proof_refusal_under_watch(
            candidate_run_by_field,
            job_target,
            deps,
            lock_owner_uid=lock_owner_uid,
            proof_deadline=proof_deadline,
            require_class_isolation=True,
        )
        if proof_refusal is not None:
            return False
    pipe.multi()
    pipe.exists(result_key)
    pipe.get(in_progress_key)
    tx_result_exists, tx_raw_lock = await pipe.execute()
    return not bool(tx_result_exists) and tx_raw_lock == raw_lock_bytes


async def _is_pre_terminalization_redis_owned(
    candidate_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    ownership_check: _PreTerminalizationCheck,
    deps: FailedWorkerArqDeps,
) -> bool:
    """Confirm Redis ownership under one bounded session deadline before durable DB failure."""
    redis_pool: Any = None
    session_deadline = _monotonic_now() + max(float(ownership_check.timeout_seconds), 0.05)
    proof_deadline = min(session_deadline, _monotonic_now() + _DEFAULT_PROOF_TIMEOUT_SECONDS)
    try:
        async with asyncio.timeout(max(session_deadline - _monotonic_now(), 0.01)):
            redis_pool = await deps.create_pool_fn(
                _fast_fail_redis_settings(deps.build_redis_settings_fn),
                job_serializer=deps.job_serializer,
                job_deserializer=deps.job_deserializer,
            )
            async with redis_pool.pipeline(transaction=True) as pipe:
                return await _is_watched_pre_terminalization_owned(
                    pipe,
                    candidate_run_by_field,
                    job_target,
                    ownership_check,
                    deps,
                    proof_deadline=proof_deadline,
                )
    except Exception:
        logger.warning("Pre-terminalization Redis ownership check failed run_id=%s", job_target.run_id, exc_info=True)
        return False
    finally:
        close_budget = min(max(session_deadline - _monotonic_now(), 0.0), _DEFAULT_CLOSE_TIMEOUT_SECONDS)
        await close_redis_pool(redis_pool, timeout_seconds=close_budget)


async def _is_unclaimed_queued_job_reaped(
    pipe: Any,
    candidate_run_by_field: dict[str, Any],
    job_target: _FailedJobTarget,
    deps: FailedWorkerArqDeps,
    *,
    lock_owner_uid: str | None,
    has_in_progress: bool,
    proof_deadline: float,
) -> bool:
    """Verify isolation and atomically reap or confirm empty Redis state under WATCH."""
    queue, job_id = job_target.queue, job_target.job_id
    job_key, retry_key = f"arq:job:{job_id}", f"arq:retry:{job_id}"
    in_progress_key, result_key = f"arq:in-progress:{job_id}", f"arq:result:{job_id}"
    raw_job_bytes = await pipe.get(job_key)
    if _watched_ownership_refusal(raw_job_bytes, candidate_run_by_field, job_target, deps) is not None:
        return False
    has_queue_member = (await pipe.zscore(queue, job_id)) is not None
    has_retry_key = bool(await pipe.exists(retry_key))
    if (
        await _proof_refusal_under_watch(
            candidate_run_by_field,
            job_target,
            deps,
            lock_owner_uid=lock_owner_uid,
            proof_deadline=proof_deadline,
            require_class_isolation=True,
        )
        is not None
    ):
        return False
    if not (has_queue_member or raw_job_bytes is not None or has_retry_key or has_in_progress):
        pipe.multi()
        pipe.exists(result_key)
        pipe.get(in_progress_key)
        pipe.exists(job_key)
        pipe.exists(retry_key)
        pipe.zscore(queue, job_id)
        tx_result_exists, tx_lock_bytes, tx_job_exists, tx_retry_exists, tx_zscore = await pipe.execute()
        return (
            not bool(tx_result_exists)
            and tx_lock_bytes is None
            and not bool(tx_job_exists)
            and not bool(tx_retry_exists)
            and tx_zscore is None
        )
    removable_keys = ([job_key] if raw_job_bytes is not None else []) + [retry_key]
    if has_in_progress:
        removable_keys.append(in_progress_key)
    pipe.multi()
    pipe.zrem(queue, job_id)
    pipe.delete(*removable_keys)
    await pipe.execute()
    return True


async def _is_legacy_eau_redis_clear(job_id: str, deps: FailedWorkerArqDeps, *, timeout_seconds: float) -> bool:
    redis_pool: Any = None
    session_deadline = _monotonic_now() + max(float(timeout_seconds), 0.05)
    try:
        async with asyncio.timeout(max(session_deadline - _monotonic_now(), 0.01)):
            redis_pool = await deps.create_pool_fn(
                _fast_fail_redis_settings(deps.build_redis_settings_fn),
                job_serializer=deps.job_serializer,
                job_deserializer=deps.job_deserializer,
            )
            if bool(await redis_pool.exists(f"arq:result:{job_id}")):
                return False
            return (await redis_pool.get(f"arq:in-progress:{job_id}")) is None
    except Exception:
        logger.warning("Legacy EAU Redis ownership check failed job_id=%s", job_id, exc_info=True)
        return False
    finally:
        close_budget = min(max(session_deadline - _monotonic_now(), 0.0), _DEFAULT_CLOSE_TIMEOUT_SECONDS)
        await close_redis_pool(redis_pool, timeout_seconds=close_budget)


def _resolve_pod_uid_ownership_check(
    candidate_run_by_field: dict[str, Any],
    progress_by_field: dict[str, Any],
    dead_pod_uids: set[str],
    *,
    is_valid_zero_pod_terminal: bool,
    timeout_seconds: float,
) -> _PreTerminalizationCheck | None:
    observed_pod_uid = str(progress_by_field.get("worker_pod_uid") or "").strip()
    has_started_attempt = (
        progress_by_field.get("attempt_id") is not None
        or progress_by_field.get("attempt_started_at") is not None
        or candidate_run_by_field.get("status") in {"running", "finalizing"}
    )
    if not has_started_attempt:
        if not dead_pod_uids and not is_valid_zero_pod_terminal:
            return None
        return _PreTerminalizationCheck(
            allowed_pod_uids=set(dead_pod_uids),
            should_reap_unclaimed=True,
            requires_k8s_proof=False,
            timeout_seconds=timeout_seconds,
        )
    if not observed_pod_uid:
        return None
    if dead_pod_uids:
        if observed_pod_uid not in dead_pod_uids:
            return None
        allowed_pod_uids = set(dead_pod_uids)
    elif is_valid_zero_pod_terminal:
        allowed_pod_uids = {observed_pod_uid}
    else:
        return None
    return _PreTerminalizationCheck(
        allowed_pod_uids=allowed_pod_uids,
        should_reap_unclaimed=False,
        requires_k8s_proof=is_valid_zero_pod_terminal,
        timeout_seconds=timeout_seconds,
    )


async def is_failed_worker_attempt_owned(
    candidate_run_by_field: dict[str, Any],
    *,
    failed_item: dict[str, Any],
    deps: FailedWorkerArqDeps,
    timeout_seconds: float = _DEFAULT_CLEANUP_TIMEOUT_SECONDS,
) -> bool:
    """Confirm the failed Kubernetes worker owns the observed attempt before durable failure."""
    raw_progress = candidate_run_by_field.get("progress")
    progress_by_field = raw_progress if isinstance(raw_progress, dict) else {}
    observed_pod_uid = str(progress_by_field.get("worker_pod_uid") or "").strip()
    raw_dead_uids = failed_item.get("dead_pod_uids")
    dead_pod_uids = (
        {uid.strip() for uid in raw_dead_uids if isinstance(uid, str) and uid.strip()}
        if isinstance(raw_dead_uids, list)
        else set()
    )
    is_valid_zero_pod_terminal = failed_item.get("pod_count") == 0 and not dead_pod_uids
    if observed_pod_uid and dead_pod_uids and observed_pod_uid not in dead_pod_uids:
        return False
    if failed_item.get("pod_uid_ownership_required") is True:
        ownership_check = _resolve_pod_uid_ownership_check(
            candidate_run_by_field,
            progress_by_field,
            dead_pod_uids,
            is_valid_zero_pod_terminal=is_valid_zero_pod_terminal,
            timeout_seconds=timeout_seconds,
        )
        if ownership_check is None:
            return False
        try:
            job_target = _FailedJobTarget(*deps.resolve_identity(candidate_run_by_field))
        except Exception:
            return False
        return await _is_pre_terminalization_redis_owned(candidate_run_by_field, job_target, ownership_check, deps)
    if candidate_run_by_field.get("importer") == "entity-address-unified":
        if failed_item.get("legacy_run_id_verified") is not True:
            return False
        try:
            job_target = _FailedJobTarget(*deps.resolve_identity(candidate_run_by_field))
        except Exception:
            return False
        return await _is_legacy_eau_redis_clear(job_target.job_id, deps, timeout_seconds=min(timeout_seconds, 2.0))
    return True


async def recover_failed_worker_arq_state(
    terminal_run_by_field: dict[str, Any],
    *,
    now_utc: dt.datetime,
    is_cms_run: Callable[[dict[str, Any]], bool],
    fetch_worker_status: Callable[..., Awaitable[dict[str, Any]]],
    select_failed_entry: Callable[[dict[str, Any]], dict[str, Any] | None],
    cleanup_fn: Callable[..., Awaitable[dict[str, Any]]],
    timeout_seconds: float = _DEFAULT_CLEANUP_TIMEOUT_SECONDS,
) -> dict[str, Any] | None:
    """Retry bounded ARQ cleanup for recently failed runs within one overall time budget."""
    deadline = _monotonic_now() + max(float(timeout_seconds), 0.05)
    if not should_retry_failed_cleanup(terminal_run_by_field, now_utc=now_utc) or not is_kubernetes_cleanup_available():
        return None
    run_id = str(terminal_run_by_field.get("run_id") or "").strip()
    _bounded_cache_put(_RETRY_AFTER_BY_RUN, run_id, _monotonic_now() + _RECOVERY_COOLDOWN_SECONDS)
    try:
        has_cms_attempt = is_cms_run(terminal_run_by_field)
    except ValueError, KeyError, TypeError:
        return None
    if has_cms_attempt:
        _bounded_cache_put(_CONFIRMED_CLEAN_RUNS, run_id, _monotonic_now())
        _RETRY_AFTER_BY_RUN.pop(run_id, None)
        return None
    remaining_seconds = deadline - _monotonic_now()
    if remaining_seconds <= 0.01:
        return None
    try:
        async with asyncio.timeout(remaining_seconds):
            if "timeout_seconds" in inspect.signature(fetch_worker_status).parameters:
                worker_status_by_field = await fetch_worker_status(
                    terminal_run_by_field, timeout_seconds=remaining_seconds
                )
            else:
                worker_status_by_field = await fetch_worker_status(terminal_run_by_field)
    except Exception:
        logger.warning("Failed-worker recovery status lookup failed run_id=%s", run_id, exc_info=True)
        return None
    failed_entry_by_field = select_failed_entry(worker_status_by_field)
    if failed_entry_by_field is None:
        return None
    remaining_seconds = deadline - _monotonic_now()
    if remaining_seconds <= 0.01:
        return None
    cleanup_kwargs_by_name: dict[str, Any] = {
        "worker_status": worker_status_by_field,
        "failed_item": failed_entry_by_field,
        "has_cms_attempt": False,
    }
    if "timeout_seconds" in inspect.signature(cleanup_fn).parameters:
        cleanup_kwargs_by_name["timeout_seconds"] = remaining_seconds
    try:
        async with asyncio.timeout(remaining_seconds):
            return await cleanup_fn(terminal_run_by_field, **cleanup_kwargs_by_name)
    except TimeoutError:
        logger.warning("Failed-worker recovery cleanup exceeded overall deadline run_id=%s", run_id)
        return None


async def cleanup_failed_worker_arq_state(
    terminal_run_by_field: dict[str, Any],
    *,
    worker_status: dict[str, Any],
    failed_item: dict[str, Any],
    has_cms_attempt: bool,
    deps: FailedWorkerArqDeps,
    timeout_seconds: float = _DEFAULT_CLEANUP_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Best-effort, bounded ARQ cleanup for one durably failed worker run."""
    run_id = str(terminal_run_by_field.get("run_id") or "").strip() if isinstance(terminal_run_by_field, dict) else ""
    try:
        raw_error = terminal_run_by_field.get("error") if isinstance(terminal_run_by_field, dict) else None
        error_by_field = raw_error if isinstance(raw_error, dict) else {}
        if not isinstance(terminal_run_by_field, dict) or terminal_run_by_field.get("status") != "failed":
            return {"redis": False, "removed": False, "skipped": True, "reason": "run_not_worker_failed"}
        if error_by_field.get("code") != "worker_job_failed":
            return {"redis": False, "removed": False, "skipped": True, "reason": "run_not_worker_failed"}
        job_target = _FailedJobTarget(*deps.resolve_identity(terminal_run_by_field))
        if not _is_worker_status_eligible(
            worker_status,
            failed_item,
            expected_queue=job_target.queue,
            has_cms_attempt=has_cms_attempt,
        ):
            outcome_by_field = {
                "redis": False,
                "queue": job_target.queue,
                "job_id": job_target.job_id,
                "removed": False,
                "skipped": True,
                "reason": "worker_state_not_eligible",
            }
            _record_cleanup_state(run_id, outcome_by_field, now_monotonic=_monotonic_now())
            return outcome_by_field
        outcome_by_field = await _run_cleanup_session(
            terminal_run_by_field,
            job_target,
            deps,
            timeout_seconds=timeout_seconds,
        )
        _record_cleanup_state(run_id, outcome_by_field, now_monotonic=_monotonic_now())
        return outcome_by_field
    except Exception as exc:
        logger.warning("Failed-worker ARQ cleanup aborted run_id=%s error=%s", run_id, type(exc).__name__)
        outcome_by_field = {"redis": False, "removed": False, "skipped": True, "reason": type(exc).__name__}
        _record_cleanup_state(run_id, outcome_by_field, now_monotonic=_monotonic_now())
        return outcome_by_field
