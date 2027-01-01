# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Local process worker launching, PID inspection, and shared naming helpers."""

from __future__ import annotations

import hashlib
import logging
import sys
from pathlib import Path
from typing import Any

from api import (
    cigna_collection_worker,
    npi_source_worker,
    plan_pricing_worker_policy,
    provider_directory_source_worker,
)
from process.registry import WorkerSpec

logger = logging.getLogger(__name__)


def _workers_facade():
    import api.control_workers as facade

    return facade


def _ensure_local_process_spec(
    spec: WorkerSpec,
    launch_request: dict[str, Any],
    state: dict[str, Any],
) -> dict[str, Any]:
    workers = _workers_facade()
    if (
        spec.worker_class == "process.DrugClaims_finish"
        and workers._worker_state(workers._BY_QUEUE["arq:ClaimsPricing_finish"])["running"]
    ):
        return {**state, "status": "blocked", "message": "ClaimsPricing_finish is already running"}
    if (
        spec.worker_class == "process.ClaimsPricing_finish"
        and workers._worker_state(workers._BY_QUEUE["arq:DrugClaims_finish"])["running"]
    ):
        return {**state, "status": "blocked", "message": "DrugClaims_finish is already running"}
    try:
        pid = workers._start_process(spec, launch_request)
    except Exception as exc:
        return {**state, "status": "failed", "message": str(exc)}
    return {**workers._worker_state(spec, launch_request), "status": "started", "pid": pid}


def _safe_single_job_target(spec: WorkerSpec, launch_request: dict[str, Any] | None) -> str | None:
    workers = _workers_facade()
    if not launch_request or not workers._uses_single_job_worker(spec):
        return None
    try:
        return workers._single_job_worker_target(spec, launch_request)
    except ValueError:
        return None


def _target_pid_path(spec: WorkerSpec, target_job_id: str) -> Path:
    workers = _workers_facade()
    safe_class = workers._dns_safe(spec.worker_class)
    suffix = hashlib.sha1(target_job_id.encode("utf-8")).hexdigest()[:10]
    return workers._state_dir() / f"{safe_class}.{suffix}.pid"


def _start_process(spec: WorkerSpec, launch_request: dict[str, Any]) -> int:
    workers = _workers_facade()
    for directory in (workers._state_dir(), workers._log_dir()):
        directory.mkdir(parents=True, exist_ok=True)
    cmd = workers._worker_command(sys.executable, spec)
    env = workers.os.environ.copy()
    env.pop(plan_pricing_worker_policy.FACTOR_DSN_ENV, None)
    env["HLTHPRT_ACTIVE_WORKER_CLASS"] = spec.worker_class
    env["HLTHPRT_ACTIVE_WORKER_QUEUE"] = spec.queue
    import_id = workers._worker_import_id(spec, launch_request)
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    run_id = str(launch_request.get("run_id") or "").strip()
    if run_id:
        env["HLTHPRT_CONTROL_RUN_ID"] = run_id
    target_job_id: str | None = None
    if workers._uses_single_job_worker(spec):
        target_job_id = workers._single_job_worker_target(spec, launch_request) or ""
        env["HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"] = target_job_id
    workers._nucc_remaining_seconds()
    with workers._log_path(spec).open("ab") as log_handle:
        process = workers.subprocess.Popen(
            cmd,
            cwd=str(workers._repo_root()),
            env=env,
            stdout=log_handle,
            stderr=workers.subprocess.STDOUT,
            start_new_session=True,
        )
    workers._pid_path(spec).write_text(str(process.pid), encoding="utf-8")
    if target_job_id:
        workers._target_pid_path(spec, target_job_id).write_text(str(process.pid), encoding="utf-8")
    return process.pid


def _worker_state(spec: WorkerSpec, launch_request: dict[str, Any] | None = None) -> dict[str, Any]:
    workers = _workers_facade()
    if workers._launcher_mode() == "kubernetes":
        return workers._kubernetes_worker_state(spec, launch_request)

    target_job_id = workers._safe_single_job_target(spec, launch_request)
    if target_job_id:
        pid_file, pid, is_running = _resolve_target_process_pid(spec, target_job_id)
    else:
        pid_file, pid, is_running = _resolve_spec_process_pid(spec)
    return {
        "queue": spec.queue,
        "worker_class": spec.worker_class,
        "importers": list(spec.importers),
        "role": spec.role,
        "running": is_running,
        "pid": pid if is_running else None,
        "pid_path": str(pid_file),
        "log_path": str(workers._log_path(spec)),
        "command": " ".join(workers._worker_command(sys.executable, spec)),
    }


def _resolve_target_process_pid(spec: WorkerSpec, target_job_id: str) -> tuple[Path, int | None, bool]:
    workers = _workers_facade()
    pid_file = workers._target_pid_path(spec, target_job_id)
    pid = workers._read_pid(pid_file)
    is_running = (
        workers._is_pid_running(pid)
        and workers._is_pid_spec_match(pid, spec)
        and workers._is_pid_target_match(pid, target_job_id, spec=spec)
    )
    if pid and not is_running:
        pid_file.unlink(missing_ok=True)
    if not is_running:
        pid = workers._find_running_target_pid(spec, target_job_id)
        is_running = workers._is_pid_running(pid)
        if is_running and pid:
            workers._write_pid_file(spec, pid, pid_file=pid_file)
    return pid_file, pid, is_running


def _resolve_spec_process_pid(spec: WorkerSpec) -> tuple[Path, int | None, bool]:
    workers = _workers_facade()
    pid_file = workers._pid_path(spec)
    pid = workers._read_pid(pid_file)
    is_running = workers._is_pid_running(pid) and workers._is_pid_spec_match(pid, spec)
    if pid and not is_running:
        workers._remove_stale_pid(spec)
    if not is_running:
        pid = workers._find_running_pid(spec)
        is_running = workers._is_pid_running(pid)
        if is_running and pid:
            workers._write_pid_file(spec, pid)
    return pid_file, pid, is_running


def _write_pid_file(spec: WorkerSpec, pid: int, *, pid_file: Path | None = None) -> None:
    workers = _workers_facade()
    try:
        workers._state_dir().mkdir(parents=True, exist_ok=True)
        (pid_file or workers._pid_path(spec)).write_text(str(pid), encoding="utf-8")
    except OSError:
        return


def _launcher_mode() -> str:
    workers = _workers_facade()
    return workers.os.getenv("HLTHPRT_WORKER_LAUNCHER", "process").strip().lower()


def _worker_python() -> str:
    workers = _workers_facade()
    return workers.os.getenv("HLTHPRT_WORKER_JOB_PYTHON", "/opt/venv/bin/python")


def _uses_named_nucc_worker(spec: WorkerSpec) -> bool:
    if spec.worker_class != "process.NUCC" or spec.role != "start":
        return False
    from process.nucc_named_publication import is_enabled

    return is_enabled()


def _uses_single_job_worker(spec: WorkerSpec) -> bool:
    workers = _workers_facade()
    return spec.role == "start" and (
        spec.worker_class.startswith("process.PTG")
        or workers._uses_named_nucc_worker(spec)
        or spec.worker_class
        in {
            "process.HospitalPrices",
            "process.MRFSourceDiscovery",
            "process.NPI",
            "process.RegistryACASource",
            "process.ProviderDirectoryFHIR",
            "process.Geo",
            "process.EntityAddressUnified",
        }
    )


def _admitted_source_job_target(spec: WorkerSpec, payload: dict[str, Any]) -> str | None:
    """Use only a native observed job for each fixed source-worker capability."""
    workers = _workers_facade()
    npi_launch = npi_source_worker.authorized_npi_source_worker_launch(spec, payload)
    if npi_launch is not None:
        return npi_launch.job_id
    reference_launch = workers.reference_source_worker.authorized_reference_source_worker_launch(spec, payload)
    if reference_launch is not None:
        return reference_launch.job_id
    aca_launch = workers.registry_aca_source_worker.authorized_aca_source_worker_launch(spec, payload)
    if aca_launch is not None:
        return aca_launch.job_id
    fhir_launch = provider_directory_source_worker.authorized_fhir_source_worker_launch(spec, payload)
    if fhir_launch is not None:
        return fhir_launch.job_id
    collection_job = cigna_collection_worker.authorized_collection_worker_job(spec, payload)
    return collection_job.identity[4] if collection_job is not None else None


_PROJECTION_JOB_PREFIX_BY_IMPORTER = {
    "ptg-provider-membership-projection": "ptg_provider_membership_projection",
    "plan-pricing-code-projection": "plan_pricing_code_projection",
    "plan-pricing-projection": "plan_pricing_projection",
    "plan-pricing-prewarm": "plan_pricing_prewarm",
    "plan-pricing-em-distance": "plan_pricing_em_distance",
    "plan-pricing-em-attribution": "plan_pricing_em_attribution",
}


def _named_nucc_worker_target(spec: WorkerSpec, launch_payload: dict[str, Any]) -> str:
    identity = getattr(launch_payload, "admitted_job", None)
    if not identity or identity[:4] != (
        launch_payload.get("run_id"),
        "nucc",
        spec.queue,
        "control_single_job_start",
    ):
        raise ValueError("taxonomy publisher requires an admitted job")
    if identity[4] != "nucc_start_" + identity[0] or launch_payload.get("job_id", identity[4]) != identity[4]:
        raise ValueError("taxonomy publisher job identity changed")
    return identity[4]


def _single_job_worker_target(
    spec: WorkerSpec,
    launch_payload: dict[str, Any],
) -> str | None:
    workers = _workers_facade()
    source_job_id = (
        workers._admitted_source_job_target(spec, launch_payload)
        or provider_directory_source_worker.admitted_ordinary_fhir_job(spec, launch_payload)
        or npi_source_worker.admitted_ordinary_npi_job(spec, launch_payload)
    )
    if source_job_id is not None:
        return source_job_id
    if (
        plan_pricing_worker_policy.is_factor_publication(spec, launch_payload)
        or plan_pricing_worker_policy.configured_release_worker_image(spec, launch_payload) is not None
    ):
        if isinstance(launch_payload, workers._AdmittedWorkerRequest) and launch_payload.admitted_job is not None:
            return launch_payload.admitted_job[4]
        raise ValueError("pricing release worker requires an admitted job")
    if workers._uses_named_nucc_worker(spec):
        return _named_nucc_worker_target(spec, launch_payload)
    if not workers._uses_single_job_worker(spec):
        return None
    if spec.worker_class == "process.EntityAddressUnified":
        admitted_job_id = workers._admitted_entity_address_unified_job(spec, launch_payload)
        if admitted_job_id is None:
            raise ValueError("EntityAddressUnified worker requires exact admitted job")
        return admitted_job_id
    queued_job_id = str(launch_payload.get("job_id") or "").strip()
    if queued_job_id:
        return queued_job_id
    run_id = str(launch_payload.get("run_id") or "").strip()
    importer = str(launch_payload.get("importer") or "").strip()
    if importer in _PROJECTION_JOB_PREFIX_BY_IMPORTER and run_id:
        return f"{_PROJECTION_JOB_PREFIX_BY_IMPORTER[importer]}_{run_id}"
    if spec.worker_class.startswith("process.PTG") and run_id:
        return f"ptg_start_{run_id}"
    if spec.worker_class == "process.NPI" and run_id:
        return f"npi_start_{run_id}"
    return None


def _worker_command(python: str, spec: WorkerSpec) -> list[str]:
    workers = _workers_facade()
    if workers._uses_single_job_worker(spec):
        return [python, str(workers._main_path()), "worker-once", spec.worker_class]
    return [python, str(workers._main_path()), "worker", spec.worker_class, "--burst"]


def _label_hash(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:16]


def _dns_safe(value: str) -> str:
    chars = [char.lower() if char.isalnum() else "-" for char in value]
    return "-".join(part for part in "".join(chars).split("-") if part) or "worker"


def _csv(raw: str) -> list[str]:
    return [entry.strip() for entry in raw.split(",") if entry.strip()]


def _read_pid(path: Path) -> int | None:
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _is_pid_running(pid: int | None) -> bool:
    workers = _workers_facade()
    if not pid or pid <= 0:
        return False
    try:
        workers.os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _is_pid_spec_match(pid: int | None, spec: WorkerSpec) -> bool:
    workers = _workers_facade()
    if not pid:
        return False
    try:
        output = workers.subprocess.check_output(
            ["ps", "eww", "-p", str(pid), "-o", "command="],
            text=True,
            **workers._nucc_subprocess_options(),
        )
    except Exception:
        try:
            output = workers.subprocess.check_output(
                ["ps", "-p", str(pid), "-o", "command="],
                text=True,
                **workers._nucc_subprocess_options(),
            )
        except Exception as exc:
            logger.debug("ps lookup failed for worker pid %s (%s): %s", pid, spec.worker_class, exc)
            return True
    return workers._is_process_worker_spec_match(output, spec)


def _is_pid_on_current_node(pid: int | None) -> bool:
    workers = _workers_facade()
    if not pid:
        return False
    try:
        output = workers.subprocess.check_output(
            ["ps", "eww", "-p", str(pid), "-o", "command="],
            text=True,
            **workers._nucc_subprocess_options(),
        )
    except Exception:
        try:
            output = workers.subprocess.check_output(
                ["ps", "-p", str(pid), "-o", "command="],
                text=True,
                **workers._nucc_subprocess_options(),
            )
        except Exception as exc:
            logger.debug("ps node lookup failed for worker pid %s: %s", pid, exc)
            return True
    return workers._is_current_node_match(output)


def _find_running_pid(spec: WorkerSpec) -> int | None:
    workers = _workers_facade()
    try:
        output = workers.subprocess.check_output(
            ["ps", "eww", "-axo", "pid=,command="],
            text=True,
            **workers._nucc_subprocess_options(),
        )
    except Exception:
        try:
            output = workers.subprocess.check_output(
                ["ps", "-axo", "pid=,command="],
                text=True,
                **workers._nucc_subprocess_options(),
            )
        except Exception as exc:
            logger.debug("ps process scan failed for %s: %s", spec.worker_class, exc)
            return None
    for line in output.splitlines():
        process_line = line.strip()
        if " rg " in process_line or not workers._is_process_worker_spec_match(process_line, spec):
            continue
        raw_pid = process_line.split(None, 1)[0]
        try:
            pid = int(raw_pid)
        except ValueError:
            continue
        if pid != workers.os.getpid():
            return pid
    return None


def _is_process_single_job_target_match(
    process_text: str,
    target_job_id: str,
    *,
    spec: WorkerSpec | None = None,
) -> bool:
    workers = _workers_facade()
    if not target_job_id or not workers._is_current_node_match(process_text):
        return False
    parts = process_text.split()
    is_command_matched = False
    for index, part in enumerate(parts[:-2]):
        if part.endswith("main.py") and parts[index + 1] == "worker-once":
            if spec is not None and parts[index + 2] != spec.worker_class:
                continue
            trailing_command_tokens = []
            for token in parts[index + 3 :]:
                if "=" in token and not token.startswith("-"):
                    break
                trailing_command_tokens.append(token)
            if "--burst" not in trailing_command_tokens:
                is_command_matched = True
                break
    if not is_command_matched:
        return False
    target_tokens = [token for token in parts if token.startswith("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=")]
    return bool(target_tokens) and set(target_tokens) == {f"HLTHPRT_WORKER_ONCE_TARGET_JOB_ID={target_job_id}"}


def _is_pid_target_match(pid: int | None, target_job_id: str, *, spec: WorkerSpec | None = None) -> bool:
    workers = _workers_facade()
    if not pid or not target_job_id:
        return False
    try:
        output = workers.subprocess.check_output(
            ["ps", "eww", "-p", str(pid), "-o", "command="],
            text=True,
            **workers._nucc_subprocess_options(),
        )
    except Exception as exc:
        logger.debug("ps target lookup failed for pid %s: %s", pid, exc)
        return False
    return workers._is_process_single_job_target_match(output, target_job_id, spec=spec)


def _find_running_target_pid(spec: WorkerSpec, target_job_id: str) -> int | None:
    workers = _workers_facade()
    try:
        output = workers.subprocess.check_output(
            ["ps", "eww", "-axo", "pid=,command="],
            text=True,
            **workers._nucc_subprocess_options(),
        )
    except Exception as exc:
        logger.debug("ps target scan failed for %s: %s", spec.worker_class, exc)
        return None
    for line in output.splitlines():
        process_line = line.strip()
        if " rg " in process_line or not workers._is_process_single_job_target_match(
            process_line, target_job_id, spec=spec
        ):
            continue
        raw_pid = process_line.split(None, 1)[0]
        try:
            pid = int(raw_pid)
        except ValueError:
            continue
        if pid != workers.os.getpid():
            return pid
    return None


def _is_process_worker_spec_match(process_text: str, spec: WorkerSpec) -> bool:
    workers = _workers_facade()
    if not workers._is_current_node_match(process_text):
        return False
    parts = process_text.split()
    for index, part in enumerate(parts[:-2]):
        if (
            part.endswith("main.py")
            and parts[index + 1] in {"worker", "worker-once"}
            and parts[index + 2] == spec.worker_class
        ):
            return True
    return False


def _is_current_node_match(process_text: str) -> bool:
    workers = _workers_facade()
    node_id = workers.os.getenv("HLTHPRT_IMPORT_NODE_ID", "").strip()
    if not node_id:
        return True
    key = "HLTHPRT_IMPORT_NODE_ID="
    if key not in process_text:
        return True
    return f"{key}{node_id}" in process_text


def _remove_stale_pid(spec: WorkerSpec) -> None:
    workers = _workers_facade()
    try:
        workers._pid_path(spec).unlink()
    except OSError:
        return


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _main_path() -> Path:
    workers = _workers_facade()
    return workers._repo_root() / "main.py"


def _state_dir() -> Path:
    workers = _workers_facade()
    return Path(workers.os.getenv("HLTHPRT_WORKER_STATE_DIR") or "/tmp/healthporta-workers/mrf").resolve()


def _log_dir() -> Path:
    workers = _workers_facade()
    return Path(workers.os.getenv("HLTHPRT_WORKER_LOG_DIR") or "/tmp/healthporta-workers/mrf/logs").resolve()


def _safe_name(value: str) -> str:
    return value.replace(":", "_").replace(".", "_").replace("/", "_")


def _pid_path(spec: WorkerSpec) -> Path:
    workers = _workers_facade()
    return workers._state_dir() / f"{workers._safe_name(spec.worker_class)}.pid"


def _log_path(spec: WorkerSpec) -> Path:
    workers = _workers_facade()
    return workers._log_dir() / f"{workers._safe_name(spec.worker_class)}.log"
