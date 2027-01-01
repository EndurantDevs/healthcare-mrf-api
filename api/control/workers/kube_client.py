# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""In-cluster Kubernetes API client helpers for control-plane workers."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from process.registry import WorkerSpec

_K8S_API_TOKEN = Path("/var/run/secrets/kubernetes.io/serviceaccount/token")
_K8S_API_CA = Path("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
_K8S_API_NAMESPACE = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")


def _workers_facade():
    import api.control_workers as facade

    return facade


class _KubernetesApiError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def _kubernetes_namespace() -> str:
    workers = _workers_facade()
    override = workers.os.getenv("HLTHPRT_WORKER_JOB_NAMESPACE", "").strip()
    if override:
        return override
    try:
        return workers._K8S_API_NAMESPACE.read_text(encoding="utf-8").strip()
    except OSError:
        return "default"


def _is_kubernetes_configured() -> bool:
    workers = _workers_facade()
    return bool(workers.os.getenv("KUBERNETES_SERVICE_HOST")) and workers._K8S_API_TOKEN.exists()


def _kubernetes_request(
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    *,
    timeout_seconds: float = 10,
) -> dict[str, Any]:
    workers = _workers_facade()
    remaining = workers._nucc_remaining_seconds()
    if remaining is not None:
        timeout_seconds = min(timeout_seconds, remaining)
    host = workers.os.getenv("KUBERNETES_SERVICE_HOST", "").strip()
    port = workers.os.getenv("KUBERNETES_SERVICE_PORT", "443").strip()
    if not host:
        raise _KubernetesApiError(0, "KUBERNETES_SERVICE_HOST is not configured")
    try:
        token = workers._K8S_API_TOKEN.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise _KubernetesApiError(0, f"cannot read Kubernetes service account token: {exc}") from exc
    request_body_bytes = None if body is None else json.dumps(body).encode("utf-8")
    urllib_request = getattr(workers.urllib, "request", urllib.request)
    request = urllib_request.Request(
        f"https://{host}:{port}{path}",
        data=request_body_bytes,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
    )
    ca_path = workers._K8S_API_CA
    context = (
        workers.ssl.create_default_context(cafile=str(ca_path))
        if ca_path.exists()
        else workers.ssl.create_default_context()
    )
    try:
        with urllib_request.urlopen(request, context=context, timeout=timeout_seconds) as response:  # nosec B310 - in-cluster API URL
            raw = response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise _KubernetesApiError(exc.code, detail or exc.reason) from exc
    except urllib.error.URLError as exc:
        raise _KubernetesApiError(0, str(exc.reason)) from exc
    return json.loads(raw.decode("utf-8")) if raw else {}


def _kubernetes_get_with_deadline(path: str, *, deadline: float | None = None) -> dict[str, Any]:
    workers = _workers_facade()
    if deadline is None:
        return workers._kubernetes_request("GET", path)
    remaining_seconds = deadline - time.monotonic()
    if remaining_seconds <= 0.0:
        raise _KubernetesApiError(0, "Kubernetes lookup deadline exceeded")
    return workers._kubernetes_request("GET", path, timeout_seconds=remaining_seconds)


def _kubernetes_selector_labels(spec: WorkerSpec, launch_request: dict[str, Any]) -> dict[str, str]:
    workers = _workers_facade()
    selector_label_map = {
        "app.kubernetes.io/managed-by": "healthporta-worker-launcher",
        "healthporta.com/engine": workers._ENGINE_LABEL,
        "healthporta.com/worker-class-hash": workers._label_hash(spec.worker_class),
        "healthporta.com/role": spec.role,
    }
    run_id = str(launch_request.get("run_id") or "").strip()
    if run_id:
        selector_label_map["healthporta.com/run-id-hash"] = workers._label_hash(run_id)
    return selector_label_map


def _kubernetes_label_selector(spec: WorkerSpec, payload: dict[str, Any]) -> str:
    workers = _workers_facade()
    return ",".join(f"{key}={value}" for key, value in workers._kubernetes_selector_labels(spec, payload).items())
