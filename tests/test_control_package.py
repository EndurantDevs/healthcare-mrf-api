# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Contract tests for the modular api.control package and compatibility facades."""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import types
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from sanic import Sanic
from sanic.exceptions import Forbidden, SanicException

from api import control, control_imports, control_workers, provider_directory_source_worker
from api.control import imports as control_imports_pkg
from api.control import workers as control_workers_pkg
from process.registry import (
    CONTROL_WORKERS,
    FINISH_FUNCTION_REFS,
    FINISH_WORKERS,
    START_WORKERS,
    WORKERS_BY_CLASS,
    WORKERS_BY_IMPORTER_ROLE,
    WORKERS_BY_QUEUE,
    WorkerSpec,
    resolve_finish_function,
)


def _fake_request(*, bearer: str | None = None, payload: dict | None = None, args: dict | None = None):
    headers = {"Authorization": f"Bearer {bearer}"} if bearer is not None else {}
    return types.SimpleNamespace(headers=headers, json=payload, args=args or {}, id="req-test-1")


@pytest.mark.parametrize(
    "import_statement",
    (
        "import api.control",
        "import api.control_imports",
        "import api.control_workers",
        "import api.control.imports",
        "import api.control.workers",
        "from api.control.imports import create_import_run; from api.control.workers import guarded_ensure_worker",
    ),
)
def test_control_package_imports_without_circular_failures(import_statement: str):
    """Importing any control package or facade entrypoint succeeds in a fresh interpreter."""
    repo_root = Path(__file__).resolve().parents[1]
    env_by_name = {key: value for key, value in os.environ.items() if not key.startswith(("COVERAGE_", "COV_CORE_"))}
    existing_pythonpath = env_by_name.get("PYTHONPATH", "")
    env_by_name["PYTHONPATH"] = (
        f"{repo_root}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else str(repo_root)
    )
    completed = subprocess.run(
        [sys.executable, "-c", f"{import_statement}; print('OK')"],
        capture_output=True,
        check=True,
        env=env_by_name,
        text=True,
    )
    assert completed.stdout.strip() == "OK"


def test_control_blueprint_registers_core_routes_and_repo_root():
    """Verify api.control is a package owning the Sanic blueprint and repo root resolution."""
    assert Path(control.__file__).name == "__init__.py"
    assert Path(control.__file__).parent.name == "control"
    assert (control_workers._repo_root() / "main.py").is_file()

    app = Sanic("control-package-route-check")
    try:
        app.blueprint(control.blueprint)
        registered_routes = {(route.path, frozenset(route.methods)) for route in app.router.routes}
    finally:
        Sanic._app_registry.pop("control-package-route-check", None)
    expected_routes = {
        ("control/v1/importers", frozenset({"GET"})),
        ("control/v1/health/node", frozenset({"GET"})),
        ("control/v1/workers", frozenset({"GET"})),
        ("control/v1/workers/ensure", frozenset({"POST"})),
        ("control/v1/imports", frozenset({"POST"})),
        ("control/v1/imports", frozenset({"GET"})),
        ("control/v1/imports/<run_id:str>", frozenset({"GET"})),
        ("control/v1/imports/<run_id:str>/cancel", frozenset({"POST"})),
        ("control/v1/imports/<run_id:str>/retry", frozenset({"POST"})),
        ("control/v1/imports/<run_id:str>/finalize", frozenset({"POST"})),
        ("control/v1/imports/<run_id:str>/reconcile-stale-worker", frozenset({"POST"})),
        ("control/v1/imports/<run_id:str>/reconcile-terminal-queue-residue", frozenset({"POST"})),
        ("control/v1/provider-directory/sources", frozenset({"GET"})),
        ("control/v1/hospital-prices", frozenset({"GET"})),
    }
    for expected_path, expected_methods in expected_routes:
        assert any(path == expected_path and expected_methods <= methods for path, methods in registered_routes), (
            f"missing route {expected_path} {expected_methods}"
        )


@pytest.mark.asyncio
async def test_control_routes_enforce_bearer_authentication_and_session_guard(monkeypatch):
    """Control routes reject unauthenticated calls, accept valid bearers, and guard missing sessions."""
    expected_bearer = "synthetic-control-auth"
    invalid_bearer = "wrong-control-auth"
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", expected_bearer)
    monkeypatch.setattr(control, "importer_registry", lambda: [{"name": "npi"}])

    with pytest.raises(Forbidden):
        await control.control_importers(_fake_request())
    with pytest.raises(Forbidden):
        await control.control_importers(_fake_request(bearer=invalid_bearer))

    authorized_response = await control.control_importers(_fake_request(bearer=expected_bearer))
    assert authorized_response.status == 200
    assert json.loads(authorized_response.body)["items"] == [{"name": "npi"}]

    @asynccontextmanager
    async def missing_session_transaction():
        yield None

    monkeypatch.setattr(control.db, "transaction", missing_session_transaction)
    with pytest.raises(SanicException) as exc_info:
        await control.control_provider_directory_sources(_fake_request(bearer=expected_bearer))
    assert exc_info.value.status_code == 503


@pytest.mark.asyncio
async def test_imports_facade_propagates_idempotency_and_enqueue_monkeypatches(monkeypatch):
    """Monkeypatching api.control_imports propagates into api.control.imports.admission."""
    existing_run = {
        "run_id": "run-idempotent-1",
        "importer": "geo",
        "status": "running",
        "idempotency_key": "idem-geo-1",
        "params": {},
    }
    lookup = AsyncMock(return_value=existing_run)
    admit = AsyncMock(side_effect=AssertionError("idempotent replay must not insert"))
    enqueue = AsyncMock(side_effect=AssertionError("idempotent replay must not enqueue"))
    monkeypatch.setattr(control_imports, "importer_names", lambda: {"geo"})
    monkeypatch.setattr(control_imports, "_idempotent_import_run", lookup)
    monkeypatch.setattr(control_imports, "_admit_import_row", admit)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)

    replayed_run, created = await control_imports_pkg.create_import_run(
        {"importer": "geo", "idempotency_key": "idem-geo-1", "params": {}}
    )
    assert created is False
    assert replayed_run["run_id"] == "run-idempotent-1"
    lookup.assert_awaited_once()
    admit.assert_not_awaited()
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_imports_facade_propagates_cancellation_monkeypatches(monkeypatch):
    """Monkeypatching api.control_imports propagates into api.control.imports.cancellation."""
    queued_run = {
        "run_id": "run-cancel-1",
        "importer": "npi",
        "status": "queued",
        "params": {},
        "metrics": {"enqueue_adapter": "arq_single_job", "queue": "arq:NPI", "job_id": "npi_start_run-cancel-1"},
        "progress": {},
    }
    set_flag = AsyncMock(return_value={"redis": True, "key": "cancel:run-cancel-1", "ttl_seconds": 60})
    remove_job = AsyncMock(return_value={"redis": True, "removed": True, "queue": "arq:NPI", "job_id": "job-1"})
    delete_jobs = AsyncMock(return_value={"enabled": True, "deleted": 0, "items": []})
    persist_cancel = AsyncMock(return_value={**queued_run, "status": "canceled"})

    monkeypatch.setattr(control_imports, "is_protected_places_publication_enabled", lambda: False)
    monkeypatch.setattr(control_imports, "get_import_run", AsyncMock(return_value=queued_run))
    monkeypatch.setattr(control_imports, "_set_cancel_flag", set_flag)
    monkeypatch.setattr(control_imports, "_remove_queued_job", remove_job)
    monkeypatch.setattr(control_imports, "_delete_active_worker_jobs", delete_jobs)
    monkeypatch.setattr(control_imports, "_persist_cancel_request", persist_cancel)

    canceled = await control_imports_pkg.request_cancel("run-cancel-1")
    assert canceled is not None
    assert canceled["status"] == "canceled"
    set_flag.assert_awaited_once_with("run-cancel-1")
    remove_job.assert_awaited_once()
    delete_jobs.assert_awaited_once()
    persist_cancel.assert_awaited_once()


@pytest.mark.asyncio
async def test_imports_facade_propagates_reconciliation_monkeypatches(monkeypatch):
    """Monkeypatching api.control_imports propagates into api.control.imports.reconciliation."""
    observed_heartbeat = dt.datetime(2026, 7, 1, 10, 0, 0)
    stale_now = dt.datetime(2026, 7, 1, 10, 5, 0)
    locked_row = {
        "run_id": "run-stale-1",
        "importer": "plan-pricing-prewarm",
        "status": "running",
        "heartbeat_at": observed_heartbeat,
        "progress": {"attempt_id": "att-1", "attempt_started_at": "2026-07-01T09:55:00+00:00"},
        "metrics": {"queue": "arq:PTGCandidateAudit", "job_id": "plan_pricing_prewarm_run-stale-1"},
        "params": {},
    }

    class FakeConnection:
        all = AsyncMock(return_value=[locked_row])
        status = AsyncMock(return_value=1)

    @asynccontextmanager
    async def fake_acquire():
        yield FakeConnection()

    live_progress = Mock()
    status_event = Mock()
    presence_mock = Mock(return_value={"enabled": True, "job_count": 0, "pod_count": 0, "stopped": True})
    arq_presence = AsyncMock(
        return_value={"queue_member": False, "job": False, "retry": False, "in_progress": False, "result": False}
    )

    monkeypatch.setattr(control_imports, "db", types.SimpleNamespace(acquire=fake_acquire))
    monkeypatch.setattr(control_imports, "acquire_control_run_worker_action_lock", AsyncMock())
    monkeypatch.setattr(control_imports, "utc_now", lambda: stale_now)
    monkeypatch.setattr(control_imports, "exact_worker_presence", presence_mock)
    monkeypatch.setattr(control_imports, "_arq_worker_presence", arq_presence)
    monkeypatch.setattr(control_imports, "_write_run_live_progress", live_progress)
    monkeypatch.setattr(control_imports, "enqueue_status_event", status_event)
    monkeypatch.setattr(control_imports, "read_live_progress", lambda _run_id: None)

    receipt = await control_imports_pkg.reconcile_stale_worker_failure(
        "run-stale-1",
        {
            "expected_importer": "plan-pricing-prewarm",
            "expected_status": "running",
            "expected_heartbeat_at": "2026-07-01T10:00:00+00:00",
            "expected_attempt_id": "att-1",
            "expected_attempt_started_at": "2026-07-01T09:55:00+00:00",
        },
    )
    assert receipt is not None
    assert receipt["reconciled"] is True
    assert receipt["error_code"] == "worker_lifecycle_lost"
    presence_mock.assert_called_once()
    arq_presence.assert_awaited_once()
    live_progress.assert_called_once()
    status_event.assert_called_once()


def test_workers_facade_propagates_kubernetes_and_registry_monkeypatches(monkeypatch):
    """Monkeypatching api.control_workers propagates into api.control.workers submodules."""
    spec = WorkerSpec("arq:Geo", "process.Geo", ("geo",), role="start")
    seen_requests: list[tuple[str, str]] = []

    def fake_k8s_request(method: str, path: str, body=None, *, timeout_seconds: float = 10):
        seen_requests.append((method, path))
        return {"items": []}

    monkeypatch.setattr(control_workers, "_launcher_mode", lambda: "kubernetes")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")
    monkeypatch.setattr(control_workers, "_kubernetes_request", fake_k8s_request)
    monkeypatch.setattr(control_workers, "_WORKERS", (spec,))

    presence = control_workers_pkg.exact_worker_presence({"run_id": "run-geo-1", "importer": "geo"})
    assert presence == {"enabled": True, "job_count": 0, "pod_count": 0, "stopped": True}
    assert len(seen_requests) == 2
    assert all("/namespaces/synthetic-ns/" in path for _method, path in seen_requests)

    registry_items = control_workers_pkg.worker_registry()
    assert len(registry_items) == 1
    assert registry_items[0]["worker_class"] == "process.Geo"
    assert registry_items[0]["job_status"] == "missing"


def test_registry_worker_catalog_and_lazy_finalizers_preserve_invariants():
    """Static worker specs, first-wins roles, ordering, and lazy finalizers live in process.registry."""
    assert control_workers.WorkerSpec is WorkerSpec
    assert control_workers._START_WORKERS == START_WORKERS
    assert control_workers._FINISH_WORKERS == FINISH_WORKERS
    assert control_workers._WORKERS == CONTROL_WORKERS
    assert CONTROL_WORKERS == (*START_WORKERS, *FINISH_WORKERS)
    assert all(spec.role == "start" for spec in START_WORKERS)
    assert all(spec.role == "finish" for spec in FINISH_WORKERS)
    assert control_workers._BY_QUEUE == WORKERS_BY_QUEUE
    assert control_workers._BY_WORKER_CLASS == WORKERS_BY_CLASS
    assert control_workers._BY_IMPORTER_ROLE == WORKERS_BY_IMPORTER_ROLE
    assert WORKERS_BY_IMPORTER_ROLE[("ptg", "start")].worker_class == "process.PTG"

    # Shared claims finalizer and lazy finalizer dispatch parity.
    assert FINISH_FUNCTION_REFS["claims-pricing"] == FINISH_FUNCTION_REFS["claims-procedures"]
    assert resolve_finish_function("claims-pricing") is resolve_finish_function("claims-procedures")
    assert control_imports._finish_function("mrf") is resolve_finish_function("mrf")
    with pytest.raises(ValueError, match="does not support finalize"):
        resolve_finish_function("unknown-importer")


@pytest.mark.parametrize("malformed_body", ({}, {"items": None}, {"items": "invalid"}))
def test_kubernetes_inventory_parsers_fail_closed_on_malformed_items(monkeypatch, malformed_body: dict):
    """Malformed Kubernetes list payloads raise TypeError instead of reporting empty inventory."""
    spec = WorkerSpec("arq:Geo", "process.Geo", ("geo",), role="start")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")
    monkeypatch.setattr(control_workers, "_kubernetes_get_with_deadline", lambda _path, deadline=None: malformed_body)

    with pytest.raises(TypeError, match="list"):
        control_workers._kubernetes_worker_state(spec, {"run_id": "run-geo-1", "importer": "geo"})
    with pytest.raises(TypeError, match="list"):
        control_workers._kubernetes_job_records(malformed_body)
    with pytest.raises(TypeError, match="list"):
        control_workers._kubernetes_pod_records(malformed_body)


def test_delta_secret_env_fails_closed_when_worker_class_is_missing(monkeypatch):
    """Isolated Delta launch secret resolution raises KeyError instead of falling open."""
    admitted = control_workers._AdmittedWorkerRequest({"importer": "provider-directory-fhir"})
    admitted.fhir_source_launch = object()
    monkeypatch.setattr(control_workers, "_worker_job_secret_env_specs", lambda: [])
    monkeypatch.setattr(
        provider_directory_source_worker,
        "uses_isolated_delta_environment",
        lambda _launch: True,
    )

    with pytest.raises(KeyError):
        control_workers._worker_job_secret_env(None, launch_request=admitted)
    with pytest.raises(KeyError):
        control_workers._worker_job_secret_env("process.UnmappedWorker", launch_request=admitted)


@pytest.mark.asyncio
async def test_guarded_ensure_worker_does_not_fall_through_on_empty_dict_outcome(monkeypatch):
    """Guarded ensure branches returning {} or handled failures never fall through to ensure_worker."""
    ensure_mock = Mock(side_effect=AssertionError("ensure_worker must not run after guarded branch"))
    monkeypatch.setattr(control_workers, "ensure_worker", ensure_mock)
    monkeypatch.setattr(control_workers, "_guarded_ptg_family_ensure", AsyncMock(return_value={}))
    monkeypatch.setattr(control_workers, "_admit_importer_worker_ensure", AsyncMock(return_value={}))

    ptg_outcome = await control_workers_pkg.guarded_ensure_worker({"importer": "ptg", "run_id": "run-ptg-1"})
    assert ptg_outcome == {}

    geo_outcome = await control_workers_pkg.guarded_ensure_worker({"importer": "geo", "run_id": "run-geo-1"})
    assert geo_outcome == {}
    ensure_mock.assert_not_called()


@pytest.mark.asyncio
async def test_create_import_run_preserves_none_from_nucc_enqueue(monkeypatch):
    """NUCC admission preserves None returned by _enqueue_nucc_run without coercing to {}."""
    monkeypatch.setattr(control_imports, "importer_names", lambda: {"nucc"})
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", AsyncMock(return_value=None))
    monkeypatch.setattr(control_imports, "_admit_import_row", AsyncMock(return_value=None))
    monkeypatch.setattr(control_imports, "_enqueue_nucc_run", AsyncMock(return_value=None))

    enqueued_run, created = await control_imports_pkg.create_import_run({"importer": "nucc", "params": {}})
    assert enqueued_run is None
    assert created is True
