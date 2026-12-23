# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and real-Postgres/Redis tests for failed-worker ARQ cleanup and attempt fencing."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import shutil
import socket
import subprocess
import time
import types
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from arq import create_pool
from arq.connections import RedisSettings
from arq.jobs import serialize_job as arq_serialize_job
from arq.worker import create_worker, func
from redis.exceptions import WatchError
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker

import main as app_main
from api import control_failed_worker_arq as failed_arq
from api import control_imports, control_workers
from db.models import ImportRun
from process import EntityAddressUnified
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn

_DEAD_POD_UID = "pod-uid-dead-0001"
_DEAD_LOCK_BYTES = f"k8s-pod-uid:{_DEAD_POD_UID}".encode()


@pytest.fixture(autouse=True)
def _reset_recovery_cache():
    failed_arq.reset_cleanup_recovery_cache()
    yield
    failed_arq.reset_cleanup_recovery_cache()


def _eau_run(
    run_id: str = "run_eau_dead",
    *,
    status: str = "running",
    attempt_id: str | None = "run_eau_dead:attempt-1",
    attempt_started_at: str | None = "2026-12-23T09:00:00+00:00",
    worker_pod_uid: str | None = _DEAD_POD_UID,
    error: dict | None = None,
    finished_at: str | None = None,
) -> dict:
    progress_by_field: dict[str, object] = {"pct": 50}
    if attempt_id is not None:
        progress_by_field["attempt_id"] = attempt_id
    if attempt_started_at is not None:
        progress_by_field["attempt_started_at"] = attempt_started_at
    if worker_pod_uid is not None:
        progress_by_field["worker_pod_uid"] = worker_pod_uid
    return {
        "run_id": run_id,
        "importer": "entity-address-unified",
        "status": status,
        "progress": progress_by_field,
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": "arq:EntityAddressUnified",
            "function": "control_single_job_start",
            "job_id": f"entity_address_unified_start_{run_id}",
        },
        "params": {},
        "error": error,
        "finished_at": finished_at,
    }


def _failed_worker_status(
    *,
    queue: str = "arq:EntityAddressUnified",
    extra_items: list[dict] | None = None,
    omit_activity_fields: bool = False,
    **item_overrides: object,
) -> dict:
    failed_entry_by_field: dict[str, object] = {
        "queue": queue,
        "worker_class": "process.EntityAddressUnified",
        "job_name": "hpw-mrf-process-entityaddressunified-start-dead0001",
        "job_status": "failed",
        "terminal_failed": True,
        "dead_pod_uids": [_DEAD_POD_UID],
        "pod_uid_ownership_required": False,
        "legacy_run_id_verified": True,
        "failure": {"reason": "OOMKilled", "exitCode": 137},
    }
    if not omit_activity_fields:
        failed_entry_by_field["running"] = False
        failed_entry_by_field["active_jobs"] = 0
    failed_entry_by_field.update(item_overrides)
    return {"status": "failed", "items": [failed_entry_by_field, *(extra_items or [])]}


def _worker_proof(
    *,
    can_delete_lock: bool = True,
    class_isolated: bool | None = None,
    failed_terminal: bool = True,
    stopped: bool = True,
    dead_pod_uids: list[str] | None = None,
) -> dict:
    uids = ([_DEAD_POD_UID] if can_delete_lock and stopped else []) if dead_pod_uids is None else dead_pod_uids
    resolved_isolated = can_delete_lock if class_isolated is None else class_isolated
    return {
        "enabled": True,
        "stopped": stopped,
        "failed_terminal": failed_terminal,
        "job_count": 1 if stopped else 0,
        "pod_count": len(uids),
        "class_isolated": resolved_isolated,
        "can_delete_in_progress_lock": can_delete_lock,
        "dead_pod_uids": uids,
    }


def _serialized_job(run_id: str = "run_eau_dead", importer: str = "entity-address-unified") -> bytes:
    encoded = arq_serialize_job(
        "control_single_job_start",
        ({"run_id": run_id, "importer": importer},),
        {},
        job_try=1,
        enqueue_time_ms=1_700_000_000_000,
        serializer=control_imports.serialize_job,
    )
    assert encoded is not None
    return encoded


async def _resolved_value(value: object) -> object:
    return value


def _fake_redis_pool(
    *,
    raw_job_bytes: bytes | None,
    lock_bytes: bytes | None = None,
    exists_by_key: dict[str, int] | None = None,
    zscore_value: float | None = 1_700_000_000_000.0,
    execute_side_effect=None,
):
    """Build a mock ARQ Redis pool supporting immediate WATCH reads and buffered MULTI/EXEC."""
    exists_map = exists_by_key or {}
    multi_flags = [False]
    multi_ops: list[tuple[str, str]] = []
    pipeline = Mock()
    pipeline.__aenter__ = AsyncMock(return_value=pipeline)
    pipeline.__aexit__ = AsyncMock(return_value=None)
    pipeline.watch = AsyncMock()

    def _begin_multi():
        multi_flags[0] = True
        multi_ops.clear()

    def _get_value(key: str):
        return lock_bytes if key.startswith("arq:in-progress:") else raw_job_bytes

    def _read_op(op_name: str, key: str):
        if multi_flags[0]:
            multi_ops.append((op_name, key))
            return pipeline
        if op_name == "zscore":
            return _resolved_value(zscore_value)
        return _resolved_value(exists_map.get(key, 0) if op_name == "exists" else _get_value(key))

    def _default_execute():
        ops = list(multi_ops)
        multi_flags[0] = False
        multi_ops.clear()
        if ops and all(op in {"exists", "get", "zscore"} for op, _key in ops):
            return [
                zscore_value if op == "zscore" else (exists_map.get(key, 0) if op == "exists" else _get_value(key))
                for op, key in ops
            ]
        return [1, 3]

    pipeline.multi = Mock(side_effect=_begin_multi)
    pipeline.get = Mock(side_effect=lambda key: _read_op("get", key))
    pipeline.exists = Mock(side_effect=lambda key: _read_op("exists", key))
    pipeline.zscore = Mock(side_effect=lambda _queue, job_id: _read_op("zscore", job_id))
    pipeline.execute = AsyncMock(side_effect=_default_execute if execute_side_effect is None else execute_side_effect)
    fake_redis = Mock()
    fake_redis.pipeline.return_value = pipeline
    fake_redis.aclose = AsyncMock()
    return fake_redis, pipeline


def _cleanup_deps(create_pool_fn, *, proof_by_field: dict | None = None) -> failed_arq.FailedWorkerArqDeps:
    resolved_proof = _worker_proof() if proof_by_field is None else proof_by_field
    return failed_arq.FailedWorkerArqDeps(
        resolve_identity=control_imports._arq_cleanup_identity,
        resolve_canonical_identity=control_imports._reconciliation_arq_identity,
        is_job_owned=control_imports._is_arq_job_owned_by_run,
        resolve_worker_proof=AsyncMock(return_value=resolved_proof),
        create_pool_fn=create_pool_fn,
        build_redis_settings_fn=control_imports.build_redis_settings,
        job_serializer=control_imports.serialize_job,
        job_deserializer=control_imports.deserialize_job,
    )


def _k8s_worker_once_job(
    *,
    target_job_id: str | None,
    worker_class: str = "process.EntityAddressUnified",
    command_mode: str = "worker-once",
    condition_type: str | None = "Failed",
    **job_options: object,
) -> dict:
    """Build a synthetic Kubernetes Job manifest for worker-once or burst tests."""
    active = int(job_options.get("active", 0))
    failed = job_options.get("failed", 1)
    succeeded = job_options.get("succeeded")
    condition_status = str(job_options.get("condition_status", "True"))
    uid = str(job_options.get("uid", "job-uid-0001"))
    name = str(job_options.get("name", "synthetic-worker-job"))
    run_id = job_options.get("run_id")
    include_pod_uid_env = bool(job_options.get("include_pod_uid_env", True))
    include_labels = bool(job_options.get("include_labels", True))
    command = (
        ["/opt/venv/bin/python", "/app/main.py", "worker-once", worker_class]
        if command_mode == "worker-once"
        else ["/opt/venv/bin/python", "/app/main.py", "worker", worker_class, "--burst"]
    )
    env_list: list[dict[str, object]] = []
    if target_job_id:
        env_list.append({"name": "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "value": target_job_id})
    effective_run_id = str(run_id) if run_id else None
    if effective_run_id is None and target_job_id and target_job_id.startswith("entity_address_unified_start_"):
        effective_run_id = target_job_id.removeprefix("entity_address_unified_start_")
    if effective_run_id:
        env_list.append({"name": "HLTHPRT_CONTROL_RUN_ID", "value": effective_run_id})
    if command_mode == "worker-once" and include_pod_uid_env:
        env_list.append({"name": "HLTHPRT_WORKER_POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}})
    conditions = [{"type": condition_type, "status": condition_status}] if condition_type else []
    status_by_field: dict[str, object] = {"active": active, "conditions": conditions}
    if failed is not None:
        status_by_field["failed"] = failed
    if succeeded is not None:
        status_by_field["succeeded"] = succeeded
    spec = control_workers._BY_WORKER_CLASS.get(worker_class)
    labels_by_key = (
        control_workers._kubernetes_selector_labels(spec, {"run_id": effective_run_id or ""})
        if include_labels and spec is not None
        else {}
    )
    metadata_by_field: dict[str, object] = {"name": name, "uid": uid}
    template_by_field: dict[str, object] = {
        "spec": {"containers": [{"name": "worker", "command": command, "env": env_list}]}
    }
    if labels_by_key:
        metadata_by_field["labels"] = dict(labels_by_key)
        template_by_field["metadata"] = {"labels": dict(labels_by_key)}
    return {"metadata": metadata_by_field, "spec": {"template": template_by_field}, "status": status_by_field}


def _k8s_worker_pod(
    *,
    target_job_id: str | None,
    worker_class: str = "process.EntityAddressUnified",
    command_mode: str = "worker-once",
    phase: str = "Failed",
    uid: str = _DEAD_POD_UID,
    run_id: str | None = None,
    include_pod_uid_env: bool = True,
) -> dict:
    command = (
        ["/opt/venv/bin/python", "/app/main.py", "worker-once", worker_class]
        if command_mode == "worker-once"
        else ["/opt/venv/bin/python", "/app/main.py", "worker", worker_class, "--burst"]
    )
    env_list: list[dict[str, object]] = (
        [{"name": "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "value": target_job_id}] if target_job_id else []
    )
    effective_run_id = run_id
    if effective_run_id is None and target_job_id and target_job_id.startswith("entity_address_unified_start_"):
        effective_run_id = target_job_id.removeprefix("entity_address_unified_start_")
    if effective_run_id:
        env_list.append({"name": "HLTHPRT_CONTROL_RUN_ID", "value": effective_run_id})
    if command_mode == "worker-once" and include_pod_uid_env:
        env_list.append({"name": "HLTHPRT_WORKER_POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}})
    return {
        "metadata": {"name": "synthetic-worker-pod", "uid": uid},
        "spec": {"containers": [{"name": "worker", "command": command, "env": env_list}]},
        "status": {"phase": phase},
    }


def _mock_k8s_inventory(monkeypatch, *, run_jobs, run_pods, class_jobs=None, class_pods=None, observed_timeouts=None):
    monkeypatch.setattr(control_workers, "_launcher_mode", lambda: "kubernetes")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    def fake_request(_method: str, path: str, *, timeout_seconds: float = 10.0):
        if observed_timeouts is not None:
            observed_timeouts.append(timeout_seconds)
        is_run_scoped = "run-id-hash" in path
        if "/jobs?" in path:
            return {"items": run_jobs if is_run_scoped else (run_jobs if class_jobs is None else class_jobs)}
        if "/pods?" in path:
            return {"items": run_pods if is_run_scoped else (run_pods if class_pods is None else class_pods)}
        raise AssertionError(f"unexpected Kubernetes path: {path}")

    monkeypatch.setattr(control_workers, "_kubernetes_request", fake_request)


def test_k8s_cleanup_proof_rejects_non_terminal_jobs(monkeypatch):
    """K8s proof fails closed on retry-in-progress failed counts, running pods, and deadline exhaustion."""
    target_job_id = "entity_address_unified_start_run_dead"
    eau_request_by_field = {
        "run_id": "run_dead",
        "importer": "entity-address-unified",
        "queue": "arq:EntityAddressUnified",
    }
    _mock_k8s_inventory(
        monkeypatch,
        run_jobs=[_k8s_worker_once_job(target_job_id=target_job_id, condition_type=None)],
        run_pods=[_k8s_worker_pod(target_job_id=target_job_id, phase="Failed")],
    )
    non_terminal = failed_arq.failed_worker_cleanup_proof(eau_request_by_field, target_job_id=target_job_id)
    assert non_terminal["stopped"] is False and non_terminal["can_delete_in_progress_lock"] is False

    _mock_k8s_inventory(
        monkeypatch,
        run_jobs=[_k8s_worker_once_job(target_job_id=target_job_id, condition_type="Failed")],
        run_pods=[_k8s_worker_pod(target_job_id=target_job_id, phase="Running")],
    )
    running_pod = failed_arq.failed_worker_cleanup_proof(eau_request_by_field, target_job_id=target_job_id)
    assert running_pod["stopped"] is False and running_pod["can_delete_in_progress_lock"] is False

    observed_timeouts: list[float] = []
    _mock_k8s_inventory(
        monkeypatch,
        run_jobs=[_k8s_worker_once_job(target_job_id=target_job_id, condition_type="Failed")],
        run_pods=[_k8s_worker_pod(target_job_id=target_job_id, phase="Failed")],
        observed_timeouts=observed_timeouts,
    )
    bounded = failed_arq.failed_worker_cleanup_proof(
        eau_request_by_field, target_job_id=target_job_id, timeout_seconds=1.5
    )
    assert bounded["can_delete_in_progress_lock"] is True and bounded["dead_pod_uids"] == [_DEAD_POD_UID]
    assert len(observed_timeouts) == 4 and all(0.0 < timeout <= 1.5 for timeout in observed_timeouts)


def test_k8s_cleanup_proof_enforces_worker_once_lock_isolation(monkeypatch):
    """Only isolated worker-once jobs with terminal pod UIDs and no active burst siblings may clear locks."""
    target_job_id = "entity_address_unified_start_run_dead"
    eau_request_by_field = {
        "run_id": "run_dead",
        "importer": "entity-address-unified",
        "queue": "arq:EntityAddressUnified",
    }
    dead_job = _k8s_worker_once_job(target_job_id=target_job_id, condition_type="Failed")
    dead_pod = _k8s_worker_pod(target_job_id=target_job_id, phase="Failed")
    sibling_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_other", active=1, condition_type=None
    )
    sibling_pod = _k8s_worker_pod(
        target_job_id="entity_address_unified_start_run_other", phase="Running", uid="pod-uid-sibling"
    )
    _mock_k8s_inventory(
        monkeypatch,
        run_jobs=[dead_job],
        run_pods=[dead_pod],
        class_jobs=[dead_job, sibling_job],
        class_pods=[dead_pod, sibling_pod],
    )
    isolated = failed_arq.failed_worker_cleanup_proof(eau_request_by_field, target_job_id=target_job_id)
    assert isolated["stopped"] is True and isolated["can_delete_in_progress_lock"] is True

    burst_job = _k8s_worker_once_job(target_job_id=None, command_mode="burst", active=1, condition_type=None)
    _mock_k8s_inventory(
        monkeypatch, run_jobs=[dead_job], run_pods=[dead_pod], class_jobs=[dead_job, burst_job], class_pods=[dead_pod]
    )
    with_burst = failed_arq.failed_worker_cleanup_proof(eau_request_by_field, target_job_id=target_job_id)
    assert with_burst["failed_terminal"] is True and with_burst["can_delete_in_progress_lock"] is False

    shared_request_by_field = {"run_id": "run_shared", "importer": "places-zcta", "queue": "arq:PlacesZcta"}
    _mock_k8s_inventory(
        monkeypatch,
        run_jobs=[
            _k8s_worker_once_job(
                target_job_id=None, worker_class="process.PlacesZcta", command_mode="burst", condition_type="Failed"
            )
        ],
        run_pods=[
            _k8s_worker_pod(target_job_id=None, worker_class="process.PlacesZcta", command_mode="burst", phase="Failed")
        ],
    )
    shared = failed_arq.failed_worker_cleanup_proof(
        shared_request_by_field, target_job_id="places_zcta_start_run_shared"
    )
    assert shared["failed_terminal"] is True and shared["can_delete_in_progress_lock"] is False


@pytest.mark.asyncio
async def test_k8s_retry_conditions_drive_reconciliation_and_replacement(monkeypatch):
    """Condition-first classification handles nonterminal retrying and Complete-after-retry."""
    run_by_field = _eau_run(run_id="run_retry_pending")
    target_job_id = run_by_field["metrics"]["job_id"]
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    eau_request_by_field = {"run_id": "run_retry_pending", "importer": "entity-address-unified"}
    retry_job_name = control_workers._worker_job_name(spec, eau_request_by_field)
    database = types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1)))
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_cleanup_failed_worker_arq_state", AsyncMock())
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    dead_pod = _k8s_worker_pod(target_job_id=target_job_id, phase="Failed")

    retry_job = _k8s_worker_once_job(target_job_id=target_job_id, condition_type=None, failed=1, name=retry_job_name)
    _mock_k8s_inventory(monkeypatch, run_jobs=[retry_job], run_pods=[dead_pod])
    retry_state = control_workers.worker_state(eau_request_by_field)["items"][0]
    assert retry_state["job_status"] == "retrying" and retry_state["running"] is False
    assert retry_state["terminal_failed"] is False
    assert (await control_imports._sync_terminal_worker_failure(run_by_field))["status"] == "running"
    database.execute.assert_not_awaited()
    delete_spy = Mock()
    monkeypatch.setattr(control_workers, "_delete_kubernetes_job", delete_spy)
    control_workers._delete_terminal_kubernetes_worker_jobs("synthetic-ns", spec, eau_request_by_field)
    delete_spy.assert_not_called()

    def retry_ensure_request(method: str, path: str, _body=None, **_kwargs):
        if method == "POST":
            raise control_workers._KubernetesApiError(409, "already exists")
        if method == "DELETE":
            raise AssertionError("retry-pending Job must not be deleted")
        return retry_job if f"/jobs/{retry_job_name}" in path else {"items": [retry_job]}

    monkeypatch.setattr(control_workers, "_kubernetes_request", retry_ensure_request)
    assert control_workers.ensure_worker(eau_request_by_field)["status"] == "already_running"

    complete_job = _k8s_worker_once_job(target_job_id=target_job_id, condition_type="Complete", succeeded=1, failed=1)
    _mock_k8s_inventory(monkeypatch, run_jobs=[complete_job], run_pods=[dead_pod])
    complete_state = control_workers.worker_state(eau_request_by_field)["items"][0]
    assert complete_state["job_status"] == "succeeded" and complete_state["terminal_failed"] is False
    assert (await control_imports._sync_terminal_worker_failure(run_by_field))["status"] == "running"
    control_workers._delete_terminal_kubernetes_worker_jobs("synthetic-ns", spec, eau_request_by_field)
    delete_spy.assert_called_once_with("synthetic-ns", "synthetic-worker-job", uid="job-uid-0001")


@pytest.mark.asyncio
async def test_k8s_failed_condition_without_counter_validates_pods_once(monkeypatch):
    """Failed=True with failed counter absent classifies failed, lists pods once, and reconciles DB."""
    run_by_field = _eau_run(run_id="run_failed_no_count")
    target_job_id = run_by_field["metrics"]["job_id"]
    database = types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1)))
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_cleanup_failed_worker_arq_state", AsyncMock())
    k8s_paths: list[str] = []
    failed_no_count_job = _k8s_worker_once_job(target_job_id=target_job_id, condition_type="Failed", failed=None)
    dead_pod = _k8s_worker_pod(target_job_id=target_job_id, phase="Failed")
    monkeypatch.setattr(control_workers, "_launcher_mode", lambda: "kubernetes")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    def single_pod_list_request(_method: str, path: str, **_kwargs):
        k8s_paths.append(path)
        return {"items": [failed_no_count_job] if "/jobs?" in path else [dead_pod]}

    monkeypatch.setattr(control_workers, "_kubernetes_request", single_pod_list_request)
    fake_redis, _pipe = _fake_redis_pool(
        raw_job_bytes=_serialized_job("run_failed_no_count"), lock_bytes=_DEAD_LOCK_BYTES
    )
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=fake_redis))
    assert (await control_imports._sync_terminal_worker_failure(run_by_field))["status"] == "failed"
    database.execute.assert_awaited_once()
    assert sum("/pods?" in path for path in k8s_paths) == 1


def test_k8s_eau_reuse_rejects_unverified_and_409_conflicts(monkeypatch):
    """Active bad EAU Jobs return purpose_mismatch and manifest injects downward-API pod UID."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    request_by_field = {"run_id": "run_a", "importer": "entity-address-unified"}
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    for bad_job in (
        _k8s_worker_once_job(target_job_id=None, command_mode="burst", active=1, condition_type=None, run_id="run_a"),
        _k8s_worker_once_job(target_job_id="entity_address_unified_start_run_b", active=1, condition_type=None),
        _k8s_worker_once_job(
            target_job_id="entity_address_unified_start_run_a",
            worker_class="process.Geo",
            active=1,
            condition_type=None,
        ),
        _k8s_worker_once_job(
            target_job_id="entity_address_unified_start_run_a",
            active=1,
            condition_type=None,
            include_pod_uid_env=False,
        ),
    ):
        monkeypatch.setattr(control_workers, "_kubernetes_request", lambda *_a, job=bad_job, **_k: {"items": [job]})
        outcome = control_workers.ensure_worker(request_by_field)
        assert outcome["status"] == "failed" and outcome["items"][0]["job_status"] == "purpose_mismatch"

    manifest = control_workers._worker_job_manifest(spec, request_by_field, "ghcr.io/example/healthcare-mrf-api:test")
    env_by_name = {entry["name"]: entry for entry in manifest["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env_by_name["HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"]["value"] == "entity_address_unified_start_run_a"
    assert env_by_name["HLTHPRT_WORKER_POD_UID"] == {
        "name": "HLTHPRT_WORKER_POD_UID",
        "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}},
    }


def _echo_wrapped_eau_job(expected_job_name: str) -> dict:
    job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
    )
    job["spec"]["template"]["spec"]["containers"][0]["command"] = [
        "/bin/echo",
        "main.py",
        "worker-once",
        "process.EntityAddressUnified",
    ]
    return job


def _invalid_eau_409_responses(expected_job_name: str) -> tuple[object, ...]:
    empty_status_by_field = {
        **_k8s_worker_once_job(
            target_job_id="entity_address_unified_start_run_a",
            active=0,
            failed=None,
            condition_type=None,
            name=expected_job_name,
        ),
        "status": {},
    }
    deleting_by_field = {
        **_k8s_worker_once_job(
            target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
        ),
        "metadata": {"name": expected_job_name, "uid": "del-uid", "deletionTimestamp": "2026-12-23T12:00:00Z"},
    }
    failure_target_by_field = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a",
        active=0,
        failed=1,
        condition_type="FailureTarget",
        name=expected_job_name,
    )
    python_config_by_field = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
    )
    python_config_by_field["spec"]["template"]["spec"]["containers"][0]["command"][0] = "/usr/bin/python3-config"
    wrong_class_by_field = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a",
        worker_class="process.Geo",
        active=1,
        condition_type=None,
        name=expected_job_name,
    )
    return (
        {},
        control_workers._KubernetesApiError(503, "lookup unavailable"),
        wrong_class_by_field,
        empty_status_by_field,
        deleting_by_field,
        failure_target_by_field,
        python_config_by_field,
        _echo_wrapped_eau_job(expected_job_name),
    )


def test_k8s_eau_409_conflict_verifies_exact_job(monkeypatch):
    """HTTP 409 fails on invalid/terminating/FailureTarget/python3-config Jobs."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    request_by_field = {"run_id": "run_a", "importer": "entity-address-unified"}
    expected_job_name = control_workers._worker_job_name(spec, request_by_field)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    for conflict_response in _invalid_eau_409_responses(expected_job_name):

        def conflict_request(method: str, path: str, _body=None, resp=conflict_response, **_kwargs):
            if method == "POST":
                raise control_workers._KubernetesApiError(409, "already exists")
            if f"/jobs/{expected_job_name}" in path:
                if isinstance(resp, Exception):
                    raise resp
                return resp
            return {"items": []}

        monkeypatch.setattr(control_workers, "_kubernetes_request", conflict_request)
        assert control_workers.ensure_worker(request_by_field)["status"] == "failed"


def _owned_pod_case(pod_uid: str, owner_uid: str, *, deleting: bool = False) -> dict[str, object]:
    meta_by_field: dict[str, object] = {
        "uid": pod_uid,
        "ownerReferences": [{"controller": True, "uid": owner_uid}],
    }
    if deleting:
        meta_by_field["deletionTimestamp"] = "2026-12-23T12:00:00Z"
    return {"metadata": meta_by_field, "status": {"phase": "Running"}}


def test_k8s_eau_409_pod_owner_uid_and_failure_target(monkeypatch):
    """HTTP 409 requires a non-deleting controller-owned Pod; FailureTarget+Failed stays terminal failed."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    request_by_field = {"run_id": "run_a", "importer": "entity-address-unified"}
    expected_job_name = control_workers._worker_job_name(spec, request_by_field)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    empty_job_by_field = {
        **_k8s_worker_once_job(
            target_job_id="entity_address_unified_start_run_a",
            active=0,
            failed=None,
            condition_type=None,
            name=expected_job_name,
            uid="job-uid-live",
        ),
        "status": {},
    }
    pod_cases = (
        (_owned_pod_case("p1", "job-uid-old"), "failed"),
        (_owned_pod_case("p2", "job-uid-live", deleting=True), "failed"),
        (_owned_pod_case("p3", "job-uid-live"), "already_running"),
    )
    for pod_entry, expected_status in pod_cases:

        def pod_conflict_request(method: str, path: str, _body=None, pod=pod_entry, **_kwargs):
            if method == "POST":
                raise control_workers._KubernetesApiError(409, "already exists")
            if f"/jobs/{expected_job_name}" in path:
                return empty_job_by_field
            return {"items": [pod]} if "/pods?" in path else {"items": []}

        monkeypatch.setattr(control_workers, "_kubernetes_request", pod_conflict_request)
        assert control_workers.ensure_worker(request_by_field)["status"] == expected_status

    terminal_ft_job_by_field = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", condition_type="Failed", name=expected_job_name
    )
    terminal_ft_job_by_field["status"]["conditions"].insert(0, {"type": "FailureTarget", "status": "True"})
    job_status, is_running = control_workers._classify_kubernetes_job_status(
        [terminal_ft_job_by_field], active=0, succeeded=0, failed=1
    )
    assert job_status == "failed" and is_running is False


@pytest.mark.asyncio
async def test_k8s_legacy_burst_eau_job_reconciles_and_relaunches(monkeypatch):
    """Terminal legacy --burst EAU Jobs defer on live b'1' or Redis errors and reconcile once clear."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    request_by_field = {"run_id": "run_a", "importer": "entity-address-unified"}
    expected_job_name = control_workers._worker_job_name(spec, request_by_field)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    legacy_dead_job = _k8s_worker_once_job(
        target_job_id=None,
        command_mode="burst",
        condition_type="Failed",
        run_id="run_a",
        name=expected_job_name,
        uid="legacy-uid-1",
    )
    exact_active_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
    )
    legacy_dead_pod = _k8s_worker_pod(
        target_job_id=None, command_mode="burst", phase="Failed", uid="legacy-pod-1", run_id="run_a"
    )
    deleted_uids: list[str] = []
    posted_jobs: list[dict] = []

    def legacy_request(method: str, path: str, body=None, **_kwargs):
        if method == "DELETE":
            deleted_uids.append(str((body or {}).get("preconditions", {}).get("uid")))
            return {}
        if method == "POST":
            posted_jobs.append(body)
            return {}
        return (
            {"items": [legacy_dead_pod]}
            if "/pods?" in path
            else {"items": [exact_active_job] if posted_jobs else [legacy_dead_job]}
        )

    monkeypatch.setattr(control_workers, "_kubernetes_request", legacy_request)
    legacy_run = _eau_run(run_id="run_a", worker_pod_uid=None)
    database = types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1)))
    monkeypatch.setattr(control_imports, "db", database)

    locked_redis, _ = _fake_redis_pool(raw_job_bytes=_serialized_job("run_a"), lock_bytes=b"1")
    locked_redis.get, locked_redis.exists = AsyncMock(return_value=b"1"), AsyncMock(return_value=0)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=locked_redis))
    assert (await control_imports._sync_terminal_worker_failure(legacy_run))["status"] == "running"
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(side_effect=ConnectionRefusedError("down")))
    assert (await control_imports._sync_terminal_worker_failure(legacy_run))["status"] == "running"
    database.execute.assert_not_awaited()

    clear_redis, _ = _fake_redis_pool(raw_job_bytes=_serialized_job("run_a"), lock_bytes=None)
    clear_redis.get, clear_redis.exists = AsyncMock(return_value=None), AsyncMock(return_value=0)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=clear_redis))
    assert (await control_imports._sync_terminal_worker_failure(legacy_run))["status"] == "failed"
    database.execute.assert_awaited_once()
    assert control_workers.ensure_worker(request_by_field)["status"] == "failed" and deleted_uids == []


def test_k8s_completed_legacy_burst_eau_job_is_replaced(monkeypatch):
    """Completed legacy --burst EAU Jobs can still be replaced by a targeted worker-once Job."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    request_by_field = {"run_id": "run_a", "importer": "entity-address-unified"}
    expected_job_name = control_workers._worker_job_name(spec, request_by_field)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    legacy_done_job = _k8s_worker_once_job(
        target_job_id=None,
        command_mode="burst",
        condition_type="Complete",
        failed=0,
        succeeded=1,
        run_id="run_a",
        name=expected_job_name,
        uid="legacy-uid-done",
    )
    exact_active_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
    )
    legacy_done_pod = _k8s_worker_pod(
        target_job_id=None, command_mode="burst", phase="Succeeded", uid="legacy-pod-2", run_id="run_a"
    )
    deleted_uids: list[str] = []
    posted_jobs: list[dict] = []

    def completed_legacy_request(method: str, path: str, body=None, **_kwargs):
        if method == "DELETE":
            deleted_uids.append(str((body or {}).get("preconditions", {}).get("uid")))
            return {}
        if method == "POST":
            posted_jobs.append(body)
            return {}
        return (
            {"items": [legacy_done_pod]}
            if "/pods?" in path
            else {"items": [exact_active_job] if posted_jobs else [legacy_done_job]}
        )

    monkeypatch.setattr(control_workers, "_kubernetes_request", completed_legacy_request)
    assert control_workers.ensure_worker(request_by_field)["status"] == "started" and deleted_uids == [
        "legacy-uid-done"
    ]


@pytest.mark.asyncio
async def test_entity_address_unified_guarded_admission_rejects_and_launches(monkeypatch, tmp_path):
    """Guarded admission rejects missing/mismatched identities and launches canonical admitted runs."""
    real_ensure_worker = control_workers.ensure_worker
    real_start_process = control_workers._start_process
    start_spy = Mock(side_effect=AssertionError("must not start"))
    monkeypatch.setattr(control_workers, "_launcher_mode", lambda: "process")
    monkeypatch.setattr(control_workers, "_start_process", start_spy)

    missing_run = await control_workers.guarded_ensure_worker({"importer": "entity-address-unified"})
    assert missing_run["status"] == "failed" and "run_id" in missing_run["message"]

    conflict_job = await control_workers.guarded_ensure_worker(
        {"importer": "entity-address-unified", "run_id": "run_a", "job_id": "entity_address_unified_start_run_b"}
    )
    assert conflict_job["status"] == "failed" and "conflicts" in conflict_job["message"]

    # Mismatched persisted job_id in DB run must fail inside real ensure_worker without starting a process.
    bad_run = _eau_run(run_id="run_a", status="queued")
    bad_run["metrics"]["job_id"] = "entity_address_unified_start_run_other"
    monkeypatch.setattr(control_imports, "get_import_run", AsyncMock(return_value=bad_run))
    monkeypatch.setattr(control_workers, "admit_existing_outer_run_action", AsyncMock(return_value=bad_run))
    monkeypatch.setattr(control_workers, "ensure_worker", real_ensure_worker)
    mismatched = await control_workers.guarded_ensure_worker({"importer": "entity-address-unified", "run_id": "run_a"})
    assert mismatched["status"] == "failed"
    assert "requires exact admitted job" in mismatched["items"][0]["message"]
    start_spy.assert_not_called()

    # Valid admitted run launches worker-once with the canonical target job_id.
    good_run = _eau_run(run_id="run_ok", status="queued")
    captured_by_field: dict[str, object] = {}

    class FakeProcess:
        pid = 4100

    monkeypatch.setenv("HLTHPRT_WORKER_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("HLTHPRT_WORKER_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setattr(control_imports, "get_import_run", AsyncMock(return_value=good_run))
    monkeypatch.setattr(control_workers, "admit_existing_outer_run_action", AsyncMock(return_value=good_run))
    monkeypatch.setattr(control_workers, "_start_process", real_start_process)
    monkeypatch.setattr(
        control_workers.subprocess,
        "Popen",
        lambda cmd, *, env, **_k: captured_by_field.update(cmd=cmd, env=env) or FakeProcess(),
    )
    monkeypatch.setattr(control_workers, "_is_pid_running", lambda pid: pid == 4100)
    monkeypatch.setattr(control_workers, "_is_pid_spec_match", lambda pid, _s: pid == 4100)
    monkeypatch.setattr(
        control_workers, "_is_pid_target_match", lambda pid, tgt, **_k: pid == 4100 and tgt.endswith("run_ok")
    )
    monkeypatch.setattr(control_workers, "_find_running_target_pid", lambda _s, _t: None)
    launched = await control_workers.guarded_ensure_worker({"importer": "entity-address-unified", "run_id": "run_ok"})
    assert launched["status"] == "started"
    assert captured_by_field["cmd"][-2:] == ["worker-once", "process.EntityAddressUnified"]
    assert captured_by_field["env"]["HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"] == "entity_address_unified_start_run_ok"


def test_local_process_target_match_fails_closed_and_isolates_runs(monkeypatch, tmp_path):
    """_is_pid_target_match rejects ps errors, burst commands, wrong classes, conflicting env, and isolates runs."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    monkeypatch.setattr(control_workers.subprocess, "check_output", Mock(side_effect=OSError("ps failed")))
    assert control_workers._is_pid_target_match(3101, "job_a", spec=spec) is False
    monkeypatch.setattr(control_workers.subprocess, "check_output", Mock(return_value="/opt/venv/bin/python main.py"))
    assert control_workers._is_pid_target_match(3101, "job_a", spec=spec) is False
    for rejected_cmdline in (
        "python main.py worker process.EntityAddressUnified --burst HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=job_b",
        "python main.py worker-once process.EntityAddressUnified --burst HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=job_b",
        "python main.py worker-once process.Geo HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=job_b",
        "python main.py worker-once process.EntityAddressUnified HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=job_a HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=job_b",
    ):
        monkeypatch.setattr(control_workers.subprocess, "check_output", Mock(return_value=rejected_cmdline))
        assert control_workers._is_pid_target_match(3101, "job_b", spec=spec) is False
    monkeypatch.setattr(
        control_workers.subprocess,
        "check_output",
        Mock(
            return_value="python main.py worker-once process.EntityAddressUnified HLTHPRT_WORKER_ONCE_TARGET_JOB_ID=job_b"
        ),
    )
    assert control_workers._is_pid_target_match(3101, "job_a", spec=spec) is False
    assert control_workers._is_pid_target_match(3101, "job_b", spec=spec) is True

    started_pids = iter((3101, 3102))
    env_by_pid: dict[int, str] = {}

    class FakeProcess:
        def __init__(self, pid: int):
            self.pid = pid

    monkeypatch.setenv("HLTHPRT_WORKER_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("HLTHPRT_WORKER_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setattr(control_workers, "_launcher_mode", lambda: "process")

    def fake_popen(_cmd, *, env, **_kwargs):
        pid = next(started_pids)
        env_by_pid[pid] = (
            f"python main.py worker-once process.EntityAddressUnified HLTHPRT_WORKER_ONCE_TARGET_JOB_ID={env['HLTHPRT_WORKER_ONCE_TARGET_JOB_ID']}"
        )
        return FakeProcess(pid)

    monkeypatch.setattr(control_workers.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(control_workers, "_is_pid_running", lambda pid: pid in env_by_pid)
    monkeypatch.setattr(control_workers, "_is_pid_spec_match", lambda pid, _spec: pid in env_by_pid)
    monkeypatch.setattr(
        control_workers.subprocess,
        "check_output",
        lambda cmd, **_k: env_by_pid.get(int(cmd[3]), "") if "-p" in cmd else "",
    )

    first = control_workers.ensure_worker({"importer": "entity-address-unified", "run_id": "run_local_a"})
    second_same = control_workers.ensure_worker({"importer": "entity-address-unified", "run_id": "run_local_a"})
    second_other = control_workers.ensure_worker({"importer": "entity-address-unified", "run_id": "run_local_b"})
    assert (
        first["status"] == "started"
        and second_same["status"] == "already_running"
        and second_other["status"] == "started"
    )


@pytest.mark.asyncio
async def test_cleanup_refuses_unproven_or_wrong_owner_in_progress_lock(monkeypatch):
    """Unstamped b'1' locks return unproven (600s cooldown) and wrong UIDs return mismatch (30s cooldown)."""
    clock_by_name = {"now": 500.0}
    monkeypatch.setattr(failed_arq, "_monotonic_now", lambda: clock_by_name["now"])
    run_by_field = _eau_run(status="failed", error={"code": "worker_job_failed", "message": "failed"})
    worker_status = _failed_worker_status()

    for raw_job_bytes in (_serialized_job(run_by_field["run_id"]), None):
        for lock_bytes, proof_by_field, expected_reason, expected_cooldown in (
            (b"1", _worker_proof(can_delete_lock=True), "in_progress_lock_owner_unproven", 600.0),
            (
                b"k8s-pod-uid:pod-uid-other-live",
                _worker_proof(can_delete_lock=True, dead_pod_uids=[_DEAD_POD_UID]),
                "in_progress_lock_owner_mismatch",
                30.0,
            ),
            (_DEAD_LOCK_BYTES, _worker_proof(can_delete_lock=False), "in_progress_lock_owner_unproven", 600.0),
        ):
            failed_arq.reset_cleanup_recovery_cache()
            fake_redis, pipe = _fake_redis_pool(raw_job_bytes=raw_job_bytes, lock_bytes=lock_bytes)
            outcome = await failed_arq.cleanup_failed_worker_arq_state(
                run_by_field,
                worker_status=worker_status,
                failed_item=worker_status["items"][0],
                has_cms_attempt=False,
                deps=_cleanup_deps(AsyncMock(return_value=fake_redis), proof_by_field=proof_by_field),
            )
            assert outcome["removed"] is False and outcome["reason"] == expected_reason
            assert failed_arq._RETRY_AFTER_BY_RUN[run_by_field["run_id"]] == pytest.approx(500.0 + expected_cooldown)
            pipe.multi.assert_not_called()
            pipe.zrem.assert_not_called()
            pipe.delete.assert_not_called()
            fake_redis.aclose.assert_awaited_once_with(close_connection_pool=True)


@pytest.mark.asyncio
async def test_cleanup_arms_watch_before_collecting_worker_proof(monkeypatch):
    """WATCH runs before K8s proof and removes a proven dead-pod lock atomically."""
    run_by_field = _eau_run()
    worker_status = _failed_worker_status(pod_uid_ownership_required=True)
    job_id = run_by_field["metrics"]["job_id"]
    call_events: list[str] = []
    fake_redis, pipe = _fake_redis_pool(
        raw_job_bytes=_serialized_job(run_by_field["run_id"]),
        lock_bytes=_DEAD_LOCK_BYTES,
    )

    async def record_watch(*_keys):
        call_events.append("watch")

    async def record_proof(*_args, **_kwargs):
        call_events.append("proof")
        return _worker_proof(can_delete_lock=True)

    pipe.watch = AsyncMock(side_effect=record_watch)
    database = types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1)))
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=worker_status))
    monkeypatch.setattr(failed_arq, "resolve_failed_worker_proof", AsyncMock(side_effect=record_proof))
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=fake_redis))

    synced_run = await control_imports._sync_terminal_worker_failure(run_by_field)
    assert synced_run["status"] == "failed" and call_events == ["watch", "watch", "proof"]
    pipe.zrem.assert_called_once_with("arq:EntityAddressUnified", job_id)
    pipe.delete.assert_called_once_with(f"arq:job:{job_id}", f"arq:retry:{job_id}", f"arq:in-progress:{job_id}")


@pytest.mark.asyncio
async def test_cleanup_rejects_proof_exceeding_deadline_before_multi(monkeypatch):
    """Exhausting the proof deadline during the final Kubernetes call rejects before MULTI/EXEC."""
    worker_status = _failed_worker_status()
    clock_by_name = {"now": 100.0}
    monkeypatch.setattr(failed_arq, "_monotonic_now", lambda: clock_by_name["now"])
    late_redis, late_pipe = _fake_redis_pool(
        raw_job_bytes=_serialized_job("run_late_proof"), lock_bytes=_DEAD_LOCK_BYTES
    )

    async def slow_proof_exceeding_budget(*_args, **_kwargs):
        clock_by_name["now"] = 103.5
        return _worker_proof(can_delete_lock=True)

    late_run = _eau_run(
        run_id="run_late_proof", status="failed", error={"code": "worker_job_failed", "message": "failed"}
    )
    late_deps = failed_arq.FailedWorkerArqDeps(
        resolve_identity=control_imports._arq_cleanup_identity,
        resolve_canonical_identity=control_imports._reconciliation_arq_identity,
        is_job_owned=control_imports._is_arq_job_owned_by_run,
        resolve_worker_proof=slow_proof_exceeding_budget,
        create_pool_fn=AsyncMock(return_value=late_redis),
        build_redis_settings_fn=control_imports.build_redis_settings,
        job_serializer=control_imports.serialize_job,
        job_deserializer=control_imports.deserialize_job,
    )
    late_outcome = await failed_arq.cleanup_failed_worker_arq_state(
        late_run,
        worker_status=worker_status,
        failed_item=worker_status["items"][0],
        has_cms_attempt=False,
        deps=late_deps,
        timeout_seconds=3.0,
    )
    assert late_outcome["removed"] is False and late_outcome["reason"] == "TimeoutError"
    late_pipe.multi.assert_not_called()


@pytest.mark.asyncio
async def test_cleanup_removes_expired_payload_for_proven_dead_pod_lock():
    """Expired payload with matching dead pod UID lock removes canonical ZSET and dead lock."""
    expired_run = _eau_run(
        run_id="run_eau_expired", status="failed", error={"code": "worker_job_failed", "message": "failed"}
    )
    expired_job_id = expired_run["metrics"]["job_id"]
    worker_status = _failed_worker_status()
    exp_redis, exp_pipe = _fake_redis_pool(
        raw_job_bytes=None,
        lock_bytes=_DEAD_LOCK_BYTES,
        zscore_value=1_700_000_000_000.0,
        execute_side_effect=[[1, 1]],
    )
    outcome = await failed_arq.cleanup_failed_worker_arq_state(
        expired_run,
        worker_status=worker_status,
        failed_item=worker_status["items"][0],
        has_cms_attempt=False,
        deps=_cleanup_deps(AsyncMock(return_value=exp_redis), proof_by_field=_worker_proof(can_delete_lock=True)),
    )
    assert outcome["removed"] is True and outcome["payload_absent"] is True
    exp_pipe.zrem.assert_called_once_with("arq:EntityAddressUnified", expired_job_id)
    exp_pipe.delete.assert_called_once_with(f"arq:retry:{expired_job_id}", f"arq:in-progress:{expired_job_id}")
    exp_redis.aclose.assert_awaited_once_with(close_connection_pool=True)


@pytest.mark.asyncio
async def test_cleanup_fails_closed_on_incomplete_status_and_errors():
    """Incomplete status fields, non-terminal proof, and Redis timeouts never raise."""
    failed_run = _eau_run(status="failed", error={"code": "worker_job_failed", "message": "failed"})
    create_pool_spy = AsyncMock()
    ineligible_cases = [
        (_failed_worker_status(omit_activity_fields=True), False),
        (_failed_worker_status(active_jobs="0"), False),
        (_failed_worker_status(running=None), False),
        (_failed_worker_status(queue="arq:EntityAddressUnified_finish"), False),
        (_failed_worker_status(extra_items=[{"running": True, "active_jobs": 1}]), False),
        (_failed_worker_status(), True),
    ]
    for status_by_field, is_cms in ineligible_cases:
        outcome = await failed_arq.cleanup_failed_worker_arq_state(
            failed_run,
            worker_status=status_by_field,
            failed_item=status_by_field["items"][0],
            has_cms_attempt=is_cms,
            deps=_cleanup_deps(create_pool_spy),
        )
        assert outcome["skipped"] is True
    create_pool_spy.assert_not_awaited()

    fake_redis, pipe = _fake_redis_pool(raw_job_bytes=_serialized_job(failed_run["run_id"]))
    unproven = await failed_arq.cleanup_failed_worker_arq_state(
        failed_run,
        worker_status=_failed_worker_status(),
        failed_item=_failed_worker_status()["items"][0],
        has_cms_attempt=False,
        deps=_cleanup_deps(AsyncMock(return_value=fake_redis), proof_by_field=_worker_proof(failed_terminal=False)),
    )
    assert unproven["skipped"] is True
    pipe.multi.assert_not_called()

    async def slow_pool(*_args, **_kwargs):
        await asyncio.sleep(0.5)

    timed_out = await failed_arq.cleanup_failed_worker_arq_state(
        failed_run,
        worker_status=_failed_worker_status(),
        failed_item=_failed_worker_status()["items"][0],
        has_cms_attempt=False,
        deps=_cleanup_deps(slow_pool),
        timeout_seconds=0.02,
    )
    assert timed_out["removed"] is False and timed_out["reason"] == "TimeoutError"


@pytest.mark.asyncio
async def test_recovery_reserves_cooldown_for_missing_job_errors_and_concurrency(monkeypatch):
    """Cooldown applies before the first K8s lookup across missing Jobs, API errors, and concurrent reads."""
    now_utc = dt.datetime(2026, 12, 23, 12, 0, 0, tzinfo=dt.UTC)
    clock_by_name = {"now": 1000.0}
    monkeypatch.setattr(failed_arq, "_monotonic_now", lambda: clock_by_name["now"])
    monkeypatch.setattr(failed_arq, "is_kubernetes_cleanup_available", lambda: True)
    monkeypatch.setattr(control_imports, "utc_now", lambda: now_utc)

    missing_run = _eau_run(
        run_id="run_missing_job",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )
    missing_spy = AsyncMock(return_value={"status": "missing", "items": [{"job_status": "missing"}]})
    monkeypatch.setattr(control_imports, "_active_worker_state", missing_spy)
    for _ in range(4):
        await control_imports._sync_terminal_worker_failure(missing_run)
    assert missing_spy.await_count == 1

    err_run = _eau_run(
        run_id="run_k8s_err",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )
    err_spy = AsyncMock(side_effect=RuntimeError("apiserver down"))
    monkeypatch.setattr(control_imports, "_active_worker_state", err_spy)
    for _ in range(4):
        await control_imports._sync_terminal_worker_failure(err_run)
    assert err_spy.await_count == 1

    conc_run = _eau_run(
        run_id="run_concurrent_reads",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )
    lookup_gate = asyncio.Event()
    started_lookups: list[str] = []

    async def slow_status(_run):
        started_lookups.append("lookup")
        await lookup_gate.wait()
        return {"status": "missing", "items": [{"job_status": "missing"}]}

    monkeypatch.setattr(control_imports, "_active_worker_state", slow_status)
    task_one = asyncio.create_task(control_imports._sync_terminal_worker_failure(conc_run))
    task_two = asyncio.create_task(control_imports._sync_terminal_worker_failure(conc_run))
    await asyncio.sleep(0.02)
    lookup_gate.set()
    await asyncio.gather(task_one, task_two)
    assert len(started_lookups) == 1


@pytest.mark.asyncio
async def test_recovery_skips_cms_early_and_caps_total_budget(monkeypatch):
    """Recovery skips CMS exclusions before external calls and caps lookup + cleanup under one deadline."""
    now_utc = dt.datetime(2026, 12, 23, 12, 0, 0, tzinfo=dt.UTC)
    clock_by_name = {"now": 1000.0}
    monkeypatch.setattr(failed_arq, "_monotonic_now", lambda: clock_by_name["now"])
    monkeypatch.setattr(failed_arq, "is_kubernetes_cleanup_available", lambda: True)

    cms_run = _eau_run(
        run_id="run_cms_skip",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )
    cms_fetch_spy = AsyncMock()
    await failed_arq.recover_failed_worker_arq_state(
        cms_run,
        now_utc=now_utc,
        is_cms_run=lambda _candidate: True,
        fetch_worker_status=cms_fetch_spy,
        select_failed_entry=lambda _status: None,
        cleanup_fn=AsyncMock(),
    )
    cms_fetch_spy.assert_not_awaited()

    budget_run = _eau_run(
        run_id="run_budget_cap",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )
    observed_cleanup_timeouts: list[float] = []

    async def bounded_fetch(_candidate, *, timeout_seconds: float):
        assert 0.0 < timeout_seconds <= 2.0
        clock_by_name["now"] += 1.25
        return _failed_worker_status()

    async def bounded_cleanup(_candidate, *, timeout_seconds: float, **_kwargs):
        observed_cleanup_timeouts.append(timeout_seconds)
        return {"redis": True, "removed": False, "deleted_keys": 0}

    await failed_arq.recover_failed_worker_arq_state(
        budget_run,
        now_utc=now_utc,
        is_cms_run=lambda _candidate: False,
        fetch_worker_status=bounded_fetch,
        select_failed_entry=control_imports._failed_worker_state_item,
        cleanup_fn=bounded_cleanup,
        timeout_seconds=2.0,
    )
    assert len(observed_cleanup_timeouts) == 1 and observed_cleanup_timeouts[0] == pytest.approx(0.75)


@pytest.mark.asyncio
async def test_failed_run_cleanup_recovers_after_transient_redis_error(monkeypatch):
    """A transient Redis outage retries after cooldown and suppresses further checks once confirmed clean."""
    now_utc = dt.datetime(2026, 12, 23, 12, 0, 0, tzinfo=dt.UTC)
    recent_failed = _eau_run(
        run_id="run_eau_recover",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )
    old_failed = _eau_run(
        run_id="run_eau_ancient",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(hours=25)).isoformat(),
    )
    assert failed_arq.should_retry_failed_cleanup(old_failed, now_utc=now_utc) is False

    clock_by_name = {"now": 1000.0}
    monkeypatch.setattr(failed_arq, "_monotonic_now", lambda: clock_by_name["now"])
    monkeypatch.setattr(failed_arq, "is_kubernetes_cleanup_available", lambda: True)
    monkeypatch.setattr(control_imports, "utc_now", lambda: now_utc)
    worker_state_spy = AsyncMock(return_value=_failed_worker_status())
    monkeypatch.setattr(control_imports, "_active_worker_state", worker_state_spy)
    monkeypatch.setattr(failed_arq, "resolve_failed_worker_proof", AsyncMock(return_value=_worker_proof()))

    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(side_effect=ConnectionRefusedError("down")))
    await control_imports._sync_terminal_worker_failure(recent_failed)
    assert worker_state_spy.await_count == 1

    clock_by_name["now"] = 1010.0
    await control_imports._sync_terminal_worker_failure(recent_failed)
    assert worker_state_spy.await_count == 1

    clock_by_name["now"] = 1040.0
    fake_redis, _pipe = _fake_redis_pool(
        raw_job_bytes=_serialized_job(recent_failed["run_id"]), lock_bytes=_DEAD_LOCK_BYTES
    )
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=fake_redis))
    await control_imports._sync_terminal_worker_failure(recent_failed)
    assert worker_state_spy.await_count == 2

    clock_by_name["now"] = 2000.0
    await control_imports._sync_terminal_worker_failure(recent_failed)
    assert worker_state_spy.await_count == 2


@pytest.mark.asyncio
async def test_remove_queued_job_closes_pool_on_success_and_error(monkeypatch):
    """_remove_queued_job always closes its Redis pool."""
    run_by_field = _eau_run()
    fake_redis, _pipe = _fake_redis_pool(raw_job_bytes=_serialized_job(run_by_field["run_id"]))
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=fake_redis))
    ok = await control_imports._remove_queued_job(run_by_field)
    assert ok["removed"] is True
    fake_redis.aclose.assert_awaited_once_with(close_connection_pool=True)

    err_redis, _err_pipe = _fake_redis_pool(
        raw_job_bytes=_serialized_job(run_by_field["run_id"]),
        execute_side_effect=WatchError("race"),
    )
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=err_redis))
    conflict = await control_imports._remove_queued_job(run_by_field)
    assert conflict["removed"] is False
    err_redis.aclose.assert_awaited_once_with(close_connection_pool=True)


@asynccontextmanager
async def _isolated_import_run_schema(monkeypatch):
    """Create an isolated temporary schema on a verified disposable test DB without touching global db."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("PostgreSQL test DSN is not configured")
    parsed_url = make_url(dsn)
    if "test" not in str(parsed_url.database or "").lower():
        pytest.skip("PostgreSQL test DSN must target a disposable *test* database")
    monkeypatch.delenv("HLTHPRT_DB_DATABASE_OVERRIDE", raising=False)
    isolated_db = database_for_dsn(dsn)
    schema_name = f"fail_fence_{uuid4().hex[:10]}"
    orig_schema = ImportRun.__table__.schema or "mrf"
    try:
        async with isolated_db.engine.begin() as conn:
            effective_db = str(await conn.scalar(text("SELECT current_database()")) or "")
            assert "test" in effective_db.lower(), f"Refusing DDL on non-test database: {effective_db}"
            await conn.execute(text(f'CREATE SCHEMA "{schema_name}"'))
        translated_engine = isolated_db.engine.execution_options(schema_translate_map={orig_schema: schema_name})
        isolated_db.session_factory = async_sessionmaker(translated_engine, expire_on_commit=False)
        async with translated_engine.begin() as conn:
            await conn.run_sync(lambda sync_conn: ImportRun.__table__.create(sync_conn, checkfirst=True))
        monkeypatch.setattr(control_imports, "db", isolated_db)
        yield isolated_db
    finally:
        async with isolated_db.engine.begin() as conn:
            effective_db = str(await conn.scalar(text("SELECT current_database()")) or "")
            if "test" in effective_db.lower():
                await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
        await isolated_db.disconnect()


async def _insert_running_import_row(isolated_db, run_id: str, importer: str, family: str, progress_by_field: dict):
    now = control_imports.utc_now()
    await isolated_db.execute(
        control_imports.insert(ImportRun).values(
            run_id=run_id,
            engine=control_imports.ENGINE_NAME,
            importer=importer,
            family=family,
            status="running",
            params={},
            metrics={},
            progress=progress_by_field,
            created_at=now,
            heartbeat_at=now,
        )
    )


@pytest.mark.asyncio
async def test_postgres_get_import_run_ignores_live_overlay_in_fence(monkeypatch):
    """Real PostgreSQL: overlaid Redis live progress never blocks legitimate failure sync."""
    monkeypatch.setattr(control_imports, "_cleanup_failed_worker_arq_state", AsyncMock())
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=_failed_worker_status()))
    clear_redis, _clear_pipe = _fake_redis_pool(raw_job_bytes=None, lock_bytes=None)
    clear_redis.get = AsyncMock(return_value=None)
    clear_redis.exists = AsyncMock(return_value=0)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=clear_redis))
    monkeypatch.setattr(
        control_imports,
        "read_live_progress",
        lambda rid: {
            "run_id": rid,
            "status": "running",
            "attempt_id": rid,
            "attempt_started_at": "2026-12-23T09:00:00+00:00",
            "updated_at": dt.datetime.now(dt.UTC).isoformat(),
        },
    )
    async with _isolated_import_run_schema(monkeypatch) as isolated_db:
        await _insert_running_import_row(isolated_db, "run_mrf_live_overlay", "mrf", "mrf", {})
        synced_mrf = await control_imports.get_import_run("run_mrf_live_overlay")
        assert synced_mrf is not None and synced_mrf["status"] == "failed"

        await _insert_running_import_row(
            isolated_db,
            "run_eau_stale_live",
            "entity-address-unified",
            "provider",
            {"attempt_id": "a2", "attempt_started_at": "2026-12-23T09:05:00+00:00"},
        )
        synced_a2 = await control_imports.get_import_run("run_eau_stale_live")
        assert synced_a2 is not None and synced_a2["status"] == "failed"


@pytest.mark.asyncio
async def test_postgres_same_status_attempt_race_updates_zero_rows(monkeypatch):
    """Real PostgreSQL: stale observations (None->a2 and a1->a2) cannot overwrite a newer running attempt."""
    cleanup_spy = AsyncMock()
    monkeypatch.setattr(control_imports, "_cleanup_failed_worker_arq_state", cleanup_spy)
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=_failed_worker_status()))
    clear_redis, _clear_pipe = _fake_redis_pool(raw_job_bytes=None, lock_bytes=None)
    clear_redis.get = AsyncMock(return_value=None)
    clear_redis.exists = AsyncMock(return_value=0)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=clear_redis))
    monkeypatch.setattr(control_imports, "read_live_progress", lambda _rid: None)
    async with _isolated_import_run_schema(monkeypatch) as isolated_db:
        await _insert_running_import_row(
            isolated_db,
            "run_same_status_race",
            "entity-address-unified",
            "provider",
            {"attempt_id": "a2", "attempt_started_at": "2026-12-23T09:10:00+00:00"},
        )
        stale_none = _eau_run(run_id="run_same_status_race", status="running", attempt_id=None, attempt_started_at=None)
        raced_none = await control_imports._sync_terminal_worker_failure(stale_none)
        assert raced_none["status"] == "running" and raced_none["progress"]["attempt_id"] == "a2"

        stale_a1 = _eau_run(
            run_id="run_same_status_race",
            status="running",
            attempt_id="a1",
            attempt_started_at="2026-12-23T09:00:00+00:00",
        )
        raced_a1 = await control_imports._sync_terminal_worker_failure(stale_a1)
        assert raced_a1["status"] == "running" and raced_a1["progress"]["attempt_id"] == "a2"
        cleanup_spy.assert_not_awaited()
        stored = (
            await isolated_db.execute(select(ImportRun).where(ImportRun.run_id == "run_same_status_race"))
        ).scalar_one()
        assert stored.status == "running"


def _free_localhost_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture
def ephemeral_redis_port():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not installed")
    port = _free_localhost_port()
    proc = subprocess.Popen(
        [redis_bin, "--bind", "127.0.0.1", "--port", str(port), "--save", "", "--appendonly", "no"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("ephemeral redis-server did not start in time")
        yield port
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()


def _hooked_pool_factory(on_get_hook):
    async def create_hooked_pool(settings, **kwargs):
        pool = await create_pool(settings, **kwargs)
        orig_pipeline = pool.pipeline

        def wrapped_pipeline(*args, **pkwargs):
            pipe = orig_pipeline(*args, **pkwargs)
            orig_get = pipe.get

            async def hooked_get(key):
                return await on_get_hook(orig_get, key)

            pipe.get = hooked_get
            return pipe

        pool.pipeline = wrapped_pipeline
        return pool

    return create_hooked_pool


@pytest.mark.asyncio
async def test_real_redis_cleanup_tolerates_unrelated_queue_enqueue(ephemeral_redis_port):
    """Real Redis WATCH/MULTI removes stamped dead-pod lock even if an unrelated job is enqueued mid-watch."""
    settings_fn = lambda: RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(settings_fn())
    try:
        queue = "arq:EntityAddressUnified"
        dead_run = _eau_run(
            run_id="run_real_dead", status="failed", error={"code": "worker_job_failed", "message": "failed"}
        )
        dead_job_id = dead_run["metrics"]["job_id"]
        other_job_id = "entity_address_unified_start_run_other_live"
        await admin_pool.set(f"arq:job:{dead_job_id}", _serialized_job("run_real_dead"))
        await admin_pool.set(f"arq:in-progress:{dead_job_id}", _DEAD_LOCK_BYTES, ex=600)
        await admin_pool.zadd(queue, {dead_job_id: 1_700_000_000_000.0})

        async def enqueue_other_mid_watch(orig_get, key):
            await admin_pool.zadd(queue, {other_job_id: 1_700_000_001_000.0})
            return await orig_get(key)

        deps = failed_arq.FailedWorkerArqDeps(
            resolve_identity=control_imports._arq_cleanup_identity,
            resolve_canonical_identity=control_imports._reconciliation_arq_identity,
            is_job_owned=control_imports._is_arq_job_owned_by_run,
            resolve_worker_proof=AsyncMock(return_value=_worker_proof(can_delete_lock=True)),
            create_pool_fn=_hooked_pool_factory(enqueue_other_mid_watch),
            build_redis_settings_fn=settings_fn,
            job_serializer=control_imports.serialize_job,
            job_deserializer=control_imports.deserialize_job,
        )
        outcome = await failed_arq.cleanup_failed_worker_arq_state(
            dead_run,
            worker_status=_failed_worker_status(),
            failed_item=_failed_worker_status()["items"][0],
            has_cms_attempt=False,
            deps=deps,
        )
        assert outcome["removed"] is True
        assert await admin_pool.zscore(queue, dead_job_id) is None
        assert await admin_pool.exists(f"arq:in-progress:{dead_job_id}") == 0
        assert await admin_pool.zscore(queue, other_job_id) is not None
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_real_redis_preserves_unlabeled_manual_burst_lock_claimed_before_watch(ephemeral_redis_port):
    """Real Redis preserves an unlabeled manual --burst worker's b'1' lock even when K8s Job is terminal."""
    settings_fn = lambda: RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(settings_fn())
    try:
        queue = "arq:EntityAddressUnified"
        pre_run = _eau_run(
            run_id="run_manual_burst_claim", status="failed", error={"code": "worker_job_failed", "message": "failed"}
        )
        pre_job_id = pre_run["metrics"]["job_id"]
        await admin_pool.set(f"arq:job:{pre_job_id}", _serialized_job("run_manual_burst_claim"))
        await admin_pool.zadd(queue, {pre_job_id: 1_700_000_002_000.0})

        async def create_pool_while_manual_burst_claims(settings, **kwargs):
            await admin_pool.set(f"arq:in-progress:{pre_job_id}", b"1", ex=600)
            return await create_pool(settings, **kwargs)

        pre_deps = failed_arq.FailedWorkerArqDeps(
            resolve_identity=control_imports._arq_cleanup_identity,
            resolve_canonical_identity=control_imports._reconciliation_arq_identity,
            is_job_owned=control_imports._is_arq_job_owned_by_run,
            resolve_worker_proof=AsyncMock(return_value=_worker_proof(can_delete_lock=True)),
            create_pool_fn=create_pool_while_manual_burst_claims,
            build_redis_settings_fn=settings_fn,
            job_serializer=control_imports.serialize_job,
            job_deserializer=control_imports.deserialize_job,
        )
        pre_outcome = await failed_arq.cleanup_failed_worker_arq_state(
            pre_run,
            worker_status=_failed_worker_status(),
            failed_item=_failed_worker_status()["items"][0],
            has_cms_attempt=False,
            deps=pre_deps,
        )
        assert pre_outcome["removed"] is False and pre_outcome["reason"] == "in_progress_lock_owner_unproven"
        assert await admin_pool.get(f"arq:in-progress:{pre_job_id}") == b"1"
        assert await admin_pool.zscore(queue, pre_job_id) is not None
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_real_redis_preserves_lock_claimed_during_proof(ephemeral_redis_port):
    """Real Redis WATCH aborts EXEC with WatchError if a worker claims the lock during K8s proof."""
    settings_fn = lambda: RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(settings_fn())
    try:
        queue = "arq:EntityAddressUnified"
        mid_run = _eau_run(
            run_id="run_during_proof_claim", status="failed", error={"code": "worker_job_failed", "message": "failed"}
        )
        mid_job_id = mid_run["metrics"]["job_id"]
        await admin_pool.set(f"arq:job:{mid_job_id}", _serialized_job("run_during_proof_claim"))
        await admin_pool.zadd(queue, {mid_job_id: 1_700_000_003_000.0})

        async def proof_while_claim_arrives(_run, _job_id, _timeout):
            await admin_pool.set(f"arq:in-progress:{mid_job_id}", b"1", ex=600)
            return _worker_proof(can_delete_lock=True)

        mid_deps = failed_arq.FailedWorkerArqDeps(
            resolve_identity=control_imports._arq_cleanup_identity,
            resolve_canonical_identity=control_imports._reconciliation_arq_identity,
            is_job_owned=control_imports._is_arq_job_owned_by_run,
            resolve_worker_proof=proof_while_claim_arrives,
            create_pool_fn=create_pool,
            build_redis_settings_fn=settings_fn,
            job_serializer=control_imports.serialize_job,
            job_deserializer=control_imports.deserialize_job,
        )
        mid_outcome = await failed_arq.cleanup_failed_worker_arq_state(
            mid_run,
            worker_status=_failed_worker_status(),
            failed_item=_failed_worker_status()["items"][0],
            has_cms_attempt=False,
            deps=mid_deps,
        )
        assert mid_outcome["removed"] is False and mid_outcome["reason"] == "watch_conflict"
        assert await admin_pool.get(f"arq:in-progress:{mid_job_id}") == b"1"
        assert await admin_pool.zscore(queue, mid_job_id) is not None
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_real_arq_selects_past_locks_and_stamps_pod_uid(monkeypatch, ephemeral_redis_port):
    """Real ARQ skips occupied leading locks and worker-once stamps HLTHPRT_WORKER_POD_UID onto its lock."""
    assert EntityAddressUnified.queue_read_limit == 16
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(redis_settings)
    executed_run_ids: list[str] = []
    observed_lock_values: list[bytes | None] = []

    async def control_single_job_start(_ctx, payload_by_field):
        run_id = str(payload_by_field["run_id"])
        executed_run_ids.append(run_id)
        observed_lock_values.append(await admin_pool.get(f"arq:in-progress:entity_address_unified_start_{run_id}"))
        return {"ok": True}

    class _TestWorkerSettings:
        functions = [func(control_single_job_start, name="control_single_job_start")]
        queue_name = EntityAddressUnified.queue_name
        max_jobs = EntityAddressUnified.max_jobs
        queue_read_limit = EntityAddressUnified.queue_read_limit
        job_serializer = control_imports.serialize_job
        job_deserializer = control_imports.deserialize_job
        handle_signals = False
        poll_delay = 0.05

    _TestWorkerSettings.redis_settings = redis_settings
    try:
        queue = EntityAddressUnified.queue_name
        for idx in range(3):
            stuck_id = f"entity_address_unified_start_stuck_{idx}"
            await admin_pool.set(f"arq:in-progress:{stuck_id}", b"1", ex=600)
            await admin_pool.zadd(queue, {stuck_id: 1_700_000_000_000.0 + idx})
        runnable_id = "entity_address_unified_start_run_runnable_burst"
        await admin_pool.set(f"arq:job:{runnable_id}", _serialized_job("run_runnable_burst"))
        await admin_pool.zadd(queue, {runnable_id: 1_700_000_000_100.0})

        burst_worker = create_worker(_TestWorkerSettings, redis_pool=await create_pool(redis_settings), burst=True)
        await burst_worker._poll_iteration()
        if burst_worker.tasks:
            await asyncio.gather(*burst_worker.tasks.values())
        await burst_worker.close()
        assert executed_run_ids == ["run_runnable_burst"] and observed_lock_values == [b"1"]

        for idx in range(3, 20):
            stuck_id = f"entity_address_unified_start_stuck_{idx}"
            await admin_pool.set(f"arq:in-progress:{stuck_id}", b"1", ex=600)
            await admin_pool.zadd(queue, {stuck_id: 1_700_000_000_000.0 + idx})
        target_id = "entity_address_unified_start_run_targeted_20"
        await admin_pool.set(f"arq:job:{target_id}", _serialized_job("run_targeted_20"))
        await admin_pool.zadd(queue, {target_id: 1_700_000_000_200.0})

        monkeypatch.setenv("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", target_id)
        monkeypatch.setenv("HLTHPRT_WORKER_POD_UID", _DEAD_POD_UID)
        once_worker = app_main._create_single_job_worker(_TestWorkerSettings)
        await once_worker.async_run()
        await once_worker.close()
        assert executed_run_ids == ["run_runnable_burst", "run_targeted_20"]
        assert observed_lock_values == [b"1", _DEAD_LOCK_BYTES]
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_real_arq_atomic_claim_rejects_concurrent_manual_lock(monkeypatch, ephemeral_redis_port):
    """Atomic WATCH claim fails non-zero and never overwrites a contending manual b'1' lock."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(redis_settings)
    executed_run_ids: list[str] = []

    async def control_single_job_start(_ctx, payload_by_field):
        executed_run_ids.append(str(payload_by_field["run_id"]))
        return {"ok": True}

    class _TestWorkerSettings:
        functions = [func(control_single_job_start, name="control_single_job_start")]
        queue_name = EntityAddressUnified.queue_name
        max_jobs = EntityAddressUnified.max_jobs
        queue_read_limit = EntityAddressUnified.queue_read_limit
        job_serializer = control_imports.serialize_job
        job_deserializer = control_imports.deserialize_job
        handle_signals = False
        poll_delay = 0.05

    _TestWorkerSettings.redis_settings = redis_settings
    try:
        queue = EntityAddressUnified.queue_name
        raced_id = "entity_address_unified_start_run_raced_claim"
        await admin_pool.set(f"arq:job:{raced_id}", _serialized_job("run_raced_claim"))
        await admin_pool.zadd(queue, {raced_id: 1_700_000_000_300.0})
        monkeypatch.setenv("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", raced_id)
        monkeypatch.setenv("HLTHPRT_WORKER_POD_UID", _DEAD_POD_UID)
        raced_worker = app_main._create_single_job_worker(_TestWorkerSettings)
        raced_worker._pool = await create_pool(redis_settings)
        orig_pipeline = raced_worker.pool.pipeline

        def contending_pipeline(*args, **kwargs):
            pipe = orig_pipeline(*args, **kwargs)
            orig_zscore = pipe.zscore

            async def inject_manual_claim(qname, jid):
                score = await orig_zscore(qname, jid)
                await admin_pool.set(f"arq:in-progress:{raced_id}", b"1", ex=600)
                return score

            pipe.zscore = inject_manual_claim
            return pipe

        raced_worker.pool.pipeline = contending_pipeline
        with pytest.raises(RuntimeError, match="already in progress"):
            await raced_worker.start_jobs([raced_id.encode()])
        assert await admin_pool.get(f"arq:in-progress:{raced_id}") == b"1"
        assert executed_run_ids == []
        await raced_worker.close()
    finally:
        await admin_pool.aclose(close_connection_pool=True)


async def _seed_eau_db_and_redis(
    isolated_db,
    admin_pool,
    run_id: str,
    *,
    status: str = "running",
    progress_by_field: dict,
    lock_bytes: bytes,
) -> str:
    queue = "arq:EntityAddressUnified"
    job_id = f"entity_address_unified_start_{run_id}"
    await _insert_running_import_row(isolated_db, run_id, "entity-address-unified", "provider", progress_by_field)
    await isolated_db.execute(
        control_imports.update(ImportRun)
        .where(ImportRun.run_id == run_id)
        .values(
            status=status,
            metrics={
                "enqueue_adapter": "arq_single_job",
                "queue": queue,
                "function": "control_single_job_start",
                "job_id": job_id,
            },
        )
    )
    await admin_pool.set(f"arq:job:{job_id}", _serialized_job(run_id))
    await admin_pool.set(f"arq:in-progress:{job_id}", lock_bytes, ex=600)
    await admin_pool.zadd(queue, {job_id: 1_700_000_004_000.0})
    return job_id


def _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port: int):
    settings_fn = lambda: RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    monkeypatch.setattr(control_imports, "build_redis_settings", settings_fn)
    monkeypatch.setattr(control_imports, "create_pool", create_pool)
    monkeypatch.setattr(control_imports, "read_live_progress", lambda _rid: None)
    monkeypatch.setattr(
        failed_arq, "resolve_failed_worker_proof", AsyncMock(return_value=_worker_proof(can_delete_lock=True))
    )
    k8s_failed_status = _failed_worker_status(dead_pod_uids=[_DEAD_POD_UID], pod_uid_ownership_required=True)
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=k8s_failed_status))
    return settings_fn


@pytest.mark.asyncio
async def test_pg_redis_protect_live_manual_attempt(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: get_import_run() never fails a live manual attempt when a targeted K8s Job dies."""
    from process import control_lifecycle

    settings_fn = _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port)
    monkeypatch.setattr(control_lifecycle, "write_live_progress", lambda *_a, **_k: None)
    monkeypatch.setattr(control_lifecycle, "read_live_progress", lambda _rid: None)
    admin_pool = await create_pool(settings_fn())
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            monkeypatch.setattr(control_lifecycle, "db", isolated_db)
            monkeypatch.setattr(isolated_db, "connect", AsyncMock())
            att_id, started = "run_manual_live_protected:manual-att", "2026-12-23T10:00:00+00:00"
            job_id = await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                "run_manual_live_protected",
                progress_by_field={"attempt_id": att_id, "attempt_started_at": started},
                lock_bytes=b"1",
            )
            observed = await control_imports.get_import_run("run_manual_live_protected")
            assert observed is not None and observed["status"] == "running"
            assert await admin_pool.get(f"arq:in-progress:{job_id}") == b"1"
            assert await admin_pool.zscore("arq:EntityAddressUnified", job_id) is not None
            assert (
                await control_lifecycle.mark_control_run(
                    "run_manual_live_protected",
                    status="succeeded",
                    phase_detail="done",
                    progress_message="succeeded",
                    attempt_id=att_id,
                    attempt_started_at=started,
                )
                is True
            )
            stored = (
                await isolated_db.execute(select(ImportRun).where(ImportRun.run_id == "run_manual_live_protected"))
            ).scalar_one()
            assert stored.status == "succeeded"

            starting_job_id = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, "run_manual_starting", status="starting", progress_by_field={}, lock_bytes=b"1"
            )
            obs_starting = await control_imports.get_import_run("run_manual_starting")
            assert obs_starting is not None and obs_starting["status"] == "starting"
            assert await admin_pool.get(f"arq:in-progress:{starting_job_id}") == b"1"
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_pg_redis_fail_k8s_owned_attempt(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: K8s-owned attempt with matching worker_pod_uid and stamped lock fails DB and clears Redis."""
    settings_fn = lambda: RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(settings_fn())
    monkeypatch.setattr(control_imports, "build_redis_settings", settings_fn)
    monkeypatch.setattr(control_imports, "create_pool", create_pool)
    monkeypatch.setattr(control_imports, "read_live_progress", lambda _rid: None)
    monkeypatch.setattr(
        failed_arq, "resolve_failed_worker_proof", AsyncMock(return_value=_worker_proof(can_delete_lock=True))
    )
    k8s_failed_status = _failed_worker_status(dead_pod_uids=[_DEAD_POD_UID], pod_uid_ownership_required=True)
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=k8s_failed_status))

    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            k8s_job_id = await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                "run_k8s_owned_dead",
                progress_by_field={
                    "attempt_id": "run_k8s_owned_dead:k8s-att",
                    "attempt_started_at": "2026-12-23T10:05:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                },
                lock_bytes=_DEAD_LOCK_BYTES,
            )
            synced_k8s = await control_imports.get_import_run("run_k8s_owned_dead")
            assert synced_k8s is not None and synced_k8s["status"] == "failed"
            assert await admin_pool.exists(f"arq:in-progress:{k8s_job_id}") == 0
            assert await admin_pool.zscore("arq:EntityAddressUnified", k8s_job_id) is None
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_heartbeat_preserves_pod_uid_for_oom_reconciliation(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: worker_pod_uid survives heartbeats (with/without live progress) and cancel."""
    from process import control_cancel, control_lifecycle

    settings_fn = _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port)
    captured_events: list[dict] = []
    monkeypatch.setattr(
        control_lifecycle,
        "write_live_progress",
        lambda **kwargs: captured_events.append(kwargs.get("status_event_payload") or {}),
    )
    monkeypatch.setenv("HLTHPRT_WORKER_POD_UID", _DEAD_POD_UID)
    admin_pool = await create_pool(settings_fn())
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            monkeypatch.setattr(control_lifecycle, "db", isolated_db)
            monkeypatch.setattr(isolated_db, "connect", AsyncMock())
            run_id, att_id, started = "run_hb_uid", "run_hb_uid:att-1", "2026-12-23T11:00:00+00:00"
            job_id = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, run_id, status="queued", progress_by_field={}, lock_bytes=_DEAD_LOCK_BYTES
            )
            assert await control_lifecycle.mark_control_run(
                run_id,
                status="running",
                phase_detail="eau",
                progress_message="running",
                attempt_id=att_id,
                attempt_started_at=started,
            )
            assert "worker_pod_uid" not in (captured_events[-1].get("progress") or {})
            for live_payload in (
                None,
                {"attempt_id": att_id, "attempt_started_at": started, "phase": "corrob", "pct": 42},
            ):
                monkeypatch.setattr(control_lifecycle, "read_live_progress", lambda _rid, lp=live_payload: lp)
                assert await control_lifecycle._is_control_run_heartbeat_persisted(
                    run_id, "entity_address_unified", attempt_id=att_id, attempt_started_at=started
                )
            stored = (await isolated_db.execute(select(ImportRun).where(ImportRun.run_id == run_id))).scalar_one()
            assert stored.progress["worker_pod_uid"] == _DEAD_POD_UID
            assert (
                control_cancel._cancel_progress_by_name(canceled_now=False, current_progress=stored.progress)[
                    "worker_pod_uid"
                ]
                == _DEAD_POD_UID
            )
            assert (await control_imports.get_import_run(run_id))["status"] == "failed"
            assert await admin_pool.exists(f"arq:in-progress:{job_id}") == 0
            assert await admin_pool.zscore("arq:EntityAddressUnified", job_id) is None
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_pg_redis_reconciles_queued_eau_and_zero_pod_failed_job(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: enqueued queued EAU and 0-pod terminal EAU reconcile while protecting manual b'1'."""
    settings_fn = _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port)
    admin_pool = await create_pool(settings_fn())
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            # 1) Queued EAU with manual b'1' lock stays queued and preserves b'1'.
            manual_q_job = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, "run_q_manual", status="queued", progress_by_field={}, lock_bytes=b"1"
            )
            assert (await control_imports.get_import_run("run_q_manual"))["status"] == "queued"
            assert await admin_pool.get(f"arq:in-progress:{manual_q_job}") == b"1"

            # 2) Queued EAU with 0 pods (unscheduled DeadlineExceeded) and no lock reaps Redis and fails DB.
            zero_pod_status = _failed_worker_status(dead_pod_uids=[], pod_count=0, pod_uid_ownership_required=True)
            monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=zero_pod_status))
            unclaimed_job = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, "run_q_zero_pod", status="queued", progress_by_field={}, lock_bytes=b"1"
            )
            await admin_pool.delete(f"arq:in-progress:{unclaimed_job}")
            assert (await control_imports.get_import_run("run_q_zero_pod"))["status"] == "failed"
            assert await admin_pool.zscore("arq:EntityAddressUnified", unclaimed_job) is None

            # 3) Running EAU whose Pod was deleted (pod_count=0) still reconciles using saved worker_pod_uid.
            evicted_job = await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                "run_evicted_zero_pod",
                progress_by_field={
                    "attempt_id": "run_evicted_zero_pod:att",
                    "attempt_started_at": "2026-12-23T11:10:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                },
                lock_bytes=_DEAD_LOCK_BYTES,
            )
            assert (await control_imports.get_import_run("run_evicted_zero_pod"))["status"] == "failed"
            assert await admin_pool.exists(f"arq:in-progress:{evicted_job}") == 0
    finally:
        await admin_pool.aclose(close_connection_pool=True)


def _test_arq_worker_settings(queue_name: str, redis_settings: RedisSettings, executed_ids: list[str]):
    async def control_single_job_start(_ctx, payload_by_field):
        executed_ids.append(str(payload_by_field["run_id"]))
        return {"ok": True}

    class _TestSettings:
        functions = [func(control_single_job_start, name="control_single_job_start")]
        max_jobs = 1
        queue_read_limit = 16
        job_serializer = control_imports.serialize_job
        job_deserializer = control_imports.deserialize_job
        handle_signals = False
        poll_delay = 0.05

    _TestSettings.queue_name = queue_name
    _TestSettings.redis_settings = redis_settings
    return _TestSettings


@pytest.mark.asyncio
async def test_non_eau_targeted_worker_exits_cleanly_on_manual_lock(monkeypatch, ephemeral_redis_port):
    """Non-pod-UID targeted workers (e.g. PTGNormal) exit cleanly without failing live manual b'1' locks."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(redis_settings)
    executed_ids: list[str] = []
    settings_cls = _test_arq_worker_settings("arq:PTGNormal", redis_settings, executed_ids)
    try:
        ptg_job = "ptg_start_run_manual_ptg"
        await admin_pool.set(f"arq:job:{ptg_job}", _serialized_job("run_manual_ptg", importer="ptg"))
        await admin_pool.set(f"arq:in-progress:{ptg_job}", b"1", ex=600)
        await admin_pool.zadd("arq:PTGNormal", {ptg_job: 1_700_000_000_000.0})
        monkeypatch.setenv("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", ptg_job)
        monkeypatch.delenv("HLTHPRT_WORKER_POD_UID", raising=False)
        ptg_worker = app_main._create_single_job_worker(settings_cls)
        ptg_worker._pool = await create_pool(redis_settings)
        await ptg_worker.start_jobs([ptg_job.encode()])
        assert ptg_worker.max_burst_jobs == 0 and await admin_pool.get(f"arq:in-progress:{ptg_job}") == b"1"
        assert executed_ids == []
        await ptg_worker.close()
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_pod_uid_worker_handles_target_beyond_scan_page(monkeypatch, ephemeral_redis_port):
    """Pod-UID targeted workers look up absent, locked, or due targets even beyond the scanned page."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    admin_pool = await create_pool(redis_settings)
    executed_ids: list[str] = []
    settings_cls = _test_arq_worker_settings(EntityAddressUnified.queue_name, redis_settings, executed_ids)
    monkeypatch.setenv("HLTHPRT_WORKER_POD_UID", _DEAD_POD_UID)
    try:
        monkeypatch.setenv("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "entity_address_unified_start_run_absent")
        w_absent = app_main._create_single_job_worker(settings_cls)
        w_absent._pool = await create_pool(redis_settings)
        await w_absent.start_jobs([b"other_due_job"])
        assert w_absent.max_burst_jobs == 0
        await w_absent.close()

        locked_id = "entity_address_unified_start_run_beyond_locked"
        await admin_pool.set(f"arq:in-progress:{locked_id}", b"1", ex=600)
        monkeypatch.setenv("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", locked_id)
        w_locked = app_main._create_single_job_worker(settings_cls)
        w_locked._pool = await create_pool(redis_settings)
        with pytest.raises(RuntimeError, match="already in progress"):
            await w_locked.start_jobs([b"other_due_job"])
        await w_locked.close()

        beyond_id = "entity_address_unified_start_run_beyond_due"
        await admin_pool.set(f"arq:job:{beyond_id}", _serialized_job("run_beyond_due"))
        await admin_pool.zadd(EntityAddressUnified.queue_name, {beyond_id: 1_700_000_000_000.0})
        monkeypatch.setenv("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", beyond_id)
        w_beyond = app_main._create_single_job_worker(settings_cls)
        w_beyond._pool = await create_pool(redis_settings)
        await w_beyond.start_jobs([b"other_due_job"])
        await asyncio.gather(*w_beyond.tasks.values())
        assert executed_ids == ["run_beyond_due"]
        await w_beyond.close()
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_recovery_slow_aclose_respects_overall_budget(monkeypatch):
    """Recovery enforces its overall monotonic budget across lookup, cleanup, and slow Redis aclose()."""
    now_utc = dt.datetime(2026, 12, 23, 12, 0, 0, tzinfo=dt.UTC)
    monkeypatch.setattr(failed_arq, "is_kubernetes_cleanup_available", lambda: True)
    slow_redis, _pipe = _fake_redis_pool(raw_job_bytes=_serialized_job("run_slow_close"), lock_bytes=_DEAD_LOCK_BYTES)

    async def slow_aclose(*_args, **_kwargs):
        await asyncio.sleep(0.5)

    slow_redis.aclose = AsyncMock(side_effect=slow_aclose)
    run_by_field = _eau_run(
        run_id="run_slow_close",
        status="failed",
        error={"code": "worker_job_failed", "message": "failed"},
        finished_at=(now_utc - dt.timedelta(minutes=5)).isoformat(),
    )

    async def slow_fetch(_candidate, *, timeout_seconds: float):
        assert timeout_seconds <= 0.15
        await asyncio.sleep(0.05)
        return _failed_worker_status()

    async def slow_cleanup(candidate, *, worker_status, failed_item, has_cms_attempt, timeout_seconds: float):
        return await failed_arq.cleanup_failed_worker_arq_state(
            candidate,
            worker_status=worker_status,
            failed_item=failed_item,
            has_cms_attempt=has_cms_attempt,
            deps=_cleanup_deps(AsyncMock(return_value=slow_redis)),
            timeout_seconds=timeout_seconds,
        )

    started = time.monotonic()
    await failed_arq.recover_failed_worker_arq_state(
        run_by_field,
        now_utc=now_utc,
        is_cms_run=lambda _c: False,
        fetch_worker_status=slow_fetch,
        select_failed_entry=control_imports._failed_worker_state_item,
        cleanup_fn=slow_cleanup,
        timeout_seconds=0.12,
    )
    elapsed = time.monotonic() - started
    assert elapsed < 0.22


def test_eau_worker_forces_single_replica_and_rejects_wrong_target_terminal_job(monkeypatch):
    """EAU always runs with 1 replica, and wrong-target terminal Jobs never match or clean up."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    other_spec = control_workers._BY_IMPORTER_ROLE[("openaddresses", "start")]
    for override in ("process.EntityAddressUnified=2,process.OpenAddresses=3", "arq:EntityAddressUnified=4"):
        monkeypatch.setenv("HLTHPRT_WORKER_JOB_START_REPLICAS", override)
        assert control_workers._worker_start_replicas(spec) == 1
        manifest = control_workers._worker_job_manifest(
            spec, {"run_id": "run_single", "importer": "entity-address-unified"}, "ghcr.io/example/api:test"
        )
        assert "parallelism" not in manifest["spec"] and "completions" not in manifest["spec"]
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_START_REPLICAS", "process.OpenAddresses=3")
    assert control_workers._worker_start_replicas(other_spec) == 3

    wrong_target_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_b", condition_type="Failed", run_id="run_b"
    )
    wrong_target_pod = _k8s_worker_pod(target_job_id="entity_address_unified_start_run_b", phase="Failed")
    req_a_by_field = {"run_id": "run_a", "importer": "entity-address-unified", "queue": "arq:EntityAddressUnified"}
    _mock_k8s_inventory(monkeypatch, run_jobs=[wrong_target_job], run_pods=[wrong_target_pod])
    assert control_workers.worker_state(req_a_by_field)["items"][0]["job_status"] == "purpose_mismatch"
    proof = failed_arq.failed_worker_cleanup_proof(req_a_by_field, target_job_id="entity_address_unified_start_run_a")
    assert proof["enabled"] is False and proof["stopped"] is False and proof["reason"] == "job_target_mismatch"
    assert (
        failed_arq.job_worker_once_target(
            {
                "spec": {
                    "template": {
                        "spec": {
                            "containers": [
                                {
                                    "command": [
                                        "/usr/bin/python3-config",
                                        "/app/main.py",
                                        "worker-once",
                                        spec.worker_class,
                                    ],
                                    "env": [
                                        {
                                            "name": "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID",
                                            "value": "entity_address_unified_start_run_a",
                                        }
                                    ],
                                }
                            ]
                        }
                    }
                }
            },
            expected_worker_class=spec.worker_class,
        )
        is None
    )


@pytest.mark.asyncio
async def test_wrong_target_terminal_job_never_zrems_when_lock_absent(monkeypatch):
    """Cleanup refuses destructive ZREM against run A when K8s proof sees a terminal Job targeting run B."""
    wrong_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_b", condition_type="Failed", run_id="run_b"
    )
    wrong_pod = _k8s_worker_pod(target_job_id="entity_address_unified_start_run_b", phase="Failed")
    _mock_k8s_inventory(monkeypatch, run_jobs=[wrong_job], run_pods=[wrong_pod])
    fake_redis, pipe = _fake_redis_pool(raw_job_bytes=_serialized_job("run_a"), lock_bytes=None)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=fake_redis))
    run_a = _eau_run(run_id="run_a", status="failed", error={"code": "worker_job_failed", "message": "failed"})
    outcome = await control_imports._cleanup_failed_worker_arq_state(
        run_a,
        worker_status=_failed_worker_status(),
        failed_item=_failed_worker_status()["items"][0],
        has_cms_attempt=False,
    )
    assert outcome["removed"] is False and outcome["reason"] == "worker_state_not_eligible"
    pipe.zrem.assert_not_called()
    pipe.delete.assert_not_called()


def _dead_eau_k8s_requester(
    target_job_id: str,
    run_id: str,
    deleted_jobs: list[str],
    posted_jobs: list[dict],
    queried_paths: list[str],
):
    dead_job = _k8s_worker_once_job(target_job_id=target_job_id, condition_type="Failed", run_id=run_id)
    dead_pod = _k8s_worker_pod(target_job_id=target_job_id, phase="Failed", uid=_DEAD_POD_UID, run_id=run_id)

    def _k8s_call(method: str, path: str, body=None, **_kwargs):
        queried_paths.append(f"{method} {path}")
        if method == "DELETE":
            deleted_jobs.append(path)
            return {}
        if method == "POST":
            posted_jobs.append(body)
            return {}
        return {"items": [dead_pod]} if "/pods?" in path else {"items": [dead_job]}

    return _k8s_call


@pytest.mark.asyncio
async def test_ensure_before_read_reconciles_oom_running_and_queued(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis + unmocked K8s inventory: guarded_ensure_worker reconciles dead running/queued EAU."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    monkeypatch.setattr(control_imports, "build_redis_settings", lambda: redis_settings)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")
    admin_pool = await create_pool(redis_settings)
    deleted_jobs: list[str] = []
    posted_jobs: list[dict] = []
    queried_paths: list[str] = []
    running_progress_by_field = {
        "attempt_id": "run_oom_ensure:a1",
        "attempt_started_at": "2026-12-23T12:00:00+00:00",
        "worker_pod_uid": _DEAD_POD_UID,
    }
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            for run_id, status, progress_by_field in (
                ("run_oom_ensure", "running", running_progress_by_field),
                ("run_queued_ensure", "queued", {}),
            ):
                queried_paths.clear()
                job_id = await _seed_eau_db_and_redis(
                    isolated_db,
                    admin_pool,
                    run_id,
                    status=status,
                    progress_by_field=progress_by_field,
                    lock_bytes=_DEAD_LOCK_BYTES,
                )
                monkeypatch.setattr(
                    control_workers,
                    "_kubernetes_request",
                    _dead_eau_k8s_requester(job_id, run_id, deleted_jobs, posted_jobs, queried_paths),
                )
                ensure_result = await control_workers.guarded_ensure_worker(
                    {"importer": "entity-address-unified", "run_id": run_id}
                )
                assert ensure_result["status"] == "failed" and "not launchable: failed" in ensure_result["message"]
                assert any("/jobs?" in call for call in queried_paths) and any(
                    "/pods?" in call for call in queried_paths
                )
                assert await admin_pool.exists(f"arq:in-progress:{job_id}") == 0
                assert await admin_pool.zscore("arq:EntityAddressUnified", job_id) is None
                assert not deleted_jobs and not posted_jobs
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_ensure_before_read_preserves_dead_job_when_redis_down(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis + unmocked K8s inventory: during Redis outage, ensure never deletes failed Job A."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    monkeypatch.setattr(control_imports, "build_redis_settings", lambda: redis_settings)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/api:test")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")
    admin_pool = await create_pool(redis_settings)
    deleted_jobs: list[str] = []
    posted_jobs: list[dict] = []
    queried_paths: list[str] = []
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            down_id = "run_oom_redis_down"
            down_job = await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                down_id,
                status="running",
                progress_by_field={
                    "attempt_id": f"{down_id}:a1",
                    "attempt_started_at": "2026-12-23T12:00:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                },
                lock_bytes=_DEAD_LOCK_BYTES,
            )
            monkeypatch.setattr(
                control_workers,
                "_kubernetes_request",
                _dead_eau_k8s_requester(down_job, down_id, deleted_jobs, posted_jobs, queried_paths),
            )
            monkeypatch.setattr(control_imports, "create_pool", AsyncMock(side_effect=ConnectionRefusedError("down")))
            down_run = _eau_run(run_id=down_id, status="running", worker_pod_uid=_DEAD_POD_UID)
            monkeypatch.setattr(control_workers, "admit_existing_outer_run_action", AsyncMock(return_value=down_run))
            deferred = await control_workers.guarded_ensure_worker(
                {"importer": "entity-address-unified", "run_id": down_id}
            )
            assert deferred["status"] == "failed" and not deleted_jobs and not posted_jobs
            assert any("/jobs?" in call for call in queried_paths) and any("/pods?" in call for call in queried_paths)
            assert await admin_pool.get(f"arq:in-progress:{down_job}") == _DEAD_LOCK_BYTES
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_zero_pod_pre_terminalization_watch_exec_and_isolation(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: zero-pod started-attempt WATCH/EXEC aborts on concurrent b'1' and enforces isolation."""
    settings_fn = _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port)
    admin_pool = await create_pool(settings_fn())
    zero_pod_status = _failed_worker_status(dead_pod_uids=[], pod_count=0, pod_uid_ownership_required=True)
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=zero_pod_status))
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            race_job = await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                "run_watch_race",
                progress_by_field={
                    "attempt_id": "run_watch_race:a1",
                    "attempt_started_at": "2026-12-23T12:00:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                },
                lock_bytes=b"1",
            )
            await admin_pool.delete(f"arq:in-progress:{race_job}")

            async def inject_manual_lock_during_proof(_candidate, _job_id, _timeout, **_kwargs):
                await admin_pool.set(f"arq:in-progress:{race_job}", b"1", ex=600)
                return _worker_proof(can_delete_lock=True, class_isolated=True, dead_pod_uids=[_DEAD_POD_UID])

            monkeypatch.setattr(failed_arq, "resolve_failed_worker_proof", inject_manual_lock_during_proof)
            assert (await control_imports.get_import_run("run_watch_race"))["status"] == "running"
            assert await admin_pool.get(f"arq:in-progress:{race_job}") == b"1"

            # Without a lock, failed sibling isolation (active burst sibling) refuses zero-pod terminalization.
            unisolated_job = await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                "run_unisolated",
                progress_by_field={
                    "attempt_id": "run_unisolated:a1",
                    "attempt_started_at": "2026-12-23T12:00:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                },
                lock_bytes=b"1",
            )
            await admin_pool.delete(f"arq:in-progress:{unisolated_job}")
            monkeypatch.setattr(
                failed_arq,
                "resolve_failed_worker_proof",
                AsyncMock(return_value=_worker_proof(can_delete_lock=False, class_isolated=False, dead_pod_uids=[])),
            )
            assert (await control_imports.get_import_run("run_unisolated"))["status"] == "running"
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_public_control_api_scrubs_internal_pod_ownership(monkeypatch, ephemeral_redis_port):
    """Public run/worker payloads never leak pod ownership metadata; durable DB retains worker_pod_uid."""
    settings_fn = _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port)
    admin_pool = await create_pool(settings_fn())
    internal_fields = ("dead_pod_uids", "pod_uid_ownership_required", "legacy_run_id_verified", "pod_count")
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            run_id = "run_scrub_check"
            await _seed_eau_db_and_redis(
                isolated_db,
                admin_pool,
                run_id,
                progress_by_field={
                    "attempt_id": f"{run_id}:a1",
                    "attempt_started_at": "2026-12-23T12:00:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                },
                lock_bytes=_DEAD_LOCK_BYTES,
            )
            monkeypatch.setattr(
                control_imports, "_active_worker_state", AsyncMock(return_value={"status": "running", "items": []})
            )
            running_view = await control_imports.get_import_run(run_id)
            assert "worker_pod_uid" not in (running_view.get("progress") or {})
            assert "worker_pod_uid" not in ((await control_imports.list_import_runs(limit=10))[0].get("progress") or {})

            failed_status = _failed_worker_status(
                dead_pod_uids=[_DEAD_POD_UID], pod_count=1, pod_uid_ownership_required=True
            )
            monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=failed_status))
            fresh_failed = await control_imports.get_import_run(run_id)
            second_read = await control_imports.get_import_run(run_id)
            for view in (fresh_failed, second_read):
                assert view["status"] == "failed" and "worker_pod_uid" not in (view.get("progress") or {})
                for key in internal_fields:
                    assert key not in view["metrics"]["terminal_worker_state"]["items"][0]
                    assert key not in view["error"]["kubernetes_evidence"]["items"][0]
            stored = (await isolated_db.execute(select(ImportRun).where(ImportRun.run_id == run_id))).scalar_one()
            assert stored.progress["worker_pod_uid"] == _DEAD_POD_UID
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_cancel_events_worker_registry_scrub_and_bg_close_tracks_task(monkeypatch):
    """Cancel events and worker registry/ensure scrub ownership fields; background close tracks its task."""
    published_live_runs: list[dict] = []
    published_events: list[dict] = []
    monkeypatch.setattr(control_imports, "_write_run_live_progress", lambda run, **_k: published_live_runs.append(run))
    monkeypatch.setattr(control_imports, "enqueue_status_event", published_events.append)
    monkeypatch.setattr(
        control_imports,
        "db",
        types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1))),
    )
    monkeypatch.setattr(
        control_imports,
        "get_import_run",
        AsyncMock(return_value={"run_id": "r_c", "status": "canceling", "progress": {}}),
    )
    await control_imports._persist_cancel_request(
        "r_c",
        current_run={"run_id": "r_c", "importer": "entity-address-unified", "status": "running"},
        requested_at=dt.datetime(2026, 12, 23, 12, 0, tzinfo=dt.UTC),
        cancel_state_by_name={
            "status": "canceling",
            "phase_detail": "cancel requested",
            "canceled_now": False,
            "progress": {"worker_pod_uid": _DEAD_POD_UID, "pct": 10},
        },
        run_metrics_by_name={},
    )
    assert "worker_pod_uid" not in published_live_runs[0]["progress"]
    assert "worker_pod_uid" not in published_events[0]["progress"]

    monkeypatch.setattr(
        control_workers,
        "_worker_state",
        lambda _spec, _req=None: {**_failed_worker_status()["items"][0], "pod_count": 1},
    )
    for worker_entry in control_workers.worker_registry():
        assert not {"dead_pod_uids", "pod_uid_ownership_required", "legacy_run_id_verified", "pod_count"} & set(
            worker_entry
        )
    ensure_item = control_workers.ensure_worker({"run_id": "run_a", "importer": "entity-address-unified"})["items"][0]
    assert not {"dead_pod_uids", "pod_uid_ownership_required", "legacy_run_id_verified", "pod_count"} & set(ensure_item)

    closed = asyncio.Event()
    fake_pool = types.SimpleNamespace(aclose=AsyncMock(side_effect=lambda **_k: closed.set()))
    await failed_arq.close_redis_pool(fake_pool, timeout_seconds=0.0)
    await asyncio.wait_for(closed.wait(), timeout=1.0)
    await asyncio.sleep(0)
    assert not failed_arq._BACKGROUND_CLOSE_TASKS


@pytest.mark.asyncio
async def test_empty_redis_unclaimed_queued_requires_isolation_and_watch_exec(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: empty Redis state still requires isolation proof and watched EXEC on queued EAU."""
    settings_fn = _setup_pg_redis_failure(monkeypatch, ephemeral_redis_port)
    admin_pool = await create_pool(settings_fn())
    zero_pod_status = _failed_worker_status(dead_pod_uids=[], pod_count=0, pod_uid_ownership_required=True)
    monkeypatch.setattr(control_imports, "_active_worker_state", AsyncMock(return_value=zero_pod_status))
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            # 1) Empty Redis + unisolated sibling -> proof is called and rejects terminalization.
            unisolated_job = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, "run_empty_uniso", status="queued", progress_by_field={}, lock_bytes=b"1"
            )
            await admin_pool.delete(f"arq:job:{unisolated_job}", f"arq:in-progress:{unisolated_job}")
            await admin_pool.zrem("arq:EntityAddressUnified", unisolated_job)
            proof_spy = AsyncMock(
                return_value=_worker_proof(can_delete_lock=False, class_isolated=False, dead_pod_uids=[])
            )
            monkeypatch.setattr(failed_arq, "resolve_failed_worker_proof", proof_spy)
            assert (await control_imports.get_import_run("run_empty_uniso"))["status"] == "queued"
            proof_spy.assert_awaited_once()

            # 2) Empty Redis + concurrent b'1' claim during proof -> WATCH/EXEC aborts via WatchError.
            race_job = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, "run_empty_race", status="queued", progress_by_field={}, lock_bytes=b"1"
            )
            await admin_pool.delete(f"arq:job:{race_job}", f"arq:in-progress:{race_job}")
            await admin_pool.zrem("arq:EntityAddressUnified", race_job)

            async def claim_during_proof(_candidate, _job_id, _timeout, **_kwargs):
                await admin_pool.set(f"arq:in-progress:{race_job}", b"1", ex=600)
                return _worker_proof(can_delete_lock=False, class_isolated=True, dead_pod_uids=[])

            monkeypatch.setattr(failed_arq, "resolve_failed_worker_proof", claim_during_proof)
            assert (await control_imports.get_import_run("run_empty_race"))["status"] == "queued"
            assert await admin_pool.get(f"arq:in-progress:{race_job}") == b"1"

            # 3) Empty Redis + isolated class + no concurrent claim -> transitions cleanly to failed.
            clean_job = await _seed_eau_db_and_redis(
                isolated_db, admin_pool, "run_empty_clean", status="queued", progress_by_field={}, lock_bytes=b"1"
            )
            await admin_pool.delete(f"arq:job:{clean_job}", f"arq:in-progress:{clean_job}")
            await admin_pool.zrem("arq:EntityAddressUnified", clean_job)
            monkeypatch.setattr(
                failed_arq,
                "resolve_failed_worker_proof",
                AsyncMock(return_value=_worker_proof(can_delete_lock=False, class_isolated=True, dead_pod_uids=[])),
            )
            assert (await control_imports.get_import_run("run_empty_clean"))["status"] == "failed"
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_legacy_burst_pod_run_id_validation_rejects_bad_envs(monkeypatch):
    """Legacy --burst Pods require one matching literal HLTHPRT_CONTROL_RUN_ID and never ZREM on mismatch."""
    req_by_field = {"run_id": "run_a", "importer": "entity-address-unified", "queue": "arq:EntityAddressUnified"}
    legacy_job = _k8s_worker_once_job(target_job_id=None, command_mode="burst", condition_type="Failed", run_id="run_a")
    bad_envs = (
        [],
        [{"name": "HLTHPRT_CONTROL_RUN_ID", "value": "run_b"}],
        [{"name": "HLTHPRT_CONTROL_RUN_ID", "value": "run_a"}, {"name": "HLTHPRT_CONTROL_RUN_ID", "value": "run_a"}],
        [{"name": "HLTHPRT_CONTROL_RUN_ID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}],
    )
    for bad_env in bad_envs:
        bad_pod_by_field = {
            "metadata": {"name": "legacy-pod", "uid": "p-bad"},
            "spec": {
                "containers": [
                    {
                        "name": "worker",
                        "command": [
                            "/opt/venv/bin/python",
                            "/app/main.py",
                            "worker",
                            "process.EntityAddressUnified",
                            "--burst",
                        ],
                        "env": bad_env,
                    }
                ]
            },
            "status": {"phase": "Failed"},
        }
        _mock_k8s_inventory(monkeypatch, run_jobs=[legacy_job], run_pods=[bad_pod_by_field])
        proof = failed_arq.failed_worker_cleanup_proof(req_by_field, target_job_id="entity_address_unified_start_run_a")
        assert proof["enabled"] is False and proof["reason"] == "job_target_mismatch"
        fake_redis, pipe = _fake_redis_pool(raw_job_bytes=_serialized_job("run_a"), lock_bytes=None)
        monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=fake_redis))
        outcome = await control_imports._cleanup_failed_worker_arq_state(
            _eau_run(run_id="run_a", status="failed", error={"code": "worker_job_failed", "message": "failed"}),
            worker_status=_failed_worker_status(),
            failed_item=_failed_worker_status()["items"][0],
            has_cms_attempt=False,
        )
        assert outcome["removed"] is False and pipe.zrem.call_count == 0 and pipe.delete.call_count == 0


def test_k8s_eau_409_rejects_missing_labels_and_reserved_secrets(monkeypatch):
    """HTTP 409 rejects Jobs missing selector labels or referencing reserved publisher secrets."""
    spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    request_by_field = {"run_id": "run_a", "importer": "entity-address-unified"}
    expected_job_name = control_workers._worker_job_name(spec, request_by_field)
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "ghcr.io/example/healthcare-mrf-api:test")
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_NAMED_EDITION_PUBLISHER_SECRET", "reserved-edition-secret:DB_DSN")
    monkeypatch.setattr(control_workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(control_workers, "_kubernetes_namespace", lambda: "synthetic-ns")

    unlabeled_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a",
        active=1,
        condition_type=None,
        name=expected_job_name,
        include_labels=False,
    )
    missing_tpl_labels_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
    )
    missing_tpl_labels_job["spec"]["template"]["metadata"]["labels"] = {}
    secret_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", active=1, condition_type=None, name=expected_job_name
    )
    secret_job["spec"]["template"]["spec"]["containers"][0]["envFrom"] = [
        {"secretRef": {"name": "reserved-edition-secret"}}
    ]
    for bad_job in (unlabeled_job, missing_tpl_labels_job, secret_job):

        def conflict_req(method: str, path: str, _body=None, job=bad_job, **_kwargs):
            if method == "POST":
                raise control_workers._KubernetesApiError(409, "already exists")
            return job if f"/jobs/{expected_job_name}" in path else {"items": []}

        monkeypatch.setattr(control_workers, "_kubernetes_request", conflict_req)
        ensure_result = control_workers.ensure_worker(request_by_field)
        assert ensure_result["status"] == "failed" and ensure_result["items"][0]["job_status"] == "purpose_mismatch"

    # Normal LIST path must also reject an active EAU Job missing template selector labels.
    monkeypatch.setattr(
        control_workers,
        "_kubernetes_request",
        lambda _m, path, _b=None, **_k: {"items": [missing_tpl_labels_job]} if "/jobs?" in path else {"items": []},
    )
    list_result = control_workers.ensure_worker(request_by_field)
    assert list_result["status"] == "failed" and list_result["items"][0]["job_status"] == "purpose_mismatch"


def _failed_container_job_and_pod(
    run_id: str, command: list[str], env_list: list[dict[str, object]]
) -> tuple[dict[str, object], dict[str, object]]:
    container_by_field = {"name": "worker", "command": command, "env": env_list}
    job_by_field = {
        "metadata": {"name": f"job-{run_id}", "uid": f"uid-{run_id}"},
        "spec": {"template": {"spec": {"containers": [container_by_field]}}},
        "status": {"active": 0, "failed": 1, "conditions": [{"type": "Failed", "status": "True"}]},
    }
    pod_by_field = {
        "metadata": {"name": f"pod-{run_id}", "uid": f"p-{run_id}"},
        "spec": {"containers": [container_by_field]},
        "status": {"phase": "Failed"},
    }
    return job_by_field, pod_by_field


def test_source_worker_and_untargeted_cleanup_proof_accepts_fixed_commands(monkeypatch):
    """Fixed-command source workers (Geo/NPI/FHIR) and untargeted non-EAU worker-once pass cleanup proof."""
    valid_cases = (
        ("geo", "arq:Geo", "geo_start_run_g", "run_g", ["/usr/local/bin/reference-source-worker"], True),
        ("npi", "arq:NPI", "npi_start_run_n", "run_n", ["/usr/local/bin/npi-source-worker"], True),
        (
            "provider-directory-fhir",
            "arq:ProviderDirectoryFHIR",
            "fhir_run_f",
            "run_f",
            ["/usr/local/bin/fhir-source-worker"],
            True,
        ),
        (
            "provider-directory-fhir",
            "arq:ProviderDirectoryFHIR",
            "fhir_run_p",
            "run_p",
            ["/usr/local/bin/fhir-source-worker", "publish"],
            True,
        ),
        (
            "hospital-prices",
            "arq:HospitalPrices",
            "hp_run_h",
            "run_h",
            ["/opt/venv/bin/python", "/app/main.py", "worker-once", "process.HospitalPrices"],
            False,
        ),
    )
    for importer, queue, target_job_id, run_id, command, include_target in valid_cases:
        env_list: list[dict[str, object]] = [{"name": "HLTHPRT_CONTROL_RUN_ID", "value": run_id}]
        if include_target:
            env_list.append({"name": "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "value": target_job_id})
        job_by_field, pod_by_field = _failed_container_job_and_pod(run_id, command, env_list)
        _mock_k8s_inventory(monkeypatch, run_jobs=[job_by_field], run_pods=[pod_by_field])
        proof = failed_arq.failed_worker_cleanup_proof(
            {"run_id": run_id, "importer": importer, "queue": queue}, target_job_id=target_job_id
        )
        assert proof["enabled"] is True and proof["failed_terminal"] is True
        assert proof["can_delete_in_progress_lock"] is False

    wrong_job, _wrong_pod = _failed_container_job_and_pod(
        "run_g",
        ["/usr/local/bin/npi-source-worker"],
        [
            {"name": "HLTHPRT_CONTROL_RUN_ID", "value": "run_g"},
            {"name": "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", "value": "geo_start_run_g"},
        ],
    )
    _mock_k8s_inventory(monkeypatch, run_jobs=[wrong_job], run_pods=[])
    bad_proof = failed_arq.failed_worker_cleanup_proof(
        {"run_id": "run_g", "importer": "geo", "queue": "arq:Geo"}, target_job_id="geo_start_run_g"
    )
    assert bad_proof["enabled"] is False and bad_proof["reason"] == "job_target_mismatch"


def test_source_worker_command_table_matches_modules():
    """Cleanup proof command allowlist matches each source worker module's COMMAND constant."""
    from api import (
        npi_source_worker,
        provider_directory_cms_registry_worker,
        provider_directory_source_worker,
        reference_source_worker,
        registry_aca_source_worker,
    )

    assert tuple(reference_source_worker.COMMAND) in failed_arq._SOURCE_WORKER_COMMANDS_BY_CLASS["process.Geo"]
    assert tuple(npi_source_worker.COMMAND) in failed_arq._SOURCE_WORKER_COMMANDS_BY_CLASS["process.NPI"]
    assert (
        tuple(provider_directory_source_worker.COMMAND)
        in failed_arq._SOURCE_WORKER_COMMANDS_BY_CLASS["process.ProviderDirectoryFHIR"]
    )
    assert (
        tuple(provider_directory_cms_registry_worker.COMMAND)
        in failed_arq._SOURCE_WORKER_COMMANDS_BY_CLASS["process.ProviderDirectoryFHIR"]
    )
    assert (
        tuple(registry_aca_source_worker.COMMAND)
        in failed_arq._SOURCE_WORKER_COMMANDS_BY_CLASS["process.RegistryACASource"]
    )


async def _seed_hospital_prices_run(isolated_db, run_id: str, progress_by_field: dict[str, object]) -> None:
    await _insert_running_import_row(isolated_db, run_id, "hospital-prices", "hospital", progress_by_field)
    await isolated_db.execute(
        control_imports.update(ImportRun)
        .where(ImportRun.run_id == run_id)
        .values(
            metrics={
                "enqueue_adapter": "arq_single_job",
                "queue": "arq:HospitalPrices",
                "function": "control_single_job_start",
                "job_id": f"hospital_prices_start_{run_id}",
            }
        )
    )


@pytest.mark.asyncio
async def test_request_cancel_preserves_durable_pod_uid_while_scrubbing_public_views(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: request_cancel retains worker_pod_uid in DB while scrubbing response and events."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    monkeypatch.setattr(control_imports, "build_redis_settings", lambda: redis_settings)
    monkeypatch.setattr(
        control_imports, "_active_worker_state", AsyncMock(return_value={"status": "running", "items": []})
    )
    monkeypatch.setattr(
        control_imports, "_delete_active_worker_jobs", AsyncMock(return_value={"enabled": False, "deleted": 0})
    )
    published_live_runs: list[dict] = []
    published_events: list[dict] = []
    monkeypatch.setattr(control_imports, "_write_run_live_progress", lambda run, **_k: published_live_runs.append(run))
    monkeypatch.setattr(control_imports, "enqueue_status_event", published_events.append)
    admin_pool = await create_pool(redis_settings)
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            run_id = "run_cancel_uid_keep"
            await _seed_hospital_prices_run(
                isolated_db,
                run_id,
                {
                    "attempt_id": f"{run_id}:a1",
                    "attempt_started_at": "2026-12-23T12:00:00+00:00",
                    "worker_pod_uid": _DEAD_POD_UID,
                    "pct": 25,
                },
            )
            canceled_view = await control_imports.request_cancel(run_id)
            assert canceled_view is not None and canceled_view["status"] == "canceling"
            assert "worker_pod_uid" not in (canceled_view.get("progress") or {})
            assert "worker_pod_uid" not in (published_live_runs[0].get("progress") or {})
            assert "worker_pod_uid" not in (published_events[0].get("progress") or {})
            stored = (await isolated_db.execute(select(ImportRun).where(ImportRun.run_id == run_id))).scalar_one()
            assert stored.progress["worker_pod_uid"] == _DEAD_POD_UID
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_mismatched_eau_pod_blocked_before_db_failure_and_cleanup(monkeypatch):
    """Mismatched legacy or worker-once Pods block both DB failure and Redis ZREM/DELETE."""
    database = types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1)))
    monkeypatch.setattr(control_imports, "db", database)
    clear_redis, pipe = _fake_redis_pool(raw_job_bytes=_serialized_job("run_a"), lock_bytes=None)
    clear_redis.get, clear_redis.exists = AsyncMock(return_value=None), AsyncMock(return_value=0)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=clear_redis))

    # 1) Legacy --burst Job for run_a paired with legacy Pod carrying run_b blocks DB failure before cleanup.
    legacy_job = _k8s_worker_once_job(target_job_id=None, command_mode="burst", condition_type="Failed", run_id="run_a")
    legacy_pod_b = _k8s_worker_pod(target_job_id=None, command_mode="burst", phase="Failed", run_id="run_b")
    _mock_k8s_inventory(monkeypatch, run_jobs=[legacy_job], run_pods=[legacy_pod_b])
    assert (await control_imports._sync_terminal_worker_failure(_eau_run(run_id="run_a", worker_pod_uid=None)))[
        "status"
    ] == "running"
    database.execute.assert_not_awaited()

    # 2) Worker-once Job for run_a paired with Pod carrying run_b or missing downward UID blocks DB failure & cleanup.
    eau_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", condition_type="Failed", run_id="run_a"
    )
    bad_pods = (
        _k8s_worker_pod(target_job_id="entity_address_unified_start_run_a", phase="Failed", run_id="run_b"),
        _k8s_worker_pod(
            target_job_id="entity_address_unified_start_run_a",
            phase="Failed",
            run_id="run_a",
            include_pod_uid_env=False,
        ),
    )
    req_by_field = {"run_id": "run_a", "importer": "entity-address-unified", "queue": "arq:EntityAddressUnified"}
    for bad_pod in bad_pods:
        _mock_k8s_inventory(monkeypatch, run_jobs=[eau_job], run_pods=[bad_pod])
        assert (await control_imports._sync_terminal_worker_failure(_eau_run(run_id="run_a")))["status"] == "running"
        database.execute.assert_not_awaited()
        proof = failed_arq.failed_worker_cleanup_proof(req_by_field, target_job_id="entity_address_unified_start_run_a")
        assert proof["enabled"] is False and proof["reason"] == "job_target_mismatch"
        outcome = await control_imports._cleanup_failed_worker_arq_state(
            _eau_run(run_id="run_a", status="failed", error={"code": "worker_job_failed", "message": "failed"}),
            worker_status=_failed_worker_status(),
            failed_item=_failed_worker_status()["items"][0],
            has_cms_attempt=False,
        )
        assert outcome["removed"] is False and pipe.zrem.call_count == 0 and pipe.delete.call_count == 0


@pytest.mark.asyncio
async def test_cancel_during_lost_attempt_race_uses_winning_attempt_pod_uid(monkeypatch, ephemeral_redis_port):
    """Real PG + Redis: when reconciliation loses an attempt race, cancel preserves attempt B's UID, not A's."""
    redis_settings = RedisSettings(host="127.0.0.1", port=ephemeral_redis_port, database=0)
    monkeypatch.setattr(control_imports, "build_redis_settings", lambda: redis_settings)
    monkeypatch.setattr(
        control_imports, "_delete_active_worker_jobs", AsyncMock(return_value={"enabled": False, "deleted": 0})
    )
    monkeypatch.setattr(control_imports, "_write_run_live_progress", lambda _run, **_k: None)
    monkeypatch.setattr(control_imports, "enqueue_status_event", lambda _run: None)
    admin_pool = await create_pool(redis_settings)
    try:
        async with _isolated_import_run_schema(monkeypatch) as isolated_db:
            run_id = "run_cancel_race_uid"
            await _seed_hospital_prices_run(
                isolated_db,
                run_id,
                {
                    "attempt_id": f"{run_id}:attempt-a",
                    "attempt_started_at": "2026-12-23T12:00:00+00:00",
                    "worker_pod_uid": "pod-uid-attempt-a",
                },
            )

            async def race_to_attempt_b(_run):
                await isolated_db.execute(
                    control_imports.update(ImportRun)
                    .where(ImportRun.run_id == run_id)
                    .values(
                        progress={
                            "attempt_id": f"{run_id}:attempt-b",
                            "attempt_started_at": "2026-12-23T12:05:00+00:00",
                            "worker_pod_uid": "pod-uid-attempt-b",
                        }
                    )
                )
                return _failed_worker_status(
                    queue="arq:HospitalPrices",
                    worker_class="process.HospitalPrices",
                    dead_pod_uids=["pod-uid-attempt-a"],
                )

            monkeypatch.setattr(control_imports, "_active_worker_state", race_to_attempt_b)
            canceled = await control_imports.request_cancel(run_id)
            assert canceled is not None and canceled["status"] == "canceling"
            assert "worker_pod_uid" not in (canceled.get("progress") or {})
            stored = (await isolated_db.execute(select(ImportRun).where(ImportRun.run_id == run_id))).scalar_one()
            assert stored.progress["attempt_id"] == f"{run_id}:attempt-b"
            assert stored.progress["worker_pod_uid"] == "pod-uid-attempt-b"
    finally:
        await admin_pool.aclose(close_connection_pool=True)


@pytest.mark.asyncio
async def test_terminal_eau_missing_template_label_blocks_and_registry_reports_failed(monkeypatch):
    """Terminal EAU missing template selector labels blocks DB/Redis mutations; worker_registry reports failed."""
    database = types.SimpleNamespace(execute=AsyncMock(return_value=types.SimpleNamespace(rowcount=1)))
    monkeypatch.setattr(control_imports, "db", database)
    clear_redis, pipe = _fake_redis_pool(raw_job_bytes=_serialized_job("run_a"), lock_bytes=_DEAD_LOCK_BYTES)
    monkeypatch.setattr(control_imports, "create_pool", AsyncMock(return_value=clear_redis))

    bad_tpl_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", condition_type="Failed", run_id="run_a"
    )
    bad_tpl_job["spec"]["template"]["metadata"]["labels"].pop("healthporta.com/role")
    _mock_k8s_inventory(monkeypatch, run_jobs=[bad_tpl_job], run_pods=[])
    req_by_field = {"run_id": "run_a", "importer": "entity-address-unified", "queue": "arq:EntityAddressUnified"}
    assert (await control_imports._sync_terminal_worker_failure(_eau_run(run_id="run_a")))["status"] == "running"
    database.execute.assert_not_awaited()
    proof = failed_arq.failed_worker_cleanup_proof(
        req_by_field, target_job_id="entity_address_unified_start_run_a", expected_owner_pod_uid=_DEAD_POD_UID
    )
    assert proof["enabled"] is False and proof["reason"] == "job_target_mismatch"
    outcome = await control_imports._cleanup_failed_worker_arq_state(
        _eau_run(run_id="run_a", status="failed", error={"code": "worker_job_failed", "message": "failed"}),
        worker_status=_failed_worker_status(),
        failed_item=_failed_worker_status()["items"][0],
        has_cms_attempt=False,
    )
    assert outcome["removed"] is False and pipe.zrem.call_count == 0 and pipe.delete.call_count == 0

    valid_job = _k8s_worker_once_job(
        target_job_id="entity_address_unified_start_run_a", condition_type="Failed", run_id="run_a"
    )
    valid_pod = _k8s_worker_pod(target_job_id="entity_address_unified_start_run_a", phase="Failed", run_id="run_a")
    _mock_k8s_inventory(monkeypatch, run_jobs=[valid_job], run_pods=[valid_pod])
    eau_spec = control_workers._BY_IMPORTER_ROLE[("entity-address-unified", "start")]
    registry_state = control_workers._kubernetes_worker_state(eau_spec)
    assert registry_state["job_status"] == "failed" and registry_state["terminal_failed"] is True
    eau_registry_entry = next(
        entry for entry in control_workers.worker_registry() if entry["worker_class"] == "process.EntityAddressUnified"
    )
    assert eau_registry_entry["job_status"] == "failed" and "dead_pod_uids" not in eau_registry_entry
