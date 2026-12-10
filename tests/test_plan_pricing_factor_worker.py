# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bind publisher credentials to the persisted single-release worker."""

import json
import os
from copy import deepcopy
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from api import control_workers as workers
from api import plan_pricing_worker_policy as policy
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PROJECTION_CONTRACT
from process.plan_pricing_admission import WORK_LIMITS_SETTING
from tests.test_control_workers_admitted_secrets import _GENERIC_IMAGE, _admitted, _coordinates, _guarded_setup

IMPORTER = "plan-pricing-projection"
SPEC = workers._BY_IMPORTER_ROLE[IMPORTER, "start"]
PURPOSE = "healthporta.com/worker-purpose"
DSN = policy.FACTOR_DSN_ENV
POLICY = "HLTHPRT_SOURCE_PROFILE_ROLE_POLICY_FILE"


def _launch_inputs(monkeypatch, contract=FACTOR_CONTRACT):
    request, native = _coordinates(IMPORTER)
    native.update(
        triggered_by="release",
        idempotency_key="plan-pricing-projection:" + "a" * 64,
        params={"projection_contract": contract},
        worker_contract=contract,
        worker_queue=native["metrics"]["queue"],
        worker_function=native["metrics"]["function"],
        worker_job_id=native["metrics"]["job_id"],
    )
    scope_by_name = {"workerClasses": [SPEC.worker_class], "importers": [IMPORTER], "purposes": [policy.FACTOR_PURPOSE]}
    connection_by_field = {"name": DSN, "key": "dsn", "secretName": "pricing-connection", **scope_by_name}
    mount_by_field = {
        "name": "role-policy",
        "secretName": "pricing-roles",
        "mountPath": "/var/run/pricing",
        "readOnly": True,
        **scope_by_name,
    }
    monkeypatch.setenv(
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON",
        json.dumps(
            [
                connection_by_field,
                {
                    "name": "ORDINARY_ONLY_TOKEN",
                    "key": "token",
                    "secretName": "ordinary",
                    "excludedPurposes": [policy.FACTOR_PURPOSE],
                },
            ]
        ),
    )
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_VOLUME_MOUNTS_JSON", json.dumps([mount_by_field]))
    monkeypatch.setenv(POLICY, "/var/run/pricing/roles.json")
    monkeypatch.setenv(
        WORK_LIMITS_SETTING,
        json.dumps(
            dict.fromkeys(
                (
                    "code_membership_probes",
                    "projection_membership_probes",
                    "code_member_cells",
                    "projection_member_cells",
                ),
                1000,
            )
        ),
    )
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", _GENERIC_IMAGE)
    return request, native


@pytest.mark.asyncio
@pytest.mark.parametrize("contract", [FACTOR_CONTRACT, PROJECTION_CONTRACT])
async def test_guarded_projection_job_uses_only_persisted_contract(monkeypatch, contract):
    request, native = _launch_inputs(monkeypatch, contract)
    request.update(
        triggered_by="release",
        factor_publication_job=list(_admitted(request, native).admitted_job),
        params={"projection_contract": FACTOR_CONTRACT},
    )
    _guarded_setup(monkeypatch, native, [])
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", _GENERIC_IMAGE)
    manifests = []
    monkeypatch.setattr(workers, "_kubernetes_request", lambda _method, _path, manifest: manifests.append(manifest))
    outcome = await workers.guarded_ensure_worker(request)
    assert outcome["status"] == "started"
    (job,) = manifests
    pod = job["spec"]["template"]["spec"]
    env_by_name = {entry["name"]: entry for entry in pod["containers"][0]["env"]}
    assert env_by_name["HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"]["value"] == native["worker_job_id"]
    assert pod["containers"][0]["command"][-2:] == ["worker-once", SPEC.worker_class]
    assert ("ORDINARY_ONLY_TOKEN" in env_by_name) is (contract == PROJECTION_CONTRACT)
    if contract == FACTOR_CONTRACT:
        assert env_by_name[DSN]["valueFrom"]["secretKeyRef"] == {"name": "pricing-connection", "key": "dsn"}
        assert env_by_name[POLICY]["value"] == "/var/run/pricing/roles.json"
        assert (
            job["spec"]["template"]["metadata"]["labels"][PURPOSE]
            == job["metadata"]["labels"][PURPOSE]
            == policy.FACTOR_PURPOSE
        )
        assert job["metadata"]["annotations"]["healthporta.com/importers"] == IMPORTER
        assert job["spec"]["activeDeadlineSeconds"] == 21630 and job["spec"]["backoffLimit"] == 0
        assert env_by_name["HLTHPRT_PTG_CANDIDATE_AUDIT_JOB_TIMEOUT"]["value"] == "21600"
    else:
        assert DSN not in env_by_name and POLICY not in env_by_name and PURPOSE not in job["metadata"]["labels"]
        assert not any(
            volume.get("secret", {}).get("secretName") == "pricing-roles" for volume in pod.get("volumes", [])
        )


@pytest.mark.asyncio
async def test_factor_publication_requires_reserved_release_and_recorded_job(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    connection = AsyncMock()
    for change in ({"triggered_by": "api"}, {"idempotency_key": "ordinary-request"}):
        connection.fetchrow.return_value = {**native, **change}
        with pytest.raises(ValueError):
            await policy.admit_pricing_worker(connection, native["run_id"])
    connection.fetchrow.return_value = native
    admitted = _admitted(request, native)
    admitted.factor_publication_job = await policy.admit_pricing_worker(connection, native["run_id"])
    for field in ("job_id", "queue", "image", "worker_class", "importer", "run_id", "role", "import_id"):
        altered = deepcopy(admitted)
        altered[field] = "changed"
        with pytest.raises(ValueError):
            workers._worker_job_manifest(SPEC, altered, _GENERIC_IMAGE)
    request_dict = dict(admitted, factor_publication_job=admitted.factor_publication_job)
    assert not policy.is_factor_publication(SPEC, request_dict)


@pytest.mark.asyncio
async def test_publisher_worker_reuse_rechecks_inputs_and_limits(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    connection = AsyncMock()
    connection.fetchrow.return_value = native
    admitted = _admitted(request, native)
    admitted.factor_publication_job = await policy.admit_pricing_worker(connection, native["run_id"])
    manifest = workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    assert policy.release_worker_job_set_matches(SPEC, admitted, [manifest])
    assert not policy.release_worker_job_set_matches(SPEC, _admitted(request, native), [manifest])
    for change in ("image", "dsn", "mount", "target", "label", "resources", "parallelism", "deadline"):
        altered = deepcopy(manifest)
        pod = altered["spec"]["template"]["spec"]
        env_by_name = {entry["name"]: entry for entry in pod["containers"][0]["env"]}
        if change == "image":
            pod["containers"][0]["image"] = "registry.example/changed"
        if change == "dsn":
            env_by_name[DSN]["valueFrom"]["secretKeyRef"]["name"] = "other"
        if change == "mount":
            pod["volumes"][-1]["secret"]["secretName"] = "other"
        if change == "target":
            env_by_name["HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"]["value"] = "other"
        if change == "label":
            altered["spec"]["template"]["metadata"]["labels"].pop(PURPOSE)
        if change == "resources":
            pod["containers"][0]["resources"] = {"limits": {"memory": "1Mi"}}
        if change == "parallelism":
            altered["spec"]["parallelism"] = 2
        if change == "deadline":
            altered["spec"]["activeDeadlineSeconds"] = 259200
        assert not policy.release_worker_job_set_matches(SPEC, admitted, [altered])


def test_selector_requires_both_scoped_inputs(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    admitted = _admitted(request, native)
    admitted.factor_publication_job = admitted.admitted_job
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_VOLUME_MOUNTS_JSON", "[]")
    with pytest.raises(ValueError, match="configuration_missing"):
        workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    monkeypatch.setenv(
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON",
        json.dumps([{"name": DSN, "secretName": "pricing-connection", "key": "dsn"}]),
    )
    with pytest.raises(ValueError, match="selector_invalid"):
        workers._worker_job_secret_env("process.Geo", launch_request=None)


def _apply_kubernetes_defaults(job):
    container = job["spec"]["template"]["spec"]["containers"][0]
    container.setdefault("resources", {})
    for entry in container["env"]:
        if entry.get("value") == "":
            del entry["value"]


def test_publisher_worker_reuse_matches_canonical_quantities(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_CPU_REQUEST", "0.5")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_MEMORY_REQUEST", "1.5Gi")
    admitted = _admitted(request, native)
    admitted.factor_publication_job = admitted.admitted_job
    stored = workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    resources = stored["spec"]["template"]["spec"]["containers"][0]["resources"]
    assert resources["requests"] == {"cpu": "0.5", "memory": "1.5Gi"}
    resources["requests"] = {"cpu": "500m", "memory": "1536Mi"}
    assert policy.release_worker_job_set_matches(SPEC, admitted, [stored])
    resources["requests"]["cpu"] = "501m"
    assert not policy.release_worker_job_set_matches(SPEC, admitted, [stored])
    resources["requests"]["cpu"] = "invalid"
    assert not policy.release_worker_job_set_matches(SPEC, admitted, [stored])


def test_publisher_worker_reuse_matches_kubernetes_empty_defaults(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    monkeypatch.delenv("HLTHPRT_IMPORT_NODE_ID", raising=False)
    monkeypatch.setattr(workers, "_worker_job_resources", lambda *_: {})
    admitted = _admitted(request, native)
    admitted.factor_publication_job = admitted.admitted_job
    stored = workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    container = stored["spec"]["template"]["spec"]["containers"][0]
    assert "resources" not in container
    _apply_kubernetes_defaults(stored)
    env_by_name = {entry["name"]: entry for entry in container["env"]}
    assert env_by_name["HLTHPRT_IMPORT_NODE_ID"] == {"name": "HLTHPRT_IMPORT_NODE_ID"}
    assert policy.release_worker_job_set_matches(SPEC, admitted, [stored])
    env_by_name["HLTHPRT_IMPORT_NODE_ID"]["value"] = "changed"
    assert not policy.release_worker_job_set_matches(SPEC, admitted, [stored])
    env_by_name["HLTHPRT_IMPORT_NODE_ID"].pop("value")
    container["env"].reverse()
    assert not policy.release_worker_job_set_matches(SPEC, admitted, [stored])
    container["env"].reverse()
    env_by_name[DSN].pop("valueFrom")
    assert not policy.release_worker_job_set_matches(SPEC, admitted, [stored])


def test_padded_publisher_credential_requires_full_scope(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    setting = "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON"
    selection = json.loads(os.environ[setting])[0]
    selection["name"] = " " + DSN + " "
    monkeypatch.setenv(setting, json.dumps([selection]))
    assert workers._worker_job_secret_env(SPEC.worker_class, launch_request=request) == []
    admitted = _admitted(request, native)
    admitted.factor_publication_job = admitted.admitted_job
    (entry,) = workers._worker_job_secret_env(SPEC.worker_class, launch_request=admitted)
    assert entry == {"name": DSN, "valueFrom": {"secretKeyRef": {"name": "pricing-connection", "key": "dsn"}}}
    del selection["purposes"], selection["importers"]
    monkeypatch.setenv(setting, json.dumps([selection]))
    with pytest.raises(ValueError, match="selector_invalid"):
        workers._worker_job_secret_env(SPEC.worker_class, launch_request=request)


def test_worker_registry_observes_active_pricing_publisher_without_admitting_reuse(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    admitted = _admitted(request, native)
    admitted.factor_publication_job = admitted.admitted_job
    job = workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    job["status"] = {"active": 1}

    def observe(method, path, body=None):
        assert method == "GET" and "/jobs?" in path and body is None
        return {"items": [job]}

    monkeypatch.setattr(workers, "_WORKERS", (SPEC,))
    monkeypatch.setenv("HLTHPRT_WORKER_LAUNCHER", "kubernetes")
    monkeypatch.setattr(workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(workers, "_kubernetes_namespace", lambda: "example")
    monkeypatch.setattr(workers, "_kubernetes_request", observe)
    (observed,) = workers.worker_registry()
    assert observed["running"] and observed["active_jobs"] == 1
    assert observed["job_name"] == job["metadata"]["name"]
    assert workers._kubernetes_worker_state(SPEC, request)["job_status"] == "purpose_mismatch"


@pytest.mark.asyncio
async def test_existing_named_job_requires_matching_native_target(monkeypatch):
    request, native = _launch_inputs(monkeypatch)
    connection = AsyncMock()
    connection.fetchrow.return_value = native
    admitted = _admitted(request, native)
    admitted.factor_publication_job = await policy.admit_pricing_worker(connection, native["run_id"])
    desired = workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    monkeypatch.setattr(workers, "_kubernetes_namespace", lambda: "example")
    monkeypatch.setattr(workers, "_worker_state", lambda *_: {"running": False})
    stored = deepcopy(desired)
    _apply_kubernetes_defaults(stored)
    recorded_methods = []

    def existing(method, path, body=None):
        recorded_methods.append(method)
        if method == "POST":
            raise workers._KubernetesApiError(409, "already exists")
        assert path.endswith("/" + stored["metadata"]["name"])
        return stored

    monkeypatch.setattr(workers, "_kubernetes_request", existing)
    assert workers._ensure_kubernetes_job(SPEC, admitted, {})["status"] == "exists"
    stored["spec"]["template"]["metadata"]["labels"]["healthporta.com/role"] = "finish"
    assert workers._ensure_kubernetes_job(SPEC, admitted, {})["status"] == "failed"
    assert recorded_methods == ["POST", "GET", "POST", "GET"]


@pytest.mark.asyncio
async def test_native_admission_reads_contract_and_queue_from_persisted_json(monkeypatch):
    from tests.test_plan_pricing_projection_postgres import POSTGRES_DSN_ENV, TEST_DATABASE_PATTERN

    dsn = os.getenv(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {POSTGRES_DSN_ENV} for the PostgreSQL proof")
    request, native = _launch_inputs(monkeypatch)
    schema = "factor_worker_" + uuid4().hex
    monkeypatch.setattr(policy, "plan_release_schema", lambda: schema)
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        assert TEST_DATABASE_PATTERN.search(await conn.fetchval("SELECT current_database()"))
        async with conn.transaction():
            await conn.execute(f'CREATE SCHEMA "{schema}"')
            relation = f'"{schema}".import_run'
            await conn.execute(
                f"CREATE TABLE {relation} (run_id text,importer text,idempotency_key text,triggered_by text,params jsonb,metrics jsonb,status text)"
            )
            await conn.execute(
                f"INSERT INTO {relation} VALUES ($1,$2,$3,$4,$5::jsonb,$6::jsonb,'queued')",
                native["run_id"],
                IMPORTER,
                native["idempotency_key"],
                "release",
                json.dumps(native["params"]),
                json.dumps(native["metrics"]),
            )
            assert await policy.admit_pricing_worker(conn, native["run_id"]) == _admitted(request, native).admitted_job
            await conn.execute(f"UPDATE {relation} SET status='canceling'")
            with pytest.raises(ValueError, match="worker_factor_inactive"):
                await policy.admit_pricing_worker(conn, native["run_id"])
            await conn.execute(
                f"UPDATE {relation} SET params=$1::jsonb", json.dumps({"projection_contract": PROJECTION_CONTRACT})
            )
            assert await policy.admit_pricing_worker(conn, native["run_id"]) is None
            await conn.execute(f'DROP SCHEMA "{schema}" CASCADE')
    finally:
        await conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["plan-pricing-projection:", "plan-pricing-projection-retry:"])
@pytest.mark.parametrize("found", [False, True])
async def test_exact_import_lookup_identifies_an_empty_or_terminal_result(monkeypatch, prefix, found):
    from sanic.request import RequestParameters

    from api import control
    from tests.test_control_imports_api import authed_request

    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    key = prefix + "a" * 64
    filter_by_name = {"importer": IMPORTER, "idempotency_key": key}
    run_by_field = {"run_id": "run_example", "status": "failed", **filter_by_name}

    async def lookup(importer, idempotency_key):
        assert (importer, idempotency_key) == (IMPORTER, key)
        return run_by_field if found else None

    monkeypatch.setattr(control, "find_importer_run_by_idempotency_key", lookup)
    selectors = RequestParameters({name: [value] for name, value in {**filter_by_name, "limit": "1"}.items()})
    reply = await control.control_list_imports(authed_request(args=selectors))
    assert json.loads(reply.body) == {
        "items": [run_by_field] if found else [],
        "next_cursor": None,
        "applied_filters": filter_by_name,
    }


@pytest.mark.asyncio
async def test_exact_import_lookup_preserves_operator_scope(monkeypatch):
    from sanic.exceptions import BadRequest, Forbidden
    from sanic.request import RequestParameters

    from api import control
    from tests.test_control_imports_api import authed_request

    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    key = "plan-pricing-projection:" + "a" * 64
    query_by_name = {"importer": IMPORTER, "idempotency_key": key}
    with pytest.raises(Forbidden):
        await control.control_list_imports(authed_request(headers={}, args=query_by_name))
    for invalid in (
        {"importer": ["different"]},
        {"idempotency_key": ["invalid"]},
        {"status": ["running"]},
        {"idempotency_key": [key, key]},
    ):
        selectors = RequestParameters({**{name: [value] for name, value in query_by_name.items()}, **invalid})
        with pytest.raises(BadRequest):
            await control.control_list_imports(authed_request(args=selectors))
