# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stopped acquisition parents can admit validated import-completion launches."""

import json
from copy import deepcopy

import pytest

from api import control_workers as workers
from api import provider_directory_source_worker as source
from process.import_completion_policy import IMPORT_COMPLETION_POLICY_ID
from tests.test_provider_directory_partition_source_retry import partition_rows
from tests.test_provider_directory_rooted_source_retry import configured_launch
from tests.test_provider_directory_source_proxy_launch import _environment, _pool_selector
from tests.test_provider_directory_source_worker_launch import IMAGE, RUN_ID

_ACTIVE_RETRY_NOT_BEFORE = "2099-01-01T00:15:00Z"
_PROXY_POOL_SECRET = "synthetic-proxy-pool"
_PROXY_POLICY_REVISION = "source-proxy-policy-v1"
_PROXY_POOL_REVISION = "source-proxy-pool-v2"


def _completion_request(root_run_id, parent_run_id):
    return {
        "policy_id": IMPORT_COMPLETION_POLICY_ID,
        "candidate_id": "pdds_" + "a" * 64,
        "acquisition_root_run_id": root_run_id,
        "retry_of_run_id": parent_run_id,
        "retained_counts": {"InsurancePlan": 10, "Practitioner": 25},
        "expected_counts": {"InsurancePlan": 10, "Practitioner": None},
        "accept_unknown_coverage": True,
    }


def _proxy_snapshot(source_id, endpoint_scope, cooldown_entries):
    binding_by_field = {
        "source_id": source_id,
        "endpoint_scope": endpoint_scope,
        "policy_revision": _PROXY_POLICY_REVISION,
        "pool_revision": _PROXY_POOL_REVISION,
    }
    cooldowns_by_field = {
        "origin": "https://example.test",
        "version": 1,
        "cooldowns": cooldown_entries,
        "pool_revision": _PROXY_POOL_REVISION,
    }
    return binding_by_field, cooldowns_by_field


def _completion_rows(depth, *, proxied=False, parent_cooldown_entries=()):
    lineage_records = partition_rows(depth)
    root = lineage_records[0]
    parent = lineage_records[-2]
    child = lineage_records[-1]
    parent["source_audit"].pop("active_source_groups", None)
    if proxied:
        source_id = parent["params"]["source_ids"][0]
        endpoint_scope = parent["params"]["provider_directory_endpoint_scope"]
        root_binding_by_field, root_cooldowns_by_field = _proxy_snapshot(source_id, endpoint_scope, [])
        if depth > 1:
            root["source_http_proxy_binding"] = dict(root_binding_by_field)
            root["source_http_proxy_cooldowns"] = dict(root_cooldowns_by_field)
        parent_binding_by_field, parent_cooldowns_by_field = _proxy_snapshot(
            source_id, endpoint_scope, list(parent_cooldown_entries)
        )
        parent["source_http_proxy_binding"] = dict(parent_binding_by_field)
        parent["source_http_proxy_cooldowns"] = dict(parent_cooldowns_by_field)
        parent["source_audit"]["source_http_proxy"] = {
            "binding": dict(parent_binding_by_field),
            "cooldowns": dict(parent_cooldowns_by_field),
        }
    child["params"]["import_completion"] = _completion_request(root["run_id"], parent["run_id"])
    return lineage_records


def _configure_proxy_route(monkeypatch, lineage_records):
    source_id = lineage_records[-1]["params"]["source_ids"][0]
    endpoint_scope = lineage_records[-1]["params"]["provider_directory_endpoint_scope"]
    policy_by_field = {
        "version": 1,
        "revision": _PROXY_POLICY_REVISION,
        "sources": [{"source_id": source_id, "endpoint_scope": endpoint_scope, "use_proxy": True}],
    }
    monkeypatch.setenv(source.PROXY_POLICY_ENV, json.dumps(policy_by_field))
    monkeypatch.setenv(source.PROXY_POOL_REVISION_ENV, _PROXY_POOL_REVISION)
    monkeypatch.setenv(source.PROXY_POOL_SECRET_ENV, _PROXY_POOL_SECRET)
    existing_selectors = json.loads(workers.os.environ["HLTHPRT_WORKER_JOB_SECRET_ENV_JSON"])
    monkeypatch.setenv(
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON",
        json.dumps([*existing_selectors, {**_pool_selector(), "secretName": _PROXY_POOL_SECRET}]),
    )


def _apply_rejection_drift(drift_kind, parent, child):
    if drift_kind == "none":
        return
    drift_handler_by_kind = {
        "invalid_completion": lambda: child["params"].__setitem__("import_completion", {"policy_id": "invalid"}),
        "wrong_root": lambda: child["params"]["import_completion"].__setitem__(
            "acquisition_root_run_id", "run_" + "e" * 32
        ),
        "wrong_parent": lambda: child["params"]["import_completion"].__setitem__("retry_of_run_id", "run_" + "e" * 32),
        "parent_has_completion": lambda: parent["params"].__setitem__(
            "import_completion", deepcopy(child["params"]["import_completion"])
        ),
        "scope_drift": lambda: child["params"].__setitem__("page_limit", 1),
        "reset_enabled": lambda: child["params"].__setitem__("allow_retained_pagination_reset", True),
        "audit_missing": lambda: parent.__setitem__("source_audit", None),
        "audit_mismatch": lambda: parent["source_audit"].__setitem__("source_ids", ["other-source"]),
        "unstarted_parent": lambda: parent.__setitem__("started_at", None),
        "unfinished_parent": lambda: parent.__setitem__("finished_at", None),
        "proxied_without_completion": lambda: child["params"].pop("import_completion"),
    }
    drift_handler_by_kind[drift_kind]()


@pytest.mark.asyncio
@pytest.mark.parametrize("depth", [1, 2])
async def test_import_completion_launches_after_stopped_canceled_parent(monkeypatch, depth):
    """Admit stopped canceled parents for direct import-completion children."""
    lineage_records = _completion_rows(depth, proxied=False)
    before = deepcopy(lineage_records)
    connection, calls, route = configured_launch(monkeypatch, lineage_records)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    assert jobs[0]["spec"]["template"]["spec"]["containers"][0]["image"] == route["image"]
    assert lineage_records == before
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_records[-2]["run_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize("depth", [1, 2])
async def test_proxied_completion_preserves_stopped_parent_cooldown(monkeypatch, depth):
    """Carry the stopped canceled parent's active proxy cooldown into the completion Job."""
    active_cooldown_by_field = {"proxy_id": "proxy-07", "retry_not_before": _ACTIVE_RETRY_NOT_BEFORE}
    lineage_records = _completion_rows(depth, proxied=True, parent_cooldown_entries=(active_cooldown_by_field,))
    before = deepcopy(lineage_records)
    connection, calls, route = configured_launch(monkeypatch, lineage_records)
    _configure_proxy_route(monkeypatch, lineage_records)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    assert jobs[0]["spec"]["template"]["spec"]["containers"][0]["image"] == route["image"]
    cooldowns_by_field = json.loads(_environment(jobs[0])[source.PROXY_COOLDOWNS_ENV]["value"])
    assert cooldowns_by_field["cooldowns"] == [active_cooldown_by_field]
    assert lineage_records == before
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_records[-2]["run_id"])


@pytest.mark.asyncio
async def test_retained_proxy_completion_preserves_direct_prefix_and_stopped_parent_cooldown(monkeypatch):
    """Preserve direct root lineage and stopped-parent cooldown across retained-proxy activation."""
    active_cooldown_by_field = {"proxy_id": "proxy-07", "retry_not_before": _ACTIVE_RETRY_NOT_BEFORE}
    lineage_records = _completion_rows(2, proxied=True, parent_cooldown_entries=(active_cooldown_by_field,))
    lineage_records[0]["source_http_proxy_binding"] = None
    lineage_records[0]["source_http_proxy_cooldowns"] = None
    before = deepcopy(lineage_records)
    connection, calls, route = configured_launch(monkeypatch, lineage_records)
    routes = json.loads(workers.os.environ[source.ROUTES_ENV])
    routes[0].pop("allow_retained_retries", None)
    routes[0]["root_run_id"] = lineage_records[0]["run_id"]
    routes[0]["retained_proxy"] = {
        "last_direct_run_id": lineage_records[0]["run_id"],
        "policy_revision": _PROXY_POLICY_REVISION,
        "pool_revision": _PROXY_POOL_REVISION,
        "secret_name": _PROXY_POOL_SECRET,
        "partition_concurrency": 64,
    }
    monkeypatch.setenv(source.ROUTES_ENV, json.dumps(routes))
    existing_selectors = json.loads(workers.os.environ["HLTHPRT_WORKER_JOB_SECRET_ENV_JSON"])
    monkeypatch.setenv(
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON",
        json.dumps([*existing_selectors, {**_pool_selector(), "secretName": _PROXY_POOL_SECRET}]),
    )
    launch_response = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert launch_response["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    job_environment_by_name = _environment(jobs[0])
    assert jobs[0]["spec"]["template"]["spec"]["containers"][0]["image"] == route["image"]
    assert jobs[0]["metadata"]["annotations"]["healthporta.com/source-root-run-id"] == lineage_records[0]["run_id"]
    assert job_environment_by_name[source.PARTITION_CONCURRENCY_ENV]["value"] == "64"
    assert json.loads(job_environment_by_name[source.PROXY_COOLDOWNS_ENV]["value"])["cooldowns"] == [
        active_cooldown_by_field
    ]
    assert lineage_records == before
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_records[-2]["run_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize("proxy_drift", ["direct_route", "missing_binding", "bad_cooldown_revision"])
async def test_proxied_completion_refuses_unhonorable_stopped_parent_proxy_snapshot(monkeypatch, proxy_drift):
    """Fail closed when a stopped canceled parent's proxy snapshot cannot be honored."""
    active_cooldown_by_field = {"proxy_id": "proxy-07", "retry_not_before": _ACTIVE_RETRY_NOT_BEFORE}
    lineage_records = _completion_rows(2, proxied=True, parent_cooldown_entries=(active_cooldown_by_field,))
    parent = lineage_records[-2]
    _connection, calls, _route = configured_launch(monkeypatch, lineage_records)
    if proxy_drift != "direct_route":
        _configure_proxy_route(monkeypatch, lineage_records)
    if proxy_drift == "missing_binding":
        parent["source_http_proxy_binding"] = None
    elif proxy_drift == "bad_cooldown_revision":
        parent["source_http_proxy_cooldowns"]["pool_revision"] = "unrelated-pool"
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


@pytest.mark.asyncio
async def test_import_completion_publication_launch_accepts_stopped_canceled_parent(monkeypatch):
    """Preserve canceled-parent ancestry when publication follows a succeeded completion run."""
    lineage_records = _completion_rows(2, proxied=True)
    lineage_records[-1]["status"] = "succeeded"
    connection, _calls, route = configured_launch(monkeypatch, lineage_records)
    launch = source.FHIRSourcePublicationLaunch(
        RUN_ID,
        f"provider_directory_start_{RUN_ID}",
        IMAGE,
        root_run_id=lineage_records[0]["run_id"],
        secret_name=route["secret_name"],
        source_id=route["source_id"],
        endpoint_scope=route["endpoint_scope"],
        retry_of_run_id=lineage_records[-2]["run_id"],
        attempt_id=f"{RUN_ID}:{'a' * 32}",
        handoff_sha256="b" * 64,
    )
    admitted = await source.require_fhir_source_route_ancestry(connection, launch)
    assert admitted == launch


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("drift_kind", "active", "unavailable"),
    [
        ("invalid_completion", False, False),
        ("wrong_root", False, False),
        ("wrong_parent", False, False),
        ("parent_has_completion", False, False),
        ("scope_drift", False, False),
        ("reset_enabled", False, False),
        ("audit_missing", False, False),
        ("audit_mismatch", False, False),
        ("unstarted_parent", False, False),
        ("unfinished_parent", False, False),
        ("proxied_without_completion", False, False),
        ("none", True, False),
        ("none", False, True),
    ],
)
async def test_import_completion_refuses_invalid_or_active_canceled_parent(
    monkeypatch, drift_kind, active, unavailable
):
    """Fail closed when completion proof, audit scope, or parent quiescence drifts."""
    lineage_records = _completion_rows(2, proxied=True)
    _apply_rejection_drift(drift_kind, lineage_records[-2], lineage_records[-1])
    _connection, calls, _route = configured_launch(monkeypatch, lineage_records, active=active, unavailable=unavailable)
    _configure_proxy_route(monkeypatch, lineage_records)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)
