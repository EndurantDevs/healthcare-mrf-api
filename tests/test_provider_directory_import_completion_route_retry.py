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


def _completion_retry_rows(depth, *, failed_completion_count=1, proxied=False, parent_cooldown_entries=()):
    lineage_records = _completion_rows(depth, proxied=proxied, parent_cooldown_entries=parent_cooldown_entries)
    root = lineage_records[0]
    stopped_parent = lineage_records[-2]
    child = lineage_records[-1]
    source_id = stopped_parent["params"]["source_ids"][0]
    endpoint_scope = stopped_parent["params"]["provider_directory_endpoint_scope"]
    previous = stopped_parent
    intermediates = []
    for index in range(failed_completion_count):
        run_id = f"run_{'c' * 30}{index + 1:02x}"
        attempt_number = previous["params"].get("provider_directory_pagination_attempt", 1) + 1
        params_by_name = {
            **deepcopy(stopped_parent["params"]),
            "retry_of_run_id": previous["run_id"],
            "provider_directory_pagination_root_run_id": root["run_id"],
            "provider_directory_pagination_attempt": attempt_number,
            "import_completion": _completion_request(root["run_id"], previous["run_id"]),
        }
        source_audit_by_field = {
            **deepcopy(params_by_name),
            "provider_directory_endpoint_scope_resolved": endpoint_scope,
            "pagination_checkpoints_enabled": True,
            "full_refresh": True,
            "bulk_export": False,
            "allow_retained_pagination_reset": False,
            "resource_limit": 0,
            "page_limit": 0,
            "resource_rows": {},
            "resource_fetch_stats": {},
        }
        failed_completion_by_field = {
            **deepcopy(stopped_parent),
            "run_id": run_id,
            "status": "failed",
            "retry_of_run_id": previous["run_id"],
            "params": params_by_name,
            "source_audit": source_audit_by_field,
        }
        if proxied:
            binding_by_field, cooldowns_by_field = _proxy_snapshot(source_id, endpoint_scope, [])
            failed_completion_by_field["source_http_proxy_binding"] = dict(binding_by_field)
            failed_completion_by_field["source_http_proxy_cooldowns"] = dict(cooldowns_by_field)
            failed_completion_by_field["source_audit"]["source_http_proxy"] = {
                "binding": dict(binding_by_field),
                "cooldowns": dict(cooldowns_by_field),
            }
        intermediates.append(failed_completion_by_field)
        previous = failed_completion_by_field
    child["retry_of_run_id"] = previous["run_id"]
    child["params"]["retry_of_run_id"] = previous["run_id"]
    child["params"]["provider_directory_pagination_attempt"] = (
        previous["params"]["provider_directory_pagination_attempt"] + 1
    )
    child["params"]["import_completion"] = _completion_request(root["run_id"], previous["run_id"])
    return [*lineage_records[:-1], *intermediates, child]


def _apply_intermediate_rejection_drift(drift_kind, lineage_records):
    intermediate = lineage_records[-2]
    child = lineage_records[-1]
    if drift_kind == "unstarted_canceled_between":
        unstarted_id = "run_" + "d" * 32
        unstarted_by_field = {
            **deepcopy(intermediate),
            "run_id": unstarted_id,
            "status": "canceled",
            "started_at": None,
            "finished_at": intermediate["finished_at"],
            "retry_of_run_id": intermediate["run_id"],
            "params": {
                **deepcopy(intermediate["params"]),
                "retry_of_run_id": intermediate["run_id"],
                "provider_directory_pagination_attempt": (
                    intermediate["params"]["provider_directory_pagination_attempt"] + 1
                ),
                "import_completion": _completion_request(lineage_records[0]["run_id"], intermediate["run_id"]),
            },
            "source_audit": None,
            "source_http_proxy_binding": None,
            "source_http_proxy_cooldowns": None,
        }
        child["retry_of_run_id"] = unstarted_id
        child["params"]["retry_of_run_id"] = unstarted_id
        child["params"]["provider_directory_pagination_attempt"] += 1
        child["params"]["import_completion"]["retry_of_run_id"] = unstarted_id
        lineage_records.insert(-1, unstarted_by_field)
        return
    drift_handler_by_kind = {
        "missing_completion": lambda: intermediate["params"].pop("import_completion"),
        "invalid_completion": lambda: intermediate["params"].__setitem__("import_completion", {"policy_id": "invalid"}),
        "completion_scope_mismatch": lambda: intermediate["params"]["import_completion"]["retained_counts"].__setitem__(
            "Practitioner", 24
        ),
        "completion_parent_mismatch": lambda: intermediate["params"]["import_completion"].__setitem__(
            "retry_of_run_id", "run_" + "e" * 32
        ),
        "nonzero_resource_rows": lambda: intermediate["source_audit"].__setitem__("resource_rows", {"Practitioner": 1}),
        "unknown_resource_rows": lambda: intermediate["source_audit"].__setitem__("resource_rows", {"Location": 0}),
        "bool_resource_rows": lambda: intermediate["source_audit"].__setitem__(
            "resource_rows", {"Practitioner": False}
        ),
        "nonempty_fetch_stats": lambda: intermediate["source_audit"].__setitem__(
            "resource_fetch_stats", {"Practitioner": {"pages": 1}}
        ),
        "missing_audit": lambda: intermediate.__setitem__("source_audit", None),
        "unstarted_intermediate": lambda: intermediate.__setitem__("started_at", None),
        "unfinished_intermediate": lambda: intermediate.__setitem__("finished_at", None),
        "intermediate_scope_drift": lambda: intermediate["params"].__setitem__("page_limit", 1),
        "unhonorable_intermediate_proxy": lambda: intermediate.__setitem__("source_http_proxy_binding", None),
    }
    drift_handler_by_kind[drift_kind]()


@pytest.mark.asyncio
@pytest.mark.parametrize(("depth", "failed_count", "proxied"), [(1, 1, False), (2, 1, True), (2, 2, True)])
async def test_import_completion_retry_after_failed_completion_preserves_stopped_parent(
    monkeypatch, depth, failed_count, proxied
):
    """Admit retries of failed zero-fetch completion attempts above a stopped canceled parent."""
    active_cooldown_by_field = {"proxy_id": "proxy-07", "retry_not_before": _ACTIVE_RETRY_NOT_BEFORE}
    lineage_records = _completion_retry_rows(
        depth,
        failed_completion_count=failed_count,
        proxied=proxied,
        parent_cooldown_entries=(active_cooldown_by_field,) if proxied else (),
    )
    stopped_parent = lineage_records[-(failed_count + 2)]
    before = deepcopy(lineage_records)
    connection, calls, route = configured_launch(monkeypatch, lineage_records)
    if proxied:
        _configure_proxy_route(monkeypatch, lineage_records)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    assert jobs[0]["spec"]["template"]["spec"]["containers"][0]["image"] == route["image"]
    if proxied:
        cooldowns_by_field = json.loads(_environment(jobs[0])[source.PROXY_COOLDOWNS_ENV]["value"])
        assert cooldowns_by_field["cooldowns"] == [active_cooldown_by_field]
    assert lineage_records == before
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, stopped_parent["run_id"])


@pytest.mark.asyncio
async def test_retained_proxy_completion_retry_after_failed_completion_preserves_cooldown(monkeypatch):
    """Preserve retained-proxy lineage and stopped-parent cooldown across failed completion retries."""
    active_cooldown_by_field = {"proxy_id": "proxy-07", "retry_not_before": _ACTIVE_RETRY_NOT_BEFORE}
    lineage_records = _completion_retry_rows(
        2, failed_completion_count=1, proxied=True, parent_cooldown_entries=(active_cooldown_by_field,)
    )
    lineage_records[0]["source_http_proxy_binding"] = None
    lineage_records[0]["source_http_proxy_cooldowns"] = None
    stopped_parent = lineage_records[-3]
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
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, stopped_parent["run_id"])


@pytest.mark.asyncio
async def test_import_completion_retry_publication_launch_accepts_failed_completion_chain(monkeypatch):
    """Preserve canceled-parent ancestry for publication after a retried completion run."""
    lineage_records = _completion_retry_rows(2, failed_completion_count=1, proxied=True)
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
    "drift_kind",
    [
        "missing_completion",
        "invalid_completion",
        "completion_scope_mismatch",
        "completion_parent_mismatch",
        "nonzero_resource_rows",
        "unknown_resource_rows",
        "bool_resource_rows",
        "nonempty_fetch_stats",
        "missing_audit",
        "unstarted_intermediate",
        "unfinished_intermediate",
        "intermediate_scope_drift",
        "unstarted_canceled_between",
        "unhonorable_intermediate_proxy",
    ],
)
async def test_import_completion_retry_refuses_invalid_failed_completion_intermediate(monkeypatch, drift_kind):
    """Fail closed when any failed completion intermediate drifts or fetched resources."""
    lineage_records = _completion_retry_rows(2, failed_completion_count=1, proxied=True)
    _apply_intermediate_rejection_drift(drift_kind, lineage_records)
    _connection, calls, _route = configured_launch(monkeypatch, lineage_records)
    _configure_proxy_route(monkeypatch, lineage_records)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


def _mark_canceled_completion_intermediate(intermediate_by_field, *, status="canceled", cancel_signal=None):
    intermediate_by_field["status"] = status
    intermediate_by_field["source_audit"].pop("resource_fetch_stats", None)
    intermediate_by_field["cancel_signal"] = (
        {
            "redis": True,
            "arq_cleanup": {"redis": True, "removed": True, "deleted_keys": 3},
            "kubernetes": {"enabled": True, "deleted": 0, "items": [], "worker_stopped": True},
        }
        if cancel_signal is None
        else cancel_signal
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("leaf_status", "cancel_signal"),
    [
        (
            "canceled",
            {
                "redis": True,
                "arq_cleanup": {"redis": True, "removed": True, "deleted_keys": 3},
                "kubernetes": {"enabled": True, "deleted": 0, "items": [], "worker_stopped": True},
            },
        ),
        ("cancelled", {"redis": True, "kubernetes": {"enabled": True, "deleted": 1, "items": []}}),
    ],
)
async def test_import_completion_retry_admits_canceled_completion_intermediate_with_stop_proof(
    monkeypatch, leaf_status, cancel_signal
):
    """Admit retries above a stopped canceled zero-fetch completion intermediate."""
    active_cooldown_by_field = {"proxy_id": "proxy-07", "retry_not_before": _ACTIVE_RETRY_NOT_BEFORE}
    lineage_records = _completion_retry_rows(
        2, failed_completion_count=2, proxied=True, parent_cooldown_entries=(active_cooldown_by_field,)
    )
    canceled_intermediate = lineage_records[-2]
    stopped_parent = lineage_records[-4]
    _mark_canceled_completion_intermediate(canceled_intermediate, status=leaf_status, cancel_signal=cancel_signal)
    before = deepcopy(lineage_records)
    connection, calls, route = configured_launch(monkeypatch, lineage_records)
    _configure_proxy_route(monkeypatch, lineage_records)
    launch_response = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert launch_response["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    assert jobs[0]["spec"]["template"]["spec"]["containers"][0]["image"] == route["image"]
    cooldowns_by_field = json.loads(_environment(jobs[0])[source.PROXY_COOLDOWNS_ENV]["value"])
    assert cooldowns_by_field["cooldowns"] == [active_cooldown_by_field]
    assert lineage_records == before
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, canceled_intermediate["run_id"])
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, stopped_parent["run_id"])


@pytest.mark.asyncio
async def test_import_completion_publication_launch_accepts_canceled_completion_intermediate(monkeypatch):
    """Preserve publication ancestry when an intermediate completion attempt was canceled."""
    lineage_records = _completion_retry_rows(2, failed_completion_count=2, proxied=True)
    _mark_canceled_completion_intermediate(lineage_records[-2])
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
    ("drift_kind", "active"),
    [
        ("missing_signal", False),
        ("worker_not_stopped", False),
        ("redis_false", False),
        ("identity_mismatch", False),
        ("nonzero_resource_rows", False),
        ("nonempty_fetch_stats", False),
        ("handoff", False),
        ("none", True),
    ],
)
async def test_import_completion_retry_refuses_unproven_or_active_canceled_completion_intermediate(
    monkeypatch, drift_kind, active
):
    """Fail closed when a canceled completion intermediate lacks stop proof or wrote data."""
    lineage_records = _completion_retry_rows(2, failed_completion_count=2, proxied=True)
    intermediate = lineage_records[-2]
    _mark_canceled_completion_intermediate(intermediate)
    match drift_kind:
        case "missing_signal":
            intermediate["cancel_signal"] = None
        case "worker_not_stopped":
            intermediate["cancel_signal"]["kubernetes"]["worker_stopped"] = False
        case "redis_false":
            intermediate["cancel_signal"]["redis"] = False
        case "identity_mismatch":
            intermediate["cancel_signal"]["arq_cleanup"]["identity_mismatch"] = True
        case "nonzero_resource_rows":
            intermediate["source_audit"]["resource_rows"] = {"Practitioner": 1}
        case "nonempty_fetch_stats":
            intermediate["source_audit"]["resource_fetch_stats"] = {"Practitioner": {"pages": 1}}
        case "handoff":
            intermediate["source_audit"]["source_candidate_handoffs"] = {"pdds_x": {"document": {}}}
    _connection, calls, _route = configured_launch(monkeypatch, lineage_records, active=active)
    _configure_proxy_route(monkeypatch, lineage_records)
    launch_response = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert launch_response["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)
