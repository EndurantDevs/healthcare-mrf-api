# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normal Source launch after stopped rooted cancellation keeps exact authority."""

import json
import urllib.parse
from copy import deepcopy
from datetime import UTC, datetime

import pytest

from api import control_workers as workers
from api import provider_directory_source_worker as source
from process.provider_directory_rooted_graph_source_contract import (
    PROVIDER_DIRECTORY_ROOTED_GRAPH_API_BASE,
    PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
)
from process.provider_directory_rooted_graph_worker import ACQUISITION_FLAGS
from tests.test_provider_directory_rooted_graph_worker import operation
from tests.test_provider_directory_source_worker_launch import (
    IMAGE,
    ORDINARY_IMAGE,
    RUN_ID,
    SPEC,
    _both_source_secrets,
    _mock_original_worker_control,
    _recorded,
)


def rooted_rows(depth):
    root_id = "run_" + "b" * 32
    params_by_name = {
        **ACQUISITION_FLAGS,
        "rooted_graph": operation(),
        "source_ids": [PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID],
        "provider_directory_endpoint_scope": PROVIDER_DIRECTORY_ROOTED_GRAPH_API_BASE,
    }
    lineage_rows = [
        {
            **_recorded(),
            "run_id": root_id,
            "status": "canceled",
            "retry_of_run_id": None,
            "params": params_by_name,
            "started_at": datetime(2026, 1, 1, tzinfo=UTC),
            "finished_at": datetime(2026, 1, 2, tzinfo=UTC),
            "phase_detail": "process_data canceled",
        }
    ]
    for index in range(depth):
        parent_id = lineage_rows[-1]["run_id"]
        lineage_rows.append(
            {
                **_recorded(),
                "run_id": RUN_ID if index == depth - 1 else "run_" + "c" * 32,
                "status": "queued" if index == depth - 1 else "canceled",
                "retry_of_run_id": parent_id,
                "params": {
                    **deepcopy(params_by_name),
                    "retry_of_run_id": parent_id,
                    "provider_directory_pagination_root_run_id": root_id,
                },
                "started_at": datetime(2026, 1, 3, tzinfo=UTC),
                "finished_at": datetime(2026, 1, 4, tzinfo=UTC),
            }
        )
    return lineage_rows


def configured_launch(monkeypatch, lineage_rows, *, active=False, unavailable=False):
    """Keep real Source admission, ancestry, manifest rendering and worker creation."""
    route_by_field = {
        "root_run_id": None,
        "source_id": lineage_rows[-1]["params"]["source_ids"][0],
        "endpoint_scope": lineage_rows[-1]["params"]["provider_directory_endpoint_scope"],
        "image": ORDINARY_IMAGE,
        "secret_name": "synthetic-successor",
        "allow_retained_retries": True,
    }
    monkeypatch.setenv(source.IMAGE_ENV, IMAGE)
    monkeypatch.setenv(source.ROUTES_ENV, json.dumps([route_by_field]))
    _both_source_secrets(monkeypatch)
    connection, calls = _mock_original_worker_control(monkeypatch, lineage_rows[-1], lineage_rows, {})
    ancestor_by_selector = {
        workers._kubernetes_label_selector(
            SPEC, {"run_id": lineage_record["run_id"], "importer": "provider-directory-fhir"}
        ): lineage_record["run_id"]
        for lineage_record in lineage_rows[:-1]
    }

    def kubernetes(method, path, body=None):
        calls.append((method, path, body))
        if method == "POST":
            return body
        selector = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query).get("labelSelector", [None])[0]
        if selector in ancestor_by_selector:
            workers.acquire_control_run_worker_action_lock.assert_any_await(connection, ancestor_by_selector[selector])
            if unavailable:
                raise RuntimeError("synthetic lookup unavailable")
            if active:
                return {"items": [{"status": {"active": 1, "conditions": [], "phase": "Running"}}]}
        return {"items": []}

    monkeypatch.setattr(workers, "_kubernetes_request", kubernetes)
    return connection, calls, route_by_field


@pytest.mark.asyncio
@pytest.mark.parametrize("depth", [1, 2])
async def test_started_canceled_rooted_chain_launches_exact_v1_route_after_stop(monkeypatch, depth):
    lineage_rows = rooted_rows(depth)
    before = deepcopy(lineage_rows)
    connection, calls, route_by_field = configured_launch(monkeypatch, lineage_rows)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    job = jobs[0]
    pod = job["spec"]["template"]["spec"]
    assert pod["containers"][0]["image"] == route_by_field["image"]
    assert pod["containers"][0]["command"] == ["/usr/local/bin/fhir-source-worker"]
    assert [volume["secret"]["secretName"] for volume in pod["volumes"]] == [route_by_field["secret_name"]]
    assert job["metadata"]["annotations"]["healthporta.com/source-root-run-id"] == lineage_rows[0]["run_id"]
    assert lineage_rows == before
    for ancestor in lineage_rows[:-1]:
        workers.acquire_control_run_worker_action_lock.assert_any_await(connection, ancestor["run_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "drift",
    [
        "operation",
        "selector",
        "intermediate",
        "generic",
        "active",
        "unavailable",
        "unfinished",
        "proxy",
        "invalid_contract",
        "nonroot_parent",
    ],
)
async def test_rooted_canceled_retry_refuses_changed_or_active_authority(monkeypatch, drift):
    lineage_rows = rooted_rows(2 if drift == "intermediate" else 1)
    if drift in {"operation", "intermediate"}:
        changed_index = 1 if drift == "intermediate" else 0
        lineage_rows[changed_index]["params"]["rooted_graph"]["operation_key"] = "0" * 64
    if drift == "selector":
        lineage_rows[0]["params"]["rooted_graph"]["publication_acquisition_id"] = "pdrga_" + "0" * 48
    if drift == "generic":
        for lineage_record in lineage_rows:
            lineage_record["params"].pop("rooted_graph")
            lineage_record["params"].update(
                source_ids=["synthetic-source"], provider_directory_endpoint_scope="https://example.test/fhir"
            )
    if drift == "nonroot_parent":
        lineage_rows[0]["retry_of_run_id"] = "run_" + "e" * 32
    if drift == "invalid_contract":
        lineage_rows[0]["params"]["full_refresh"] = False
    if drift == "unfinished":
        lineage_rows[0]["finished_at"] = None
    if drift == "proxy":
        lineage_rows[0]["source_http_proxy_binding"] = {}
    _connection, calls, _route = configured_launch(
        monkeypatch, lineage_rows, active=drift == "active", unavailable=drift == "unavailable"
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


def _unserved_scan():
    """Return the live audit snapshot for a resource the source does not serve (Anthem: Endpoint)."""
    return {
        "error": None,
        "state": "unavailable",
        "attempt": 1,
        "complete": False,
        "rows_processed": None,
        "pages_processed": None,
    }


def _anthem_audit_by_field(retry_parent_id, root_ref):
    """Build a stopped Anthem audit: seven resource scans plus the unserved Endpoint scan."""
    from process import provider_directory_anthem as anthem

    scans_by_resource = {
        name: (
            {
                "error": None,
                "state": "complete",
                "attempt": 1,
                "complete": True,
                "rows_processed": 1746,
                "pages_processed": 2,
            }
            if name == "InsurancePlan"
            else {
                "error": None,
                "state": "fetching",
                "attempt": 1,
                "complete": False,
                "rows_processed": None,
                "pages_processed": None,
            }
        )
        for name in anthem.RESOURCES
    }
    scans_by_resource["Endpoint"] = _unserved_scan()
    timings_by_resource = {
        "Endpoint": {"fetch_mode": "not_started"},
        **{
            name: {"fetch_mode": "census" if name == "PractitionerRole" else "checkpointed_paged"}
            for name in anthem.RESOURCES
        },
    }
    return {
        "provider_directory_pagination_root_run_id": root_ref,
        "retry_of_run_id": retry_parent_id,
        "source_ids": [anthem.SOURCE_ID],
        "provider_directory_endpoint_scope": anthem.API_BASE,
        "provider_directory_endpoint_scope_resolved": anthem.API_BASE,
        "allow_retained_pagination_reset": False,
        "pagination_checkpoints_enabled": True,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "active_source_groups": [
            {
                "api_base": anthem.API_BASE,
                "source_ids": [anthem.SOURCE_ID],
                "source_count": 1,
                "resource_scans": scans_by_resource,
                "resource_fetch_timing": timings_by_resource,
            }
        ],
    }


def anthem_rows(depth):
    """Build a stopped Anthem partitioned lineage matching the live audit payload."""
    from process import provider_directory_anthem as anthem

    root_id = "run_" + "d" * 32
    params_by_name = {
        "probe": False,
        "open_only": False,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "import_resources": True,
        "defer_typed_materialization": True,
        "allow_retained_pagination_reset": False,
        "source_ids": [anthem.SOURCE_ID],
        "provider_directory_endpoint_scope": anthem.API_BASE,
    }
    lineage_rows = [
        {
            **_recorded(),
            "run_id": root_id,
            "status": "canceled",
            "retry_of_run_id": None,
            "params": deepcopy(params_by_name),
            "source_audit": _anthem_audit_by_field(None, None),
            "started_at": datetime(2026, 1, 1, tzinfo=UTC),
            "finished_at": datetime(2026, 1, 2, tzinfo=UTC),
            "phase_detail": "process_data canceled",
        }
    ]
    for index in range(depth):
        parent_id = lineage_rows[-1]["run_id"]
        is_leaf = index == depth - 1
        lineage_rows.append(
            {
                **_recorded(),
                "run_id": RUN_ID if is_leaf else "run_" + "f" * 32,
                "status": "queued" if is_leaf else "canceled",
                "retry_of_run_id": parent_id,
                "params": {
                    **deepcopy(params_by_name),
                    "retry_of_run_id": parent_id,
                    "provider_directory_pagination_root_run_id": root_id,
                    "provider_directory_pagination_attempt": index + 2,
                },
                "source_audit": None if is_leaf else _anthem_audit_by_field(parent_id, root_id),
                "started_at": None if is_leaf else datetime(2026, 1, 3, tzinfo=UTC),
                "finished_at": None if is_leaf else datetime(2026, 1, 4, tzinfo=UTC),
            }
        )
    return lineage_rows


def _apply_anthem_drift(lineage_rows, drift):
    source_group = lineage_rows[0]["source_audit"]["active_source_groups"][0]
    if drift == "unfinished":
        lineage_rows[0]["finished_at"] = None
        return
    if drift == "proxy":
        lineage_rows[0]["source_http_proxy_binding"] = {}
        return
    if drift == "scan_error":
        source_group["resource_scans"]["Location"]["error"] = "http_503"
        return
    if drift == "wrong_source":
        lineage_rows[0]["source_audit"]["source_ids"] = ["pdfhir_other"]
        source_group["source_ids"] = ["pdfhir_other"]
        for lineage_row in lineage_rows:
            lineage_row["params"]["source_ids"] = ["pdfhir_other"]
        return
    if drift == "reset_allowed":
        lineage_rows[0]["params"]["allow_retained_pagination_reset"] = True
        lineage_rows[0]["source_audit"]["allow_retained_pagination_reset"] = True
        return
    if drift == "bad_fetch_mode":
        source_group["resource_fetch_timing"]["PractitionerRole"]["fetch_mode"] = "unexpected_mode"
        return
    if drift == "incomplete_missing_error":
        source_group["resource_scans"]["Location"].update(state="incomplete", complete=False, error=None)
        return
    if drift == "incomplete_marked_complete":
        source_group["resource_scans"]["Location"].update(state="incomplete", complete=True, error="http_403")
        return
    if drift == "unserved_scan_rows":
        source_group["resource_scans"]["Endpoint"].update(rows_processed=5, pages_processed=1)
        return
    if drift == "unserved_scan_error":
        source_group["resource_scans"]["Endpoint"]["error"] = "http_404"
        return
    if drift == "missing_served_scan":
        del source_group["resource_scans"]["Location"]


@pytest.mark.asyncio
@pytest.mark.parametrize("depth", [1, 2])
async def test_started_canceled_anthem_chain_launches_exact_v1_route_after_stop(monkeypatch, depth):
    lineage_rows = anthem_rows(depth)
    if depth == 2:
        lineage_rows[1]["source_audit"]["active_source_groups"][0]["resource_scans"]["Organization"].update(
            error="http_503", attempt=3, state="fetching", complete=False
        )
        lineage_rows[1]["source_audit"]["active_source_groups"][0]["resource_scans"]["Location"].update(
            error="http_403", attempt=1, state="incomplete", complete=False
        )
    connection, calls, route_by_field = configured_launch(monkeypatch, lineage_rows)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    assert jobs[0]["spec"]["template"]["spec"]["containers"][0]["image"] == route_by_field["image"]
    for ancestor in lineage_rows[:-1]:
        workers.acquire_control_run_worker_action_lock.assert_any_await(connection, ancestor["run_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "drift",
    [
        "active",
        "unavailable",
        "unfinished",
        "proxy",
        "scan_error",
        "wrong_source",
        "reset_allowed",
        "bad_fetch_mode",
        "incomplete_missing_error",
        "incomplete_marked_complete",
        "unserved_scan_rows",
        "unserved_scan_error",
        "missing_served_scan",
    ],
)
async def test_anthem_canceled_retry_refuses_changed_or_active_authority(monkeypatch, drift):
    lineage_rows = anthem_rows(1)
    _apply_anthem_drift(lineage_rows, drift)
    _connection, calls, _route = configured_launch(
        monkeypatch, lineage_rows, active=drift == "active", unavailable=drift == "unavailable"
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


def _molina_proxy_payload(cooldown_iso_by_proxy):
    from process import provider_directory_molina as molina

    return {
        "binding": {
            "source_id": molina.SOURCE_ID,
            "endpoint_scope": molina.API_BASE,
            "policy_revision": "source-proxy-policy-v1",
            "pool_revision": "source-proxy-pool-v2",
        },
        "cooldowns": {
            "version": 1,
            "pool_revision": "source-proxy-pool-v2",
            "origin": "https://api.interop.molinahealthcare.com",
            "cooldowns": [
                {"proxy_id": proxy_id, "retry_not_before": retry_not_before}
                for proxy_id, retry_not_before in cooldown_iso_by_proxy.items()
            ],
        },
    }


def _molina_audit_by_field(retry_parent_id, root_ref, proxy_payload, *, role_fetch_mode="checkpointed_paged"):
    from process import provider_directory_molina as molina
    from process.provider_directory_fhir import _selected_resources

    resources = _selected_resources(None)
    scans_by_resource = {
        name: (
            {
                "error": None,
                "state": "fetching",
                "attempt": 1,
                "complete": False,
                "rows_processed": None,
                "pages_processed": None,
            }
            if name == "PractitionerRole"
            else {
                "error": None,
                "state": "complete",
                "attempt": 1,
                "complete": True,
                "rows_processed": 100,
                "pages_processed": 2,
            }
        )
        for name in resources
    }
    timings_by_resource = {
        name: {"fetch_mode": role_fetch_mode if name == "PractitionerRole" else "checkpoint_complete"}
        for name in resources
    }
    return {
        "provider_directory_pagination_root_run_id": root_ref,
        "retry_of_run_id": retry_parent_id,
        "source_ids": [molina.SOURCE_ID],
        "provider_directory_endpoint_scope": molina.API_BASE,
        "provider_directory_endpoint_scope_resolved": molina.API_BASE,
        "allow_retained_pagination_reset": False,
        "pagination_checkpoints_enabled": True,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "source_http_proxy": proxy_payload,
        "active_source_groups": [
            {
                "api_base": molina.API_BASE,
                "source_ids": [molina.SOURCE_ID],
                "source_count": 1,
                "resource_scans": scans_by_resource,
                "resource_fetch_timing": timings_by_resource,
            }
        ],
    }


def _molina_unstarted_row(root_id, stopped_id, params_by_name):
    unstarted_id = "run_" + "3" * 32
    return {
        **_recorded(),
        "run_id": unstarted_id,
        "status": "canceled",
        "retry_of_run_id": stopped_id,
        "params": {
            **deepcopy(params_by_name),
            "retry_of_run_id": stopped_id,
            "provider_directory_pagination_root_run_id": root_id,
            "provider_directory_pagination_attempt": 3,
        },
        "cancel_signal": {
            "redis": True,
            "removed": True,
            "deleted_job_key": True,
            "deleted_keys": 1,
            "queue": "arq:ProviderDirectoryFHIR",
            "job_id": "provider_directory_start_" + unstarted_id,
            "kubernetes": {"enabled": True, "namespace": "default", "deleted": 0, "items": []},
        },
        "source_audit": None,
        "source_http_proxy_binding": None,
        "source_http_proxy_cooldowns": None,
        "started_at": None,
        "finished_at": datetime(2026, 12, 4, 1, tzinfo=UTC),
        "phase_detail": "canceled before start",
    }


def _molina_stopped_row(root_id, stopped_id, params_by_name, stopped_proxy, role_fetch_mode):
    return {
        **_recorded(),
        "run_id": stopped_id,
        "status": "canceled",
        "retry_of_run_id": root_id,
        "params": {
            **deepcopy(params_by_name),
            "retry_of_run_id": root_id,
            "provider_directory_pagination_root_run_id": root_id,
            "provider_directory_pagination_attempt": 2,
        },
        "cancel_signal": {
            "redis": True,
            "kubernetes": {"enabled": True, "deleted": 1, "items": [{"deleted": True}]},
        },
        "source_audit": _molina_audit_by_field(root_id, root_id, stopped_proxy, role_fetch_mode=role_fetch_mode),
        "source_http_proxy_binding": stopped_proxy["binding"],
        "source_http_proxy_cooldowns": stopped_proxy["cooldowns"],
        "started_at": datetime(2026, 12, 3, tzinfo=UTC),
        "finished_at": datetime(2026, 12, 4, tzinfo=UTC),
        "phase_detail": "canceled active worker",
    }


def _molina_queued_row(root_id, parent_id, next_attempt, params_by_name):
    return {
        **_recorded(),
        "run_id": RUN_ID,
        "status": "queued",
        "retry_of_run_id": parent_id,
        "params": {
            **deepcopy(params_by_name),
            "retry_of_run_id": parent_id,
            "provider_directory_pagination_root_run_id": root_id,
            "provider_directory_pagination_attempt": next_attempt,
        },
        "source_audit": None,
        "source_http_proxy_binding": None,
        "source_http_proxy_cooldowns": None,
        "started_at": None,
        "finished_at": None,
    }


def _molina_rows(*, include_unstarted_intermediate=False, role_fetch_mode="checkpointed_paged"):
    """Build a stopped Molina proxied lineage matching the live audit payload."""
    from process import provider_directory_molina as molina

    root_id, stopped_id = "run_" + "1" * 32, "run_" + "2" * 32
    params_by_name = {
        "probe": False,
        "open_only": False,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "import_resources": True,
        "defer_typed_materialization": True,
        "allow_retained_pagination_reset": False,
        "source_ids": [molina.SOURCE_ID],
        "provider_directory_endpoint_scope": molina.API_BASE,
    }
    root_proxy = _molina_proxy_payload({"egress-1": "2026-12-03T00:01:00Z", "egress-2": "2026-12-03T00:01:00Z"})
    stopped_proxy = _molina_proxy_payload({"egress-1": "2026-12-04T00:01:00Z", "egress-2": "2026-12-05T00:01:00Z"})
    lineage_rows = [
        {
            **_recorded(),
            "run_id": root_id,
            "status": "failed",
            "retry_of_run_id": None,
            "params": deepcopy(params_by_name),
            "source_audit": _molina_audit_by_field(None, None, root_proxy),
            "source_http_proxy_binding": root_proxy["binding"],
            "source_http_proxy_cooldowns": root_proxy["cooldowns"],
            "started_at": datetime(2026, 12, 1, tzinfo=UTC),
            "finished_at": datetime(2026, 12, 2, tzinfo=UTC),
            "phase_detail": "worker job failed",
        },
        _molina_stopped_row(root_id, stopped_id, params_by_name, stopped_proxy, role_fetch_mode),
    ]
    parent_id, next_attempt = stopped_id, 3
    if include_unstarted_intermediate:
        unstarted_row = _molina_unstarted_row(root_id, stopped_id, params_by_name)
        lineage_rows.append(unstarted_row)
        parent_id, next_attempt = unstarted_row["run_id"], 4
    lineage_rows.append(_molina_queued_row(root_id, parent_id, next_attempt, params_by_name))
    return lineage_rows


def _configure_molina_proxy_launch(monkeypatch, lineage_rows, *, use_proxy=True, active=False, unavailable=False):
    from process import provider_directory_molina as molina

    if use_proxy:
        monkeypatch.setenv(
            source.PROXY_POLICY_ENV,
            json.dumps(
                {
                    "version": 1,
                    "revision": "source-proxy-policy-v1",
                    "sources": [{"source_id": molina.SOURCE_ID, "endpoint_scope": molina.API_BASE, "use_proxy": True}],
                }
            ),
        )
        monkeypatch.setenv(source.PROXY_POOL_SECRET_ENV, "source-http-proxy-pool-v2")
        monkeypatch.setenv(source.PROXY_POOL_REVISION_ENV, "source-proxy-pool-v2")
    else:
        monkeypatch.delenv(source.PROXY_POLICY_ENV, raising=False)
        monkeypatch.delenv(source.PROXY_POOL_SECRET_ENV, raising=False)
        monkeypatch.delenv(source.PROXY_POOL_REVISION_ENV, raising=False)
    monkeypatch.setenv("HLTHPRT_WORKER_K8S_NAMESPACE", "default")
    connection, calls, route_by_field = configured_launch(
        monkeypatch, lineage_rows, active=active, unavailable=unavailable
    )
    if use_proxy:
        secret_entries = json.loads(workers.os.environ["HLTHPRT_WORKER_JOB_SECRET_ENV_JSON"])
        secret_entries.append(
            {
                "name": source.PROXY_POOL_ENV,
                "secretName": "source-http-proxy-pool-v2",
                "key": source.PROXY_POOL_ENV,
                "sourceProxyPool": True,
                "workerClasses": [SPEC.worker_class],
                "purposes": [source.PURPOSE],
                "importers": ["provider-directory-fhir"],
            }
        )
        monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON", json.dumps(secret_entries))
    return connection, calls, route_by_field


def _apply_molina_drift(lineage_rows, drift):
    stopped = lineage_rows[1]
    group = stopped["source_audit"]["active_source_groups"][0]
    if drift == "unfinished":
        stopped["finished_at"] = None
        return
    if drift == "missing_cancel_signal":
        stopped["cancel_signal"] = None
        return
    if drift == "missing_proxy_binding":
        stopped["source_http_proxy_binding"] = None
        return
    if drift == "missing_proxy_cooldowns":
        stopped["source_http_proxy_cooldowns"] = None
        return
    if drift == "scan_error":
        group["resource_scans"]["Location"]["error"] = "http_503"
        return
    if drift == "wrong_source":
        for lineage_record in lineage_rows:
            lineage_record["params"]["source_ids"] = ["pdfhir_other"]
            if lineage_record["source_audit"] is not None:
                lineage_record["source_audit"]["source_ids"] = ["pdfhir_other"]
                lineage_record["source_audit"]["active_source_groups"][0]["source_ids"] = ["pdfhir_other"]
        return
    if drift == "reset_allowed":
        stopped["params"]["allow_retained_pagination_reset"] = True
        stopped["source_audit"]["allow_retained_pagination_reset"] = True
        return
    if drift == "bad_fetch_mode":
        group["resource_fetch_timing"]["PractitionerRole"]["fetch_mode"] = "unexpected_mode"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("include_unstarted", "role_fetch_mode"),
    [
        (False, "checkpointed_paged"),
        (True, "checkpointed_paged"),
        (False, "molina_cursormark_partitioned"),
    ],
)
async def test_started_canceled_molina_proxied_chain_preserves_cooldowns(
    monkeypatch, include_unstarted, role_fetch_mode
):
    lineage_rows = _molina_rows(
        include_unstarted_intermediate=include_unstarted,
        role_fetch_mode=role_fetch_mode,
    )
    connection, calls, route_by_field = _configure_molina_proxy_launch(monkeypatch, lineage_rows)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    container = jobs[0]["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == route_by_field["image"]
    env_by_name = {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}
    merged = json.loads(env_by_name[source.PROXY_COOLDOWNS_ENV])
    by_proxy = {item["proxy_id"]: item["retry_not_before"] for item in merged["cooldowns"]}
    assert by_proxy == {
        "egress-1": "2026-12-04T00:01:00Z",
        "egress-2": "2026-12-05T00:01:00Z",
    }
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[1]["run_id"])


@pytest.mark.asyncio
async def test_molina_publication_launch_accepts_stopped_proxied_ancestor(monkeypatch):
    """Allow publication ancestry verification across a stopped proxied Molina parent without a proxy pool."""
    from dataclasses import replace

    from process import provider_directory_molina as molina

    lineage_rows = _molina_rows(include_unstarted_intermediate=True)
    lineage_rows[-1]["status"] = "succeeded"
    connection, _calls, route_by_field = _configure_molina_proxy_launch(monkeypatch, lineage_rows)
    publication_launch = source.FHIRSourcePublicationLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_publish_" + RUN_ID,
        image=route_by_field["image"],
        root_run_id=lineage_rows[0]["run_id"],
        secret_name=route_by_field["secret_name"],
        source_id=molina.SOURCE_ID,
        endpoint_scope=molina.API_BASE,
        retry_of_run_id=lineage_rows[-2]["run_id"],
        attempt_id=RUN_ID + ":" + "a" * 32,
        handoff_sha256="b" * 64,
    )
    admitted = await source.require_fhir_source_route_ancestry(connection, publication_launch)
    assert admitted == publication_launch
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[1]["run_id"])
    with pytest.raises(ValueError, match="fhir_source_worker_route_changed"):
        await source.require_fhir_source_route_ancestry(
            connection,
            replace(publication_launch, pool_secret_name="source-proxy-pool"),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "drift",
    [
        "active",
        "unavailable",
        "unfinished",
        "missing_cancel_signal",
        "missing_proxy_binding",
        "missing_proxy_cooldowns",
        "scan_error",
        "wrong_source",
        "reset_allowed",
        "bad_fetch_mode",
        "non_proxied_launch",
    ],
)
async def test_molina_canceled_retry_refuses_changed_or_active_authority(monkeypatch, drift):
    lineage_rows = _molina_rows()
    _apply_molina_drift(lineage_rows, drift)
    _connection, calls, _route = _configure_molina_proxy_launch(
        monkeypatch,
        lineage_rows,
        use_proxy=drift != "non_proxied_launch",
        active=drift == "active",
        unavailable=drift == "unavailable",
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


def _bcbs_mi_proxy_payload(cooldown_iso_by_proxy):
    """Build synthetic proxy binding and cooldown audit payloads for BCBS Michigan."""
    from process import provider_directory_bcbs_mi as bcbs_mi

    return {
        "binding": {
            "source_id": bcbs_mi.SOURCE_ID,
            "endpoint_scope": bcbs_mi.API_BASE,
            "policy_revision": "source-proxy-policy-v1",
            "pool_revision": "source-proxy-pool-v2",
        },
        "cooldowns": {
            "version": 1,
            "pool_revision": "source-proxy-pool-v2",
            "origin": "https://api.interopstation.com",
            "cooldowns": [
                {"proxy_id": proxy_id, "retry_not_before": retry_not_before}
                for proxy_id, retry_not_before in cooldown_iso_by_proxy.items()
            ],
        },
    }


def _bcbs_mi_audit_by_field(retry_parent_id, root_ref, proxy_payload):
    """Build a BCBS Michigan source audit matching crawled scans and full timings."""
    from process import provider_directory_bcbs_mi as bcbs_mi
    from process.provider_directory_fhir import _selected_resources

    crawled_set = set(bcbs_mi.CRAWLED_RESOURCES)
    scans_by_resource = {
        "Organization": {
            "error": "source_fetch_error",
            "state": "incomplete",
            "attempt": 1,
            "complete": False,
            "rows_processed": 600,
            "pages_processed": 6,
        },
        "OrganizationAffiliation": {
            "error": "source_fetch_error",
            "state": "incomplete",
            "attempt": 1,
            "complete": False,
            "rows_processed": 900,
            "pages_processed": 9,
        },
        "PractitionerRole": {
            "error": None,
            "state": "fetching",
            "attempt": 1,
            "complete": False,
            "rows_processed": None,
            "pages_processed": None,
        },
    }
    timings_by_resource = {
        name: {"fetch_mode": "checkpointed_paged" if name in crawled_set else "not_started"}
        for name in _selected_resources(None)
    }
    return {
        "provider_directory_pagination_root_run_id": root_ref,
        "retry_of_run_id": retry_parent_id,
        "source_ids": [bcbs_mi.SOURCE_ID],
        "provider_directory_endpoint_scope": bcbs_mi.API_BASE,
        "provider_directory_endpoint_scope_resolved": bcbs_mi.API_BASE,
        "allow_retained_pagination_reset": False,
        "pagination_checkpoints_enabled": True,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "source_http_proxy": proxy_payload,
        "active_source_groups": [
            {
                "api_base": bcbs_mi.API_BASE,
                "source_ids": [bcbs_mi.SOURCE_ID],
                "source_count": 1,
                "resource_scans": scans_by_resource,
                "resource_fetch_timing": timings_by_resource,
            }
        ],
    }


def _bcbs_mi_stopped_row(root_id, stopped_id, params_by_name, stopped_proxy):
    """Build a stopped canceled BCBS Michigan run record with terminalized cancel proof."""
    return {
        **_recorded(),
        "run_id": stopped_id,
        "status": "canceled",
        "retry_of_run_id": root_id,
        "params": {
            **deepcopy(params_by_name),
            "retry_of_run_id": root_id,
            "provider_directory_pagination_root_run_id": root_id,
            "provider_directory_pagination_attempt": 2,
        },
        "cancel_signal": {
            "redis": True,
            "kubernetes": {"enabled": True, "deleted": 1, "items": [{"deleted": True}]},
        },
        "source_audit": _bcbs_mi_audit_by_field(root_id, root_id, stopped_proxy),
        "source_http_proxy_binding": stopped_proxy["binding"],
        "source_http_proxy_cooldowns": stopped_proxy["cooldowns"],
        "started_at": datetime(2026, 12, 3, tzinfo=UTC),
        "finished_at": datetime(2026, 12, 4, tzinfo=UTC),
        "phase_detail": "canceled active worker",
    }


def _bcbs_mi_rows(*, include_unstarted_intermediate=False, final_status="queued"):
    """Build a stopped BCBS Michigan proxied lineage matching the live audit shape."""
    from process import provider_directory_bcbs_mi as bcbs_mi

    root_id, stopped_id = "run_" + "4" * 32, "run_" + "5" * 32
    params_by_name = {
        "probe": False,
        "open_only": False,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "import_resources": True,
        "defer_typed_materialization": True,
        "allow_retained_pagination_reset": False,
        "source_ids": [bcbs_mi.SOURCE_ID],
        "provider_directory_endpoint_scope": bcbs_mi.API_BASE,
    }
    root_proxy = _bcbs_mi_proxy_payload({"egress-1": "2026-12-03T00:01:00Z", "egress-2": "2026-12-03T00:01:00Z"})
    stopped_proxy = _bcbs_mi_proxy_payload({"egress-1": "2026-12-04T00:01:00Z", "egress-2": "2026-12-05T00:01:00Z"})
    lineage_rows = [
        {
            **_recorded(),
            "run_id": root_id,
            "status": "failed",
            "retry_of_run_id": None,
            "params": deepcopy(params_by_name),
            "source_audit": _bcbs_mi_audit_by_field(None, None, root_proxy),
            "source_http_proxy_binding": root_proxy["binding"],
            "source_http_proxy_cooldowns": root_proxy["cooldowns"],
            "started_at": datetime(2026, 12, 1, tzinfo=UTC),
            "finished_at": datetime(2026, 12, 2, tzinfo=UTC),
            "phase_detail": "process_data failed",
        },
        _bcbs_mi_stopped_row(root_id, stopped_id, params_by_name, stopped_proxy),
    ]
    parent_id, next_attempt = stopped_id, 3
    if include_unstarted_intermediate:
        unstarted_row = _molina_unstarted_row(root_id, stopped_id, params_by_name)
        lineage_rows.append(unstarted_row)
        parent_id, next_attempt = unstarted_row["run_id"], 4
    leaf_row = _molina_queued_row(root_id, parent_id, next_attempt, params_by_name)
    leaf_row["status"] = final_status
    lineage_rows.append(leaf_row)
    return lineage_rows


def _configure_bcbs_mi_proxy_launch(monkeypatch, lineage_rows, *, use_proxy=True, active=False, unavailable=False):
    """Configure proxy policy, pool secret, and Kubernetes stubs for BCBS Michigan."""
    from process import provider_directory_bcbs_mi as bcbs_mi

    if use_proxy:
        monkeypatch.setenv(
            source.PROXY_POLICY_ENV,
            json.dumps(
                {
                    "version": 1,
                    "revision": "source-proxy-policy-v1",
                    "sources": [
                        {"source_id": bcbs_mi.SOURCE_ID, "endpoint_scope": bcbs_mi.API_BASE, "use_proxy": True}
                    ],
                }
            ),
        )
        monkeypatch.setenv(source.PROXY_POOL_SECRET_ENV, "source-http-proxy-pool-v2")
        monkeypatch.setenv(source.PROXY_POOL_REVISION_ENV, "source-proxy-pool-v2")
    else:
        monkeypatch.delenv(source.PROXY_POLICY_ENV, raising=False)
        monkeypatch.delenv(source.PROXY_POOL_SECRET_ENV, raising=False)
        monkeypatch.delenv(source.PROXY_POOL_REVISION_ENV, raising=False)
    monkeypatch.setenv("HLTHPRT_WORKER_K8S_NAMESPACE", "default")
    connection, calls, route_by_field = configured_launch(
        monkeypatch, lineage_rows, active=active, unavailable=unavailable
    )
    if use_proxy:
        secret_entries = json.loads(workers.os.environ["HLTHPRT_WORKER_JOB_SECRET_ENV_JSON"])
        secret_entries.append(
            {
                "name": source.PROXY_POOL_ENV,
                "secretName": "source-http-proxy-pool-v2",
                "key": source.PROXY_POOL_ENV,
                "sourceProxyPool": True,
                "workerClasses": [SPEC.worker_class],
                "purposes": [source.PURPOSE],
                "importers": ["provider-directory-fhir"],
            }
        )
        monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON", json.dumps(secret_entries))
    return connection, calls, route_by_field


def _apply_bcbs_mi_drift(lineage_rows, drift):
    """Mutate one stopped BCBS Michigan lineage field to test fail-closed rejection."""
    stopped = lineage_rows[1]
    group = stopped["source_audit"]["active_source_groups"][0]
    if drift == "scan_error":
        group["resource_scans"]["PractitionerRole"]["error"] = "http_503"
        return
    if drift == "unexpected_scan_resource":
        group["resource_scans"]["Location"] = {
            "error": None,
            "state": "complete",
            "attempt": 1,
            "complete": True,
            "rows_processed": 10,
            "pages_processed": 1,
        }
        return
    _apply_molina_drift(lineage_rows, drift)


@pytest.mark.asyncio
@pytest.mark.parametrize("include_unstarted", [False, True])
async def test_started_canceled_bcbs_mi_proxied_chain_preserves_cooldowns(monkeypatch, include_unstarted):
    """Admit stopped proxied BCBS Michigan retries while carrying forward proxy cooldowns."""
    lineage_rows = _bcbs_mi_rows(include_unstarted_intermediate=include_unstarted)
    connection, calls, route_by_field = _configure_bcbs_mi_proxy_launch(monkeypatch, lineage_rows)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    container = jobs[0]["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == route_by_field["image"]
    env_by_name = {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}
    merged = json.loads(env_by_name[source.PROXY_COOLDOWNS_ENV])
    by_proxy = {item["proxy_id"]: item["retry_not_before"] for item in merged["cooldowns"]}
    assert by_proxy == {
        "egress-1": "2026-12-04T00:01:00Z",
        "egress-2": "2026-12-05T00:01:00Z",
    }
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[1]["run_id"])


@pytest.mark.asyncio
async def test_bcbs_mi_publication_launch_accepts_stopped_proxied_ancestor(monkeypatch):
    """Allow publication ancestry verification across a stopped proxied BCBS Michigan parent."""
    from process import provider_directory_bcbs_mi as bcbs_mi

    lineage_rows = _bcbs_mi_rows(final_status="succeeded")
    connection, _calls, route_by_field = _configure_bcbs_mi_proxy_launch(monkeypatch, lineage_rows)
    publication_launch = source.FHIRSourcePublicationLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_publish_" + RUN_ID,
        image=route_by_field["image"],
        root_run_id=lineage_rows[0]["run_id"],
        secret_name=route_by_field["secret_name"],
        source_id=bcbs_mi.SOURCE_ID,
        endpoint_scope=bcbs_mi.API_BASE,
        retry_of_run_id=lineage_rows[1]["run_id"],
        attempt_id=RUN_ID + ":" + "a" * 32,
        handoff_sha256="b" * 64,
    )
    admitted = await source.require_fhir_source_route_ancestry(connection, publication_launch)
    assert admitted == publication_launch
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[1]["run_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "drift",
    [
        "active",
        "unavailable",
        "unfinished",
        "missing_cancel_signal",
        "missing_proxy_binding",
        "missing_proxy_cooldowns",
        "scan_error",
        "unexpected_scan_resource",
        "wrong_source",
        "reset_allowed",
        "bad_fetch_mode",
        "non_proxied_launch",
    ],
)
async def test_bcbs_mi_canceled_retry_refuses_changed_or_active_authority(monkeypatch, drift):
    """Reject stopped BCBS Michigan retries whenever stop proof, proxy lineage, or scope drifts."""
    lineage_rows = _bcbs_mi_rows()
    _apply_bcbs_mi_drift(lineage_rows, drift)
    _connection, calls, _route = _configure_bcbs_mi_proxy_launch(
        monkeypatch,
        lineage_rows,
        use_proxy=drift != "non_proxied_launch",
        active=drift == "active",
        unavailable=drift == "unavailable",
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


def test_anthem_retry_wait_scan_admitted():
    """Admit stopped scan snapshots paused in retry_wait while rejecting malformed wait states."""
    from api.provider_directory_rooted_source_retry import _is_valid_anthem_scan

    valid_wait_by_field = {
        "error": "source_fetch_error",
        "state": "retry_wait",
        "attempt": 2,
        "complete": False,
        "rows_processed": 1000,
        "pages_processed": 1,
    }
    assert _is_valid_anthem_scan(valid_wait_by_field)
    assert not _is_valid_anthem_scan({**valid_wait_by_field, "attempt": 1})
    assert not _is_valid_anthem_scan({**valid_wait_by_field, "error": None})
    assert not _is_valid_anthem_scan({**valid_wait_by_field, "error": "   "})
    assert not _is_valid_anthem_scan({**valid_wait_by_field, "complete": True})
