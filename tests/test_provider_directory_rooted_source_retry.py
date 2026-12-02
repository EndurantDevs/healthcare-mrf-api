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


def _anthem_audit_by_field(retry_parent_id, root_ref):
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
    group = lineage_rows[0]["source_audit"]["active_source_groups"][0]
    if drift == "unfinished":
        lineage_rows[0]["finished_at"] = None
        return
    if drift == "proxy":
        lineage_rows[0]["source_http_proxy_binding"] = {}
        return
    if drift == "scan_error":
        group["resource_scans"]["Location"]["error"] = "http_503"
        return
    if drift == "wrong_source":
        lineage_rows[0]["source_audit"]["source_ids"] = ["pdfhir_other"]
        group["source_ids"] = ["pdfhir_other"]
        for row in lineage_rows:
            row["params"]["source_ids"] = ["pdfhir_other"]
        return
    if drift == "reset_allowed":
        lineage_rows[0]["params"]["allow_retained_pagination_reset"] = True
        lineage_rows[0]["source_audit"]["allow_retained_pagination_reset"] = True
        return
    if drift == "bad_fetch_mode":
        group["resource_fetch_timing"]["PractitionerRole"]["fetch_mode"] = "unexpected_mode"
        return
    if drift == "incomplete_missing_error":
        group["resource_scans"]["Location"].update(state="incomplete", complete=False, error=None)
        return
    if drift == "incomplete_marked_complete":
        group["resource_scans"]["Location"].update(state="incomplete", complete=True, error="http_403")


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
