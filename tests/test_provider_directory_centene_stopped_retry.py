# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Tests for stopped proxied Centene source worker retries and publication ancestry."""

import json
from copy import deepcopy
from datetime import UTC, datetime

import pytest

from api import control_workers as workers
from api import provider_directory_source_worker as source
from process import provider_directory_centene as centene
from process.provider_directory_fhir import _selected_resources
from tests.test_provider_directory_rooted_source_retry import (
    RUN_ID,
    SPEC,
    _apply_molina_drift,
    _molina_queued_row,
    _molina_unstarted_row,
    _recorded,
    configured_launch,
)


def _centene_proxy_payload(cooldown_iso_by_proxy):
    """Build synthetic proxy binding and cooldown audit payloads for Centene."""
    return {
        "binding": {
            "source_id": centene.SOURCE_ID,
            "endpoint_scope": centene.API_BASE,
            "policy_revision": "source-proxy-policy-v1",
            "pool_revision": "source-proxy-pool-v2",
        },
        "cooldowns": {
            "version": 1,
            "pool_revision": "source-proxy-pool-v2",
            "origin": "https://iopc-pd.api.centene.com",
            "cooldowns": [
                {"proxy_id": proxy_id, "retry_not_before": retry_not_before}
                for proxy_id, retry_not_before in cooldown_iso_by_proxy.items()
            ],
        },
    }


def _centene_scans_by_resource():
    """Return synthetic sequential Centene scan snapshots."""
    return {
        "InsurancePlan": {
            "error": None,
            "state": "complete",
            "attempt": 1,
            "complete": True,
            "rows_processed": 0,
            "pages_processed": 1,
        },
        "PractitionerRole": {
            "error": None,
            "state": "complete",
            "attempt": 1,
            "complete": True,
            "rows_processed": 1200,
            "pages_processed": 12,
        },
        "OrganizationAffiliation": {
            "error": None,
            "state": "complete",
            "attempt": 1,
            "complete": True,
            "rows_processed": 400,
            "pages_processed": 4,
        },
        "Organization": {
            "error": None,
            "state": "fetching",
            "attempt": 1,
            "complete": False,
            "rows_processed": None,
            "pages_processed": None,
        },
    }


def _centene_audit_by_field(retry_parent_id, root_ref, proxy_payload):
    """Build a sequential Centene source audit with completed and active scans."""
    scans_by_resource = _centene_scans_by_resource()
    timings_by_resource = {
        name: (
            {"fetch_mode": "checkpointed_paged"}
            if name in scans_by_resource
            else {"fetch_mode": "not_started", "timing_scope": "unavailable", "timing_available": False}
        )
        for name in _selected_resources(None)
    }
    row_counts_by_type = {"PractitionerRole": 1200, "OrganizationAffiliation": 400, "Organization": 150}
    resource_rows_by_type = {name: row_counts_by_type.get(name, 0) for name in _selected_resources(None)}
    return {
        "provider_directory_pagination_root_run_id": root_ref,
        "retry_of_run_id": retry_parent_id,
        "source_ids": [centene.SOURCE_ID],
        "provider_directory_endpoint_scope": centene.API_BASE,
        "provider_directory_endpoint_scope_resolved": centene.API_BASE,
        "allow_retained_pagination_reset": False,
        "pagination_checkpoints_enabled": True,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "resource_rows": resource_rows_by_type,
        "source_http_proxy": proxy_payload,
        "active_source_groups": [
            {
                "api_base": centene.API_BASE,
                "source_ids": [centene.SOURCE_ID],
                "source_count": 1,
                "resource_scans": scans_by_resource,
                "resource_fetch_timing": timings_by_resource,
            }
        ],
    }


def _centene_stopped_row(run_id, parent_id, root_ref, params_by_name, proxy_by_field):
    """Build a stopped canceled Centene run record with terminalized Kubernetes cancel proof."""
    return {
        **_recorded(),
        "run_id": run_id,
        "status": "canceled",
        "retry_of_run_id": parent_id,
        "params": deepcopy(params_by_name),
        "cancel_signal": {
            "redis": True,
            "kubernetes": {"enabled": True, "deleted": 0, "items": [{"deleted": False, "reason": "terminal"}]},
        },
        "source_audit": _centene_audit_by_field(parent_id, root_ref, proxy_by_field),
        "source_http_proxy_binding": proxy_by_field["binding"],
        "source_http_proxy_cooldowns": proxy_by_field["cooldowns"],
        "started_at": datetime(2026, 12, 3, tzinfo=UTC),
        "finished_at": datetime(2026, 12, 4, tzinfo=UTC),
        "phase_detail": "canceled active worker",
    }


def _centene_rows(*, canceled_root=True, include_unstarted_intermediate=False, final_status="queued"):
    """Build a stopped proxied Centene lineage for root or intermediate cancellation."""
    root_id, stopped_id = "run_" + "6" * 32, "run_" + "7" * 32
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
        "source_ids": [centene.SOURCE_ID],
        "provider_directory_endpoint_scope": centene.API_BASE,
    }
    stopped_proxy = _centene_proxy_payload({"egress-1": "2026-12-04T00:01:00Z", "egress-2": "2026-12-05T00:01:00Z"})
    if canceled_root:
        lineage_rows = [_centene_stopped_row(root_id, None, None, params_by_name, stopped_proxy)]
        parent_id, next_attempt = root_id, 2
    else:
        root_proxy = _centene_proxy_payload({"egress-1": "2026-12-03T00:01:00Z", "egress-2": "2026-12-03T00:01:00Z"})
        retry_params_by_name = {
            **deepcopy(params_by_name),
            "retry_of_run_id": root_id,
            "provider_directory_pagination_root_run_id": root_id,
            "provider_directory_pagination_attempt": 2,
        }
        lineage_rows = [
            {
                **_recorded(),
                "run_id": root_id,
                "status": "failed",
                "retry_of_run_id": None,
                "params": deepcopy(params_by_name),
                "source_audit": _centene_audit_by_field(None, None, root_proxy),
                "source_http_proxy_binding": root_proxy["binding"],
                "source_http_proxy_cooldowns": root_proxy["cooldowns"],
                "started_at": datetime(2026, 12, 1, tzinfo=UTC),
                "finished_at": datetime(2026, 12, 2, tzinfo=UTC),
                "phase_detail": "process_data failed",
            },
            _centene_stopped_row(stopped_id, root_id, root_id, retry_params_by_name, stopped_proxy),
        ]
        parent_id, next_attempt = stopped_id, 3
    if include_unstarted_intermediate:
        unstarted_row = _molina_unstarted_row(root_id, parent_id, params_by_name)
        lineage_rows.append(unstarted_row)
        parent_id, next_attempt = unstarted_row["run_id"], next_attempt + 1
    leaf_row = _molina_queued_row(root_id, parent_id, next_attempt, params_by_name)
    leaf_row["status"] = final_status
    lineage_rows.append(leaf_row)
    return lineage_rows


def _configure_centene_proxy_launch(monkeypatch, lineage_rows, *, use_proxy=True, active=False, unavailable=False):
    """Configure proxy policy, pool secret, and Kubernetes stubs for Centene."""
    if use_proxy:
        monkeypatch.setenv(
            source.PROXY_POLICY_ENV,
            json.dumps(
                {
                    "version": 1,
                    "revision": "source-proxy-policy-v1",
                    "sources": [
                        {"source_id": centene.SOURCE_ID, "endpoint_scope": centene.API_BASE, "use_proxy": True}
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


def _apply_centene_drift(lineage_rows, drift):
    """Mutate one stopped Centene lineage field to test fail-closed rejection."""
    stopped = lineage_rows[1]
    group = stopped["source_audit"]["active_source_groups"][0]
    if drift == "scan_error":
        group["resource_scans"]["Organization"]["error"] = "http_503"
        return
    if drift == "unexpected_scan_resource":
        group["resource_scans"]["Endpoint"] = {
            "error": None,
            "state": "complete",
            "attempt": 1,
            "complete": True,
            "rows_processed": 0,
            "pages_processed": 1,
        }
        return
    if drift == "touched_omitted_resource":
        stopped["source_audit"]["resource_rows"]["Location"] = 5
        return
    if drift == "started_omitted_timing":
        group["resource_fetch_timing"]["Location"] = {"fetch_mode": "checkpointed_paged"}
        return
    if drift == "empty_scans":
        group["resource_scans"] = {}
        return
    _apply_molina_drift(lineage_rows, drift)


@pytest.mark.asyncio
@pytest.mark.parametrize("canceled_root", [True, False], ids=["canceled-root", "canceled-retry"])
@pytest.mark.parametrize("include_unstarted", [False, True], ids=["direct", "via-unstarted"])
async def test_stopped_centene_proxied_chain_preserves_cooldowns(monkeypatch, canceled_root, include_unstarted):
    """Admit stopped proxied Centene retries while carrying forward proxy cooldowns."""
    lineage_rows = _centene_rows(canceled_root=canceled_root, include_unstarted_intermediate=include_unstarted)
    stopped_run_id = lineage_rows[0]["run_id"] if canceled_root else lineage_rows[1]["run_id"]
    connection, calls, route_by_field = _configure_centene_proxy_launch(monkeypatch, lineage_rows)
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
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, stopped_run_id)


@pytest.mark.asyncio
async def test_centene_publication_launch_accepts_stopped_proxied_root(monkeypatch):
    """Allow publication ancestry verification across a stopped proxied Centene root."""
    lineage_rows = _centene_rows(canceled_root=True, final_status="succeeded")
    connection, _calls, route_by_field = _configure_centene_proxy_launch(monkeypatch, lineage_rows)
    publication_launch = source.FHIRSourcePublicationLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_publish_" + RUN_ID,
        image=route_by_field["image"],
        root_run_id=lineage_rows[0]["run_id"],
        secret_name=route_by_field["secret_name"],
        source_id=centene.SOURCE_ID,
        endpoint_scope=centene.API_BASE,
        retry_of_run_id=lineage_rows[0]["run_id"],
        attempt_id=RUN_ID + ":" + "a" * 32,
        handoff_sha256="b" * 64,
    )
    admitted = await source.require_fhir_source_route_ancestry(connection, publication_launch)
    assert admitted == publication_launch
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[0]["run_id"])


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
        "touched_omitted_resource",
        "started_omitted_timing",
        "empty_scans",
        "wrong_source",
        "reset_allowed",
        "bad_fetch_mode",
        "non_proxied_launch",
    ],
)
async def test_centene_canceled_retry_refuses_changed_or_active_authority(monkeypatch, drift):
    """Reject stopped Centene retries whenever stop proof, proxy lineage, or scope drifts."""
    lineage_rows = _centene_rows(canceled_root=False)
    _apply_centene_drift(lineage_rows, drift)
    _connection, calls, _route = _configure_centene_proxy_launch(
        monkeypatch,
        lineage_rows,
        use_proxy=drift != "non_proxied_launch",
        active=drift == "active",
        unavailable=drift == "unavailable",
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)
