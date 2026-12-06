# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Tests for stopped proxied First Health source worker retries and publication ancestry."""

import json
from copy import deepcopy
from datetime import UTC, datetime

import pytest

from api import control_workers as workers
from api import provider_directory_source_worker as source
from process import first_health_directory_integration as first_health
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


def _first_health_proxy_payload(cooldown_iso_by_proxy):
    """Build synthetic proxy binding and cooldown audit payloads for First Health."""
    return {
        "binding": {
            "source_id": first_health.SOURCE_ID,
            "endpoint_scope": first_health.ENDPOINT_SCOPE,
            "policy_revision": "source-proxy-policy-v1",
            "pool_revision": "source-proxy-pool-v2",
        },
        "cooldowns": {
            "version": 1,
            "pool_revision": "source-proxy-pool-v2",
            "origin": "https://providerlocator.firsthealth.com",
            "cooldowns": [
                {"proxy_id": proxy_id, "retry_not_before": retry_not_before}
                for proxy_id, retry_not_before in cooldown_iso_by_proxy.items()
            ],
        },
    }


def _first_health_audit_by_field(retry_parent_id, root_ref, proxy_payload, *, discovery_only=False):
    """Build a First Health source audit matching capture progress and zero persisted rows."""
    selected_resources = _selected_resources(None)
    capture_by_field = (
        {"first_health_slices_discovered": 156}
        if discovery_only
        else {
            "pages_fetched": 155611,
            "pages_expected": 210394,
            "details_fetched": 0,
            "unique_providers": 1122445,
            "provider_rows_captured": 2991366,
        }
    )
    return {
        "provider_directory_pagination_root_run_id": root_ref,
        "retry_of_run_id": retry_parent_id,
        "source_ids": [first_health.SOURCE_ID],
        "provider_directory_endpoint_scope": first_health.ENDPOINT_SCOPE,
        "provider_directory_endpoint_scope_resolved": first_health.ENDPOINT_SCOPE,
        "allow_retained_pagination_reset": False,
        "pagination_checkpoints_enabled": True,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "resource_rows": dict.fromkeys(selected_resources, 0),
        "resource_fetch_stats": {},
        "source_candidate_handoffs": {},
        "source_http_proxy": proxy_payload,
        "active_source_groups": [
            {
                "api_base": first_health.ENDPOINT_SCOPE,
                "source_ids": [first_health.SOURCE_ID],
                "source_count": 1,
                "directory_capture": capture_by_field,
                "resource_fetch_timing": {name: {"fetch_mode": "not_started"} for name in selected_resources},
            }
        ],
    }


def _first_health_stopped_row(root_id, stopped_id, params_by_name, stopped_proxy, *, discovery_only=False):
    """Build a stopped canceled First Health run record with terminalized cancel proof."""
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
        "source_audit": _first_health_audit_by_field(root_id, root_id, stopped_proxy, discovery_only=discovery_only),
        "source_http_proxy_binding": stopped_proxy["binding"],
        "source_http_proxy_cooldowns": stopped_proxy["cooldowns"],
        "started_at": datetime(2026, 12, 3, tzinfo=UTC),
        "finished_at": datetime(2026, 12, 4, tzinfo=UTC),
        "phase_detail": "canceled active worker",
    }


def _first_health_rows(*, include_unstarted_intermediate=False, final_status="queued", discovery_only=False):
    """Build a stopped First Health proxied lineage matching the live audit shape."""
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
        "source_ids": [first_health.SOURCE_ID],
        "provider_directory_endpoint_scope": first_health.ENDPOINT_SCOPE,
    }
    root_proxy = _first_health_proxy_payload({"egress-1": "2026-12-03T00:01:00Z", "egress-2": "2026-12-03T00:01:00Z"})
    stopped_proxy = _first_health_proxy_payload(
        {"egress-1": "2026-12-04T00:01:00Z", "egress-2": "2026-12-05T00:01:00Z"}
    )
    lineage_rows = [
        {
            **_recorded(),
            "run_id": root_id,
            "status": "failed",
            "retry_of_run_id": None,
            "params": deepcopy(params_by_name),
            "source_audit": _first_health_audit_by_field(None, None, root_proxy),
            "source_http_proxy_binding": root_proxy["binding"],
            "source_http_proxy_cooldowns": root_proxy["cooldowns"],
            "started_at": datetime(2026, 12, 1, tzinfo=UTC),
            "finished_at": datetime(2026, 12, 2, tzinfo=UTC),
            "phase_detail": "process_data failed",
        },
        _first_health_stopped_row(root_id, stopped_id, params_by_name, stopped_proxy, discovery_only=discovery_only),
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


def _configure_first_health_proxy_launch(monkeypatch, lineage_rows, *, use_proxy=True, active=False, unavailable=False):
    """Configure proxy policy, pool secret, and Kubernetes stubs for First Health."""
    if use_proxy:
        monkeypatch.setenv(
            source.PROXY_POLICY_ENV,
            json.dumps(
                {
                    "version": 1,
                    "revision": "source-proxy-policy-v1",
                    "sources": [
                        {
                            "source_id": first_health.SOURCE_ID,
                            "endpoint_scope": first_health.ENDPOINT_SCOPE,
                            "use_proxy": True,
                        }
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


def _apply_first_health_drift(lineage_rows, drift):
    """Mutate one stopped First Health lineage field to test fail-closed rejection."""
    stopped = lineage_rows[1]
    audit_by_field = stopped["source_audit"]
    group = audit_by_field["active_source_groups"][0]
    if drift == "missing_capture":
        group.pop("directory_capture", None)
        return
    if drift == "negative_capture_count":
        group["directory_capture"]["pages_fetched"] = -1
        return
    if drift == "bool_capture_count":
        group["directory_capture"]["pages_fetched"] = True
        return
    if drift == "nonzero_resource_rows":
        audit_by_field["resource_rows"]["Location"] = 5
        return
    if drift == "nonempty_fetch_stats":
        audit_by_field["resource_fetch_stats"] = {"Location": {"rows_fetched": 5}}
        return
    if drift == "nonempty_handoffs":
        audit_by_field["source_candidate_handoffs"] = {"Location": "handoff-1"}
        return
    _apply_molina_drift(lineage_rows, drift)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("include_unstarted", "discovery_only"),
    [
        (False, False),
        (True, False),
        (False, True),
    ],
)
async def test_started_canceled_first_health_proxied_chain_preserves_cooldowns(
    monkeypatch, include_unstarted, discovery_only
):
    """Admit stopped proxied First Health retries while carrying forward proxy cooldowns."""
    lineage_rows = _first_health_rows(
        include_unstarted_intermediate=include_unstarted,
        discovery_only=discovery_only,
    )
    connection, calls, route_by_field = _configure_first_health_proxy_launch(monkeypatch, lineage_rows)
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
async def test_first_health_publication_launch_accepts_stopped_proxied_ancestor(monkeypatch):
    """Allow publication ancestry verification across a stopped proxied First Health parent."""
    lineage_rows = _first_health_rows(final_status="succeeded")
    connection, _calls, route_by_field = _configure_first_health_proxy_launch(monkeypatch, lineage_rows)
    publication_launch = source.FHIRSourcePublicationLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_publish_" + RUN_ID,
        image=route_by_field["image"],
        root_run_id=lineage_rows[0]["run_id"],
        secret_name=route_by_field["secret_name"],
        source_id=first_health.SOURCE_ID,
        endpoint_scope=first_health.ENDPOINT_SCOPE,
        retry_of_run_id=lineage_rows[1]["run_id"],
        attempt_id=RUN_ID + ":" + "a" * 32,
        handoff_sha256="b" * 64,
    )
    admitted = await source.require_fhir_source_route_ancestry(connection, publication_launch)
    assert admitted == publication_launch
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[1]["run_id"])


@pytest.mark.asyncio
async def test_first_health_publication_launch_rejects_attached_proxy_pool(monkeypatch):
    """Reject publication ancestry checks if a proxy pool secret is attached."""
    lineage_rows = _first_health_rows(final_status="succeeded")
    connection, _calls, route_by_field = _configure_first_health_proxy_launch(monkeypatch, lineage_rows)
    publication_launch = source.FHIRSourcePublicationLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_publish_" + RUN_ID,
        image=route_by_field["image"],
        root_run_id=lineage_rows[0]["run_id"],
        secret_name=route_by_field["secret_name"],
        source_id=first_health.SOURCE_ID,
        endpoint_scope=first_health.ENDPOINT_SCOPE,
        retry_of_run_id=lineage_rows[1]["run_id"],
        attempt_id=RUN_ID + ":" + "a" * 32,
        handoff_sha256="b" * 64,
        pool_secret_name="source-http-proxy-pool-v2",
    )
    with pytest.raises(ValueError, match="fhir_source_worker_route_changed"):
        await source.require_fhir_source_route_ancestry(connection, publication_launch)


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
        "missing_capture",
        "negative_capture_count",
        "bool_capture_count",
        "nonzero_resource_rows",
        "nonempty_fetch_stats",
        "nonempty_handoffs",
        "wrong_source",
        "reset_allowed",
        "bad_fetch_mode",
        "non_proxied_launch",
    ],
)
async def test_first_health_canceled_retry_refuses_changed_or_active_authority(monkeypatch, drift):
    """Reject stopped First Health retries whenever stop proof, capture audit, proxy lineage, or scope drifts."""
    lineage_rows = _first_health_rows()
    _apply_first_health_drift(lineage_rows, drift)
    _connection, calls, _route = _configure_first_health_proxy_launch(
        monkeypatch,
        lineage_rows,
        use_proxy=drift != "non_proxied_launch",
        active=drift == "active",
        unavailable=drift == "unavailable",
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)
