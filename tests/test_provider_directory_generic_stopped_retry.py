# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Tests for generalized stopped checkpointed-paged FHIR source worker retries."""

import json
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime

import pytest

from api import control_workers as workers
from api import provider_directory_rooted_source_retry as stopped_retry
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
    _unserved_scan,
    configured_launch,
)

GENERIC_SOURCE_ID = "pdfhir_synthetic_generic"
GENERIC_API_BASE = "https://directory.example.test/fhir/r4"


def _generic_proxy_payload(cooldown_iso_by_proxy):
    """Build synthetic proxy binding and cooldown audit payloads for a generic source."""
    return {
        "binding": {
            "source_id": GENERIC_SOURCE_ID,
            "endpoint_scope": GENERIC_API_BASE,
            "policy_revision": "source-proxy-policy-v1",
            "pool_revision": "source-proxy-pool-v2",
        },
        "cooldowns": {
            "version": 1,
            "pool_revision": "source-proxy-pool-v2",
            "origin": "https://directory.example.test",
            "cooldowns": [
                {"proxy_id": proxy_id, "retry_not_before": retry_not_before}
                for proxy_id, retry_not_before in cooldown_iso_by_proxy.items()
            ],
        },
    }


def _generic_scans_by_resource():
    """Return synthetic sequential scans with unserved, complete, and active resources."""
    return {
        "Endpoint": _unserved_scan(),
        "InsurancePlan": {
            "error": None,
            "state": "complete",
            "attempt": 1,
            "complete": True,
            "rows_processed": 120,
            "pages_processed": 2,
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


def _generic_audit_by_field(retry_parent_id, root_ref, proxy_payload):
    """Build a synthetic checkpointed-paged source audit with untouched omitted resources."""
    scans_by_resource = _generic_scans_by_resource()
    timings_by_resource = {}
    for name in _selected_resources(None):
        if name == "InsurancePlan":
            timings_by_resource[name] = {"fetch_mode": "checkpoint_complete"}
        elif name == "PractitionerRole":
            timings_by_resource[name] = {"fetch_mode": "checkpointed_paged"}
        else:
            timings_by_resource[name] = {
                "fetch_mode": "not_started",
                "timing_scope": "unavailable",
                "timing_available": False,
            }
    row_counts_by_type = {"InsurancePlan": 120, "PractitionerRole": 450}
    resource_rows_by_type = {name: row_counts_by_type.get(name, 0) for name in _selected_resources(None)}
    audit_by_field = {
        "provider_directory_pagination_root_run_id": root_ref,
        "retry_of_run_id": retry_parent_id,
        "source_ids": [GENERIC_SOURCE_ID],
        "provider_directory_endpoint_scope": GENERIC_API_BASE,
        "provider_directory_endpoint_scope_resolved": GENERIC_API_BASE,
        "allow_retained_pagination_reset": False,
        "pagination_checkpoints_enabled": True,
        "full_refresh": True,
        "bulk_export": False,
        "resource_limit": 0,
        "page_limit": 0,
        "resource_rows": resource_rows_by_type,
        "active_source_groups": [
            {
                "api_base": GENERIC_API_BASE,
                "source_ids": [GENERIC_SOURCE_ID],
                "source_count": 1,
                "resource_scans": scans_by_resource,
                "resource_fetch_timing": timings_by_resource,
            }
        ],
    }
    if proxy_payload is not None:
        audit_by_field["source_http_proxy"] = proxy_payload
    return audit_by_field


def _generic_stopped_row(run_id, parent_id, root_ref, params_by_name, proxy_payload):
    """Build a canceled generic run record with terminalized Kubernetes cancel proof."""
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
        "source_audit": _generic_audit_by_field(parent_id, root_ref, proxy_payload),
        "source_http_proxy_binding": None if proxy_payload is None else proxy_payload["binding"],
        "source_http_proxy_cooldowns": None if proxy_payload is None else proxy_payload["cooldowns"],
        "started_at": datetime(2026, 12, 3, tzinfo=UTC),
        "finished_at": datetime(2026, 12, 4, tzinfo=UTC),
        "phase_detail": "canceled active worker",
    }


def _generic_failed_root_row(root_id, params_by_name, root_proxy):
    """Build a failed root record preceding a stopped generic retry."""
    return {
        **_recorded(),
        "run_id": root_id,
        "status": "failed",
        "retry_of_run_id": None,
        "params": deepcopy(params_by_name),
        "source_audit": _generic_audit_by_field(None, None, root_proxy),
        "source_http_proxy_binding": None if root_proxy is None else root_proxy["binding"],
        "source_http_proxy_cooldowns": None if root_proxy is None else root_proxy["cooldowns"],
        "started_at": datetime(2026, 12, 1, tzinfo=UTC),
        "finished_at": datetime(2026, 12, 2, tzinfo=UTC),
        "phase_detail": "process_data failed",
    }


def _generic_rows(*, use_proxy=False, canceled_root=True, include_unstarted=False, final_status="queued"):
    """Build a direct or proxied stopped checkpointed-paged lineage."""
    root_id, stopped_id = "run_" + "8" * 32, "run_" + "9" * 32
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
        "source_ids": [GENERIC_SOURCE_ID],
        "provider_directory_endpoint_scope": GENERIC_API_BASE,
    }
    root_proxy = (
        _generic_proxy_payload({"egress-1": "2026-12-03T00:01:00Z", "egress-2": "2026-12-03T00:01:00Z"})
        if use_proxy
        else None
    )
    stopped_proxy = (
        _generic_proxy_payload({"egress-1": "2026-12-04T00:01:00Z", "egress-2": "2026-12-05T00:01:00Z"})
        if use_proxy
        else None
    )
    if canceled_root:
        lineage_rows = [_generic_stopped_row(root_id, None, None, params_by_name, stopped_proxy)]
        parent_id, next_attempt = root_id, 2
    else:
        retry_params = {
            **deepcopy(params_by_name),
            "retry_of_run_id": root_id,
            "provider_directory_pagination_root_run_id": root_id,
            "provider_directory_pagination_attempt": 2,
        }
        lineage_rows = [
            _generic_failed_root_row(root_id, params_by_name, root_proxy),
            _generic_stopped_row(stopped_id, root_id, root_id, retry_params, stopped_proxy),
        ]
        parent_id, next_attempt = stopped_id, 3
    if include_unstarted:
        unstarted_row = _molina_unstarted_row(root_id, parent_id, params_by_name)
        lineage_rows.append(unstarted_row)
        parent_id, next_attempt = unstarted_row["run_id"], next_attempt + 1
    leaf_row = _molina_queued_row(root_id, parent_id, next_attempt, params_by_name)
    leaf_row["status"] = final_status
    lineage_rows.append(leaf_row)
    return lineage_rows


def _configure_generic_launch(monkeypatch, lineage_rows, *, use_proxy=False, active=False, unavailable=False):
    """Configure optional proxy policy, pool secret, and Kubernetes stubs."""
    if use_proxy:
        monkeypatch.setenv(
            source.PROXY_POLICY_ENV,
            json.dumps(
                {
                    "version": 1,
                    "revision": "source-proxy-policy-v1",
                    "sources": [
                        {"source_id": GENERIC_SOURCE_ID, "endpoint_scope": GENERIC_API_BASE, "use_proxy": True}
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


def _apply_generic_drift(lineage_rows, drift):
    """Mutate one stopped generic lineage field to verify fail-closed rejection."""
    stopped = lineage_rows[1]
    group = stopped["source_audit"]["active_source_groups"][0]
    if drift == "audit_missing":
        stopped["source_audit"] = None
        return
    if drift == "proxy_binding_not_dict":
        stopped["source_http_proxy_binding"] = "invalid"
        return
    if drift == "proxy_binding_wrong_source":
        stopped["source_http_proxy_binding"]["source_id"] = "pdfhir_other"
        return
    if drift == "proxy_binding_wrong_scope":
        stopped["source_http_proxy_binding"]["endpoint_scope"] = "https://other.example.test/fhir/r4"
        return
    if drift == "scan_error":
        group["resource_scans"]["PractitionerRole"]["error"] = "http_503"
        return
    if drift == "unexpected_scan_resource":
        group["resource_scans"]["UnknownResource"] = {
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
    if drift == "non_dict_scan_timing":
        group["resource_fetch_timing"]["PractitionerRole"] = "invalid"
        return
    if drift == "unserved_scan_with_active_mode":
        group["resource_fetch_timing"]["Endpoint"] = {"fetch_mode": "checkpointed_paged"}
        return
    if drift == "all_unserved_scans":
        group["resource_scans"] = {"Endpoint": _unserved_scan()}
        return
    if drift == "not_started_active_scan":
        group["resource_fetch_timing"]["PractitionerRole"] = {"fetch_mode": "not_started"}
        return
    if drift == "partition_mode_not_generic":
        group["resource_fetch_timing"]["PractitionerRole"] = {"fetch_mode": "last_updated_partition"}
        return
    _apply_molina_drift(lineage_rows, drift)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_proxy", [False, True], ids=["direct", "proxied"])
@pytest.mark.parametrize("canceled_root", [True, False], ids=["canceled-root", "canceled-retry"])
@pytest.mark.parametrize("include_unstarted", [False, True], ids=["direct-parent", "via-unstarted"])
async def test_stopped_generic_checkpointed_chain_admitted(monkeypatch, use_proxy, canceled_root, include_unstarted):
    """Admit stopped standard checkpointed-paged retries for direct and proxied sources."""
    lineage_rows = _generic_rows(
        use_proxy=use_proxy,
        canceled_root=canceled_root,
        include_unstarted=include_unstarted,
    )
    stopped_run_id = lineage_rows[0]["run_id"] if canceled_root else lineage_rows[1]["run_id"]
    connection, calls, route_by_field = _configure_generic_launch(monkeypatch, lineage_rows, use_proxy=use_proxy)
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "started"
    jobs = [body for method, _path, body in calls if method == "POST"]
    assert len(jobs) == 1
    container = jobs[0]["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == route_by_field["image"]
    env_by_name = {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}
    if use_proxy:
        merged = json.loads(env_by_name[source.PROXY_COOLDOWNS_ENV])
        by_proxy = {item["proxy_id"]: item["retry_not_before"] for item in merged["cooldowns"]}
        assert by_proxy == {
            "egress-1": "2026-12-04T00:01:00Z",
            "egress-2": "2026-12-05T00:01:00Z",
        }
    else:
        assert source.PROXY_COOLDOWNS_ENV not in env_by_name
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, stopped_run_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_proxy", [False, True], ids=["direct", "proxied"])
async def test_generic_publication_launch_accepts_stopped_root_and_rejects_pool(monkeypatch, use_proxy):
    """Allow publication ancestry across stopped direct or proxied roots and forbid pool attachment."""
    lineage_rows = _generic_rows(use_proxy=use_proxy, canceled_root=True, final_status="succeeded")
    connection, _calls, route_by_field = _configure_generic_launch(monkeypatch, lineage_rows, use_proxy=use_proxy)
    publication_launch = source.FHIRSourcePublicationLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_publish_" + RUN_ID,
        image=route_by_field["image"],
        root_run_id=lineage_rows[0]["run_id"],
        secret_name=route_by_field["secret_name"],
        source_id=GENERIC_SOURCE_ID,
        endpoint_scope=GENERIC_API_BASE,
        retry_of_run_id=lineage_rows[0]["run_id"],
        attempt_id=RUN_ID + ":" + "a" * 32,
        handoff_sha256="b" * 64,
    )
    admitted = await source.require_fhir_source_route_ancestry(connection, publication_launch)
    assert admitted == publication_launch
    workers.acquire_control_run_worker_action_lock.assert_any_await(connection, lineage_rows[0]["run_id"])
    with pytest.raises(ValueError, match="fhir_source_worker_route_changed"):
        await source.require_fhir_source_route_ancestry(
            connection,
            replace(publication_launch, pool_secret_name="source-http-proxy-pool-v2"),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ancestor_proxied", "launch_proxied", "drift"),
    [
        (True, True, "active"),
        (True, True, "unavailable"),
        (True, True, "unfinished"),
        (True, True, "missing_cancel_signal"),
        (True, True, "audit_missing"),
        (True, True, "missing_proxy_binding"),
        (True, True, "missing_proxy_cooldowns"),
        (True, True, "proxy_binding_not_dict"),
        (True, True, "proxy_binding_wrong_source"),
        (True, True, "proxy_binding_wrong_scope"),
        (True, False, "non_proxied_launch"),
        (False, True, "proxied_launch_for_direct_parent"),
        (False, False, "missing_cancel_signal"),
        (False, False, "scan_error"),
        (False, False, "unexpected_scan_resource"),
        (False, False, "touched_omitted_resource"),
        (False, False, "started_omitted_timing"),
        (False, False, "empty_scans"),
        (False, False, "non_dict_scan_timing"),
        (False, False, "unserved_scan_with_active_mode"),
        (False, False, "all_unserved_scans"),
        (False, False, "not_started_active_scan"),
        (False, False, "partition_mode_not_generic"),
        (False, False, "reset_allowed"),
        (False, False, "bad_fetch_mode"),
    ],
)
async def test_generic_canceled_retry_refuses_drift_or_active_authority(
    monkeypatch, ancestor_proxied, launch_proxied, drift
):
    """Reject stopped generic retries whenever stop proof, proxy parity, scans, or scope drifts."""
    lineage_rows = _generic_rows(use_proxy=ancestor_proxied, canceled_root=False)
    if drift not in {"non_proxied_launch", "proxied_launch_for_direct_parent"}:
        _apply_generic_drift(lineage_rows, drift)
    _connection, calls, _route = _configure_generic_launch(
        monkeypatch,
        lineage_rows,
        use_proxy=launch_proxied,
        active=drift == "active",
        unavailable=drift == "unavailable",
    )
    result = await workers.guarded_ensure_worker({"run_id": RUN_ID, "importer": "provider-directory-fhir"})
    assert result["status"] == "failed"
    assert all(method == "GET" for method, _path, _body in calls)


def test_generic_stopped_validator_keeps_specialized_sources_exclusive():
    """Never let the generic stopped validator bypass source-specific handlers."""
    specialized_launch = source.FHIRSourceWorkerLaunch(
        run_id=RUN_ID,
        job_id="provider_directory_start_" + RUN_ID,
        image="ghcr.io/example/worker@sha256:" + "0" * 64,
        root_run_id="run_" + "1" * 32,
        secret_name="synthetic-successor",
        source_id=centene.SOURCE_ID,
        endpoint_scope=centene.API_BASE,
        retry_of_run_id="run_" + "1" * 32,
        pool_secret_name="source-http-proxy-pool-v2",
    )
    assert not stopped_retry._is_checkpointed_paged_route_parent(specialized_launch, {}, {})
