# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Defer new pricing work at the control API while preserving exact admitted replays."""

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sanic.exceptions import ServiceUnavailable
from sqlalchemy.sql.dml import Insert

from api import control, control_imports
from api import plan_pricing_build_admission as policy
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PROJECTION_CONTRACT
from process import plan_pricing_admission as admission
from process import plan_pricing_control_transaction as control_transaction
from process.plan_pricing_control import pricing_control_digest
from tests.test_control_imports_api import authed_request
from tests.test_plan_pricing_idempotency import _durable_import_request


def _projection_connection(monkeypatch):
    connection = SimpleNamespace(first=AsyncMock(return_value=None), status=AsyncMock())

    @asynccontextmanager
    async def acquire():
        yield connection

    monkeypatch.setattr(control_imports.db, "acquire", acquire)
    return connection


def _release_request(monkeypatch, contract=FACTOR_CONTRACT):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "secret")
    monkeypatch.setenv(admission.WORK_LIMITS_SETTING, json.dumps(dict.fromkeys(admission._LIMIT_FIELDS, 100)))
    run = _durable_import_request("plan-pricing-projection", "run_" + "1" * 32)
    run["params"]["projection_contract"] = contract
    return {**run, "triggered_by": "release", "idempotency_key": "plan-pricing-projection:" + "a" * 64}


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["start", "retry"])
async def test_release_control_space_deferral_writes_no_engine_run(monkeypatch, operation):
    original = _release_request(monkeypatch)
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "8192")
    monkeypatch.setattr(policy.os, "statvfs", lambda _path: SimpleNamespace(f_bavail=2, f_frsize=4096))
    monkeypatch.setattr(control_imports, "find_importer_run_by_idempotency_key", AsyncMock(return_value=None))
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", AsyncMock(return_value=None))
    connection = _projection_connection(monkeypatch)
    write = AsyncMock(side_effect=AssertionError("a deferred run was inserted"))
    enqueue = AsyncMock(side_effect=AssertionError("a deferred run was enqueued"))
    monkeypatch.setattr(control_imports.db, "execute", write)
    monkeypatch.setattr(control_imports, "_enqueue_import_start", enqueue)
    parent_by_field = {
        **original,
        "engine": control_imports.ENGINE_NAME,
        "node_id": control_imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "status": "failed",
    }
    monkeypatch.setattr(control_imports, "get_import_run", AsyncMock(return_value=parent_by_field))
    monkeypatch.setattr(control_transaction, "_read_pricing_retry_parent", AsyncMock(return_value=parent_by_field))
    retry_key = "plan-pricing-projection-retry:" + pricing_control_digest(
        {"admission_key": original["idempotency_key"], "retry_of_run_id": original["run_id"]},
        domain="plan_pricing_projection_retry_v1",
    )
    with pytest.raises(ServiceUnavailable) as declined:
        if operation == "retry":
            await control.control_retry_import(
                authed_request(json={"idempotency_key": retry_key, "triggered_by": "release"}), original["run_id"]
            )
        else:
            await control.control_create_import(authed_request(json=original))
    assert declined.value.status_code == 503 and declined.value.headers["Retry-After"] == "5"
    assert not any(isinstance(call.args[0], Insert) for call in connection.status.await_args_list)
    write.assert_not_awaited()
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_existing_factor_run_replays_when_the_node_is_full(monkeypatch):
    original = _release_request(monkeypatch)
    incumbent_by_field = {
        **original,
        "engine": control_imports.ENGINE_NAME,
        "node_id": control_imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "status": "succeeded",
        "metrics": {"projection_id": "d" * 64},
    }
    monkeypatch.setattr(
        control_imports, "find_importer_run_by_idempotency_key", AsyncMock(return_value=incumbent_by_field)
    )
    replay_guard = AsyncMock()
    monkeypatch.setattr(policy, "require_live_factor_replay", replay_guard)
    disk = Mock(side_effect=AssertionError("existing run consulted free space"))
    monkeypatch.setattr(policy.os, "statvfs", disk)
    response = await control.control_create_import(authed_request(json=original))
    assert response.status == 409 and json.loads(response.body)["run_id"] == original["run_id"]
    replay_guard.assert_awaited_once()
    disk.assert_not_called()


@pytest.mark.parametrize("configured", [None, "", "bad", "0", "-1", "8192"])
def test_new_factor_build_requires_measurable_available_capacity(monkeypatch, configured):
    run = _release_request(monkeypatch)
    if configured is None:
        monkeypatch.delenv(policy.MIN_FREE_SETTING, raising=False)
    else:
        monkeypatch.setenv(policy.MIN_FREE_SETTING, configured)
    monkeypatch.setattr(policy.os, "statvfs", Mock(side_effect=OSError()))
    with pytest.raises(ServiceUnavailable):
        policy.require_factor_build_space(run)


def test_free_space_boundary_and_historical_contracts(monkeypatch):
    run = _release_request(monkeypatch)
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "8191")
    disk = Mock(return_value=SimpleNamespace(f_bavail=2, f_frsize=4096))
    monkeypatch.setattr(policy.os, "statvfs", disk)
    assert policy.require_factor_build_space(run) is None
    disk.assert_called_once_with(policy.tempfile.gettempdir())
    disk.reset_mock()
    run["params"]["projection_contract"] = PROJECTION_CONTRACT
    assert policy.require_factor_build_space(run) is None
    assert policy.require_factor_build_space({"importer": "unrelated"}) is None
    disk.assert_not_called()
