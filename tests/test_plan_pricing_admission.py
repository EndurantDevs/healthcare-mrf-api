# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Release pricing admission, replay, and worker claim contracts."""

import json
from contextlib import asynccontextmanager
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sanic import Sanic
from sqlalchemy.sql.dml import Insert

from api import control, control_imports
from db.models import db
from process import plan_pricing_admission as admission
from process.plan_pricing_control import pricing_control_digest
from process.plan_pricing_control_transaction import pricing_worker_claim_transaction
from tests.test_plan_pricing_free_space import _projection_connection
from tests.test_plan_pricing_idempotency import _durable_import_request

UNCONFIGURED = "pricing control schema is unavailable or invalid"
RESERVED = "plan-pricing-projection:" + "a" * 64


def _database(monkeypatch, persisted_run):
    connection = AsyncMock()
    connection.fetchrow.return_value = persisted_run
    raw_connection = SimpleNamespace(driver_connection=connection)
    session = SimpleNamespace(
        raw_connection=raw_connection,
        execute=AsyncMock(),
        connection=AsyncMock(return_value=SimpleNamespace(get_raw_connection=AsyncMock(return_value=raw_connection))),
    )
    events = []

    @asynccontextmanager
    async def transaction():
        events.append("begin")
        yield session
        events.append("commit")

    monkeypatch.setattr(db, "transaction", transaction)
    monkeypatch.setattr(db, "acquire", transaction)
    monkeypatch.setattr(db, "connect", AsyncMock())
    monkeypatch.setattr(db, "execute", AsyncMock(side_effect=AssertionError("unguarded database write")))
    return events


@pytest.fixture(
    params=(
        (RESERVED, None),
        ("plan-pricing-projection-retry:" + "b" * 64, "parent-run"),
        ("ordinary", "parent-run"),
    ),
    ids=("reserved", "retry", "retry-only"),
)
def reserved_run(monkeypatch, request):
    idempotency_key, retry_of_run_id = request.param
    run_by_field = {
        **_durable_import_request("plan-pricing-projection", "reserved-run"),
        "idempotency_key": idempotency_key,
        "retry_of_run_id": retry_of_run_id,
    }
    _database(monkeypatch, run_by_field)
    return run_by_field


@pytest.mark.asyncio
async def test_reserved_run_is_refused_before_insert(reserved_run):
    with pytest.raises(ValueError, match=UNCONFIGURED):
        await control_imports._admit_import_row(
            "plan-pricing-projection", reserved_run, is_ptg_source_file_admission=False
        )
    db.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_reserved_request_is_refused_before_active_run_lookup(reserved_run, monkeypatch):
    active = AsyncMock(return_value={"run_id": "active", "importer": "plan-pricing-projection"})
    monkeypatch.setattr(control_imports, "find_importer_run_by_idempotency_key", AsyncMock(return_value=None))
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", active)
    with pytest.raises(ValueError, match=UNCONFIGURED):
        await control_imports.create_import_run(reserved_run)
    active.assert_not_awaited()
    db.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_reserved_replay_is_refused(reserved_run, monkeypatch):
    replayed_by_field = {
        **reserved_run,
        "run_id": "replayed-run",
        "engine": control_imports.ENGINE_NAME,
        "node_id": control_imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "status": "succeeded",
    }
    active = AsyncMock(side_effect=AssertionError("replay must not reach active lookup"))
    lookup = AsyncMock(return_value=replayed_by_field)
    monkeypatch.setattr(control_imports, "find_importer_run_by_idempotency_key", lookup)
    monkeypatch.setattr(control_imports, "find_earliest_active_run_by_importer", active)
    with pytest.raises(ValueError, match=UNCONFIGURED):
        await control_imports.create_import_run(reserved_run)
    db.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_reserved_run_is_refused_before_worker_launch(reserved_run, monkeypatch):
    from api import control_workers

    for name in (
        "acquire_ptg_admission_lock",
        "acquire_control_run_worker_action_lock",
        "require_not_wave_owned_run",
        "require_no_capacity_owning_wave",
        "_admit_worker_ensure",
    ):
        monkeypatch.setattr(control_workers, name, AsyncMock(return_value=None))
    launch = Mock(side_effect=AssertionError("reserved pricing worker launched"))
    monkeypatch.setattr(control_workers, "ensure_worker", launch)
    with pytest.raises(ValueError, match=UNCONFIGURED):
        await control_workers.guarded_ensure_worker(reserved_run)
    launch.assert_not_called()


@pytest.mark.asyncio
async def test_reserved_run_is_refused_before_initial_target(reserved_run, monkeypatch):
    from process import control_lifecycle

    target = Mock(side_effect=AssertionError("unguarded target import"))
    monkeypatch.setattr(control_lifecycle, "import_module", target)
    monkeypatch.setattr(control_lifecycle, "bind_status_event_loop", Mock())
    monkeypatch.setattr(control_lifecycle, "set_live_progress_context", Mock(return_value=None))
    with pytest.raises(ValueError, match=UNCONFIGURED):
        await control_lifecycle.control_single_job_start({}, task=reserved_run)
    control_lifecycle.db.execute.assert_not_awaited()
    target.assert_not_called()


@pytest.mark.asyncio
async def test_ordinary_run_inserts_without_a_control_transaction(monkeypatch):
    run_by_field = _durable_import_request("plan-pricing-projection", "ordinary-run")
    events = _database(monkeypatch, run_by_field)
    slot = _projection_connection(monkeypatch)
    assert (
        await control_imports._admit_import_row(
            "plan-pricing-projection", run_by_field, is_ptg_source_file_admission=False
        )
        is None
    )
    assert isinstance(slot.status.await_args_list[-1].args[0], Insert)
    assert events == []


@pytest.mark.asyncio
@pytest.mark.parametrize("persisted", (None, "ordinary"), ids=("other-importer", "ordinary"))
async def test_ordinary_claim_stays_inside_one_owned_transaction(monkeypatch, persisted):
    run_by_field = _durable_import_request("plan-pricing-projection", "ordinary-run") if persisted else None
    events = _database(monkeypatch, run_by_field)
    async with pricing_worker_claim_transaction({"run_id": "ordinary-run"}):
        events.append("claim")
    assert events == ["begin", "claim", "commit"]
    async with pricing_worker_claim_transaction({}):
        events.append("unbound")
    assert events[-1] == "unbound"


def _application():
    app = Sanic("pricing_evidence_" + uuid4().hex)
    app.add_route(control.control_get_import, "/control/v1/imports/<run_id>", methods={"GET"})
    return app


@pytest.mark.asyncio
@pytest.mark.parametrize("persisted", (None, "ordinary"), ids=("missing", "ordinary"))
async def test_evidence_selector_is_authenticated_and_never_qualified(monkeypatch, persisted):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "synthetic-token")
    _database(monkeypatch, _durable_import_request("plan-pricing-projection", "exact") if persisted else None)
    service = AsyncMock(side_effect=AssertionError("evidence selector reached the ordinary GET"))
    monkeypatch.setattr(control, "get_import_run", service)
    app = _application()
    path = "/control/v1/imports/exact?evidence=managed-pricing-no-work-v1"
    _, denied = await app.asgi_client.get(path)
    assert denied.status == 403
    headers_by_name = {"Authorization": "Bearer synthetic-token"}
    for suffix in ("unsupported", "managed-pricing-no-work-v1&evidence=managed-pricing-no-work-v1"):
        _, refused = await app.asgi_client.get("/control/v1/imports/exact?evidence=" + suffix, headers=headers_by_name)
        assert refused.status == 400
    _, unqualified = await app.asgi_client.get(path, headers=headers_by_name)
    assert unqualified.status == 409
    service.assert_not_awaited()


@pytest.mark.asyncio
async def test_ordinary_get_keeps_original_service(monkeypatch):
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "synthetic-token")
    service = AsyncMock(return_value={"run_id": "ordinary"})
    monkeypatch.setattr(control, "get_import_run", service)
    app = _application()
    _, returned = await app.asgi_client.get(
        "/control/v1/imports/ordinary", headers={"Authorization": "Bearer synthetic-token"}
    )
    assert returned.status == 200 and returned.json == {"run_id": "ordinary"}
    service.assert_awaited_once_with("ordinary")


@pytest.fixture
def calibrated_release(monkeypatch):
    limits_by_field = {
        "code_membership_probes": 3,
        "projection_membership_probes": 7,
        "code_member_cells": 2,
        "projection_member_cells": 5,
    }
    monkeypatch.setenv(admission.WORK_LIMITS_SETTING, json.dumps(limits_by_field))
    return {
        **_durable_import_request("plan-pricing-projection", "reserved-root"),
        "engine": control_imports.ENGINE_NAME,
        "node_id": control_imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "triggered_by": "release",
        "idempotency_key": RESERVED,
        "status": "failed",
    }


@pytest.mark.asyncio
async def test_calibrated_release_admits_insert_replay_and_claim(monkeypatch, calibrated_release):
    from api.plan_pricing_projection_v3_types import _BuildState
    from api.plan_pricing_projection_v3_work import _work_limits

    run = calibrated_release
    events = _database(monkeypatch, run)
    slot = _projection_connection(monkeypatch)
    await control_imports._admit_import_row("plan-pricing-projection", run, is_ptg_source_file_admission=False)
    assert isinstance(slot.status.await_args_list[-1].args[0], Insert)
    monkeypatch.setattr(control_imports, "find_importer_run_by_idempotency_key", AsyncMock(return_value=run))
    replay, created = await control_imports.create_import_run(run)
    assert not created and replay["run_id"] == run["run_id"]
    async with pricing_worker_claim_transaction(run):
        events.append("claim")
    assert events == ["begin", "claim", "commit"]
    limits = _work_limits(_BuildState(sha256()))
    assert (
        limits.code_membership_probes,
        limits.projection_membership_probes,
        limits.code_member_cells,
        limits.projection_member_cells,
    ) == (3, 7, 2, 5)


@pytest.mark.parametrize(
    "changes",
    [
        {"triggered_by": "api"},
        {"idempotency_key": "plan-pricing-projection:invalid"},
        {"retry_of_run_id": "unrelated"},
        {"idempotency_key": "plan-pricing-projection-retry:" + "f" * 64},
    ],
)
def test_calibrated_release_refuses_malformed_reserved_identity(calibrated_release, changes):
    with pytest.raises(ValueError, match="release_key_invalid"):
        admission.require_pricing_admission({**calibrated_release, **changes})


@pytest.mark.parametrize("value", ["{}", "[]", "0", "x", '{"code_membership_probes": 10}'])
def test_incomplete_work_limits_fail_closed(monkeypatch, calibrated_release, value):
    monkeypatch.setenv(admission.WORK_LIMITS_SETTING, value)
    with pytest.raises(ValueError, match="limits are invalid"):
        admission.require_pricing_admission(calibrated_release)


def test_work_limits_require_room_for_the_overflow_probe(monkeypatch, calibrated_release):
    limits_by_field = dict.fromkeys(admission._LIMIT_FIELDS, 2**63 - 1)
    monkeypatch.setenv(admission.WORK_LIMITS_SETTING, json.dumps(limits_by_field))
    with pytest.raises(ValueError, match="limits are invalid"):
        admission.require_pricing_admission(calibrated_release)


def _retry_of(root, parent):
    key = "plan-pricing-projection-retry:" + pricing_control_digest(
        {"admission_key": root["idempotency_key"], "retry_of_run_id": parent["run_id"]},
        domain="plan_pricing_projection_retry_v1",
    )
    return {**root, "run_id": parent["run_id"] + "-retry", "idempotency_key": key, "retry_of_run_id": parent["run_id"]}


@pytest.mark.asyncio
async def test_calibrated_release_validates_terminal_retry_lineage(calibrated_release):
    root = calibrated_release
    first = _retry_of(root, root)
    second = _retry_of(root, first)
    rows_by_id = {run["run_id"]: run for run in (root, first, second)}
    get_run = AsyncMock(side_effect=rows_by_id.get)
    await admission.require_pricing_retry_lineage(second, get_run)
    with pytest.raises(ValueError, match="retry_key_invalid"):
        await admission.require_pricing_retry_lineage({**second, "idempotency_key": first["idempotency_key"]}, get_run)
    with pytest.raises(ValueError, match="different request"):
        await admission.require_pricing_retry_lineage({**second, "params": {}}, get_run)
    with pytest.raises(ValueError, match="retry_lineage_invalid"):
        await admission.require_pricing_retry_lineage(_retry_of(root, second), get_run)
    first["status"] = "running"
    with pytest.raises(ValueError, match="retry_parent_not_terminal"):
        await admission.require_pricing_retry_lineage(second, get_run)


@pytest.mark.asyncio
async def test_release_retry_reads_durable_parent_without_reconciliation(monkeypatch, calibrated_release):
    parent = calibrated_release
    child = _retry_of(parent, parent)
    result = Mock()
    result.mappings.return_value.one_or_none.return_value = parent
    read = AsyncMock(return_value=result)
    monkeypatch.setattr(db, "execute", read)
    monkeypatch.setattr(
        control_imports, "get_import_run", AsyncMock(side_effect=AssertionError("unexpected reconciliation"))
    )
    monkeypatch.setattr(control_imports, "find_importer_run_by_idempotency_key", AsyncMock(return_value=child))
    replay, created = await control_imports.create_import_run(child)
    assert not created and replay["run_id"] == child["run_id"]
    read.assert_awaited_once()
    assert parent["run_id"] in read.await_args.args[0].compile().params.values()
