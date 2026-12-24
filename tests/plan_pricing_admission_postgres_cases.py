# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Concurrent controllers admit one release build and preserve exact replay."""

import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio
from sanic import Sanic
from sanic.exceptions import SanicException, ServiceUnavailable
from sqlalchemy import select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.sql.dml import Insert

from api import control, control_imports
from api import plan_pricing_build_admission as policy
from api import plan_pricing_projection_cancel as cancellation
from api.plan_pricing_projection_contract import PROJECTION_CONTRACT
from db.connection import ConnectionProxy
from db.models import ImportRun, db
from process.plan_pricing_control import DELIVERY_FIELD, initial_delivery, pricing_control_digest
from tests.test_plan_pricing_free_space import _release_request


@pytest_asyncio.fixture(loop_scope="module")
async def pricing_admission_enqueue(monkeypatch):
    from tests.test_plan_pricing_idempotency_postgres import (
        _drop_import_run_table,
        _fake_enqueue,
        _reset_import_run_schema,
    )

    await _reset_import_run_schema()
    enqueue = AsyncMock(side_effect=_fake_enqueue)
    monkeypatch.setattr(control_imports, "_enqueue_selected_import", enqueue)
    monkeypatch.setattr(control_imports, "read_live_progress", lambda _run: None)
    monkeypatch.setattr(control_imports, "_write_run_live_progress", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(control_imports, "enqueue_status_event", lambda *_args, **_kwargs: None)
    try:
        yield enqueue
    finally:
        await _drop_import_run_table()


def _pricing_client():
    app = Sanic("pricing_admission_" + uuid4().hex)
    app.add_route(control.control_create_import, "/imports", methods={"POST"})
    app.add_route(control.control_retry_import, "/imports/<run_id>/retry", methods={"POST"})
    app.add_route(control.control_get_import, "/imports/<run_id>", methods={"GET"})
    app.add_route(control.control_list_imports, "/imports", methods={"GET"})
    app.exception(SanicException)(control.control_error)
    return app.asgi_client


def _race_at_native_insert(monkeypatch):
    """Race both inserts, then let the losing transaction retry against a committed slot."""
    both_read = asyncio.Barrier(2)
    original = ConnectionProxy.status
    released = asyncio.Event()
    admit = policy._admit_in_transaction
    committed = asyncio.Event()

    async def synchronized(connection, statement, **params):
        if isinstance(statement, Insert) and not released.is_set():
            await asyncio.wait_for(both_read.wait(), 10)
            released.set()
        return await original(connection, statement, **params)

    async def retry_after_commit(*args, **kwargs):
        try:
            result = await admit(*args, **kwargs)
        except DBAPIError as error:
            # A serialization failure can arrive before the other commit is visible.
            if getattr(error.orig, "sqlstate", None) == "40001":
                await asyncio.wait_for(committed.wait(), 10)
            raise
        if result is None:
            committed.set()
        return result

    monkeypatch.setattr(ConnectionProxy, "status", synchronized)
    monkeypatch.setattr(policy, "_admit_in_transaction", retry_after_commit)


async def test_two_controllers_admit_one_release_and_replay_its_exact_key(pricing_admission_enqueue, monkeypatch):
    first = _release_request(monkeypatch)
    first.pop("run_id")
    second_by_field = {**first, "idempotency_key": "plan-pricing-projection:" + "b" * 64}
    second_by_field["params"] = {**first["params"], "binding_manifest_digest": "c" * 64}
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "1")
    enqueue = pricing_admission_enqueue
    _race_at_native_insert(monkeypatch)
    clients = [_pricing_client(), _pricing_client()]
    requests = [first, second_by_field]
    headers_by_name = {"Authorization": "Bearer secret"}
    http_exchanges = await asyncio.gather(
        *(
            client.post("/imports", json=request, headers=headers_by_name)
            for client, request in zip(clients, requests, strict=True)
        )
    )
    responses = [response for _, response in http_exchanges]
    assert sorted(response.status for response in responses) == [201, 503]
    winner = next(i for i, response in enumerate(responses) if response.status == 201)
    loser = 1 - winner
    assert responses[loser].headers["Retry-After"] == "5"
    run_id = responses[winner].json["run_id"]
    stored = (await db.execute(select(ImportRun.run_id))).scalars().all()
    assert stored == [run_id] and enqueue.await_count == 1
    _, replay = await clients[loser].post("/imports", json=requests[winner], headers=headers_by_name)
    assert replay.status == 409 and replay.json["run_id"] == run_id
    _, busy = await clients[loser].post("/imports", json=requests[loser], headers=headers_by_name)
    assert busy.status == 503 and busy.headers["Retry-After"] == "5" and enqueue.await_count == 1
    await db.execute(update(ImportRun).where(ImportRun.run_id == run_id).values(status="succeeded"))
    _, next_run = await clients[loser].post("/imports", json=requests[loser], headers=headers_by_name)
    assert next_run.status == 201 and next_run.json["run_id"] != run_id and enqueue.await_count == 2
    replay_guard = AsyncMock()
    monkeypatch.setattr(policy, "require_live_factor_replay", replay_guard)
    _, old_replay = await clients[winner].post("/imports", json=requests[winner], headers=headers_by_name)
    assert old_replay.status == 409 and old_replay.json["run_id"] == run_id
    replay_guard.assert_awaited_once()


@pytest.mark.parametrize("other", ["same_key", "release_v4", "manual_v4", "retry"])
async def test_projection_slot_shares_normal_legacy_and_retry_admission(pricing_admission_enqueue, monkeypatch, other):
    initial = _release_request(monkeypatch)
    initial.pop("run_id")
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "1")
    enqueue = pricing_admission_enqueue
    clients = [_pricing_client(), _pricing_client()]
    headers_by_name = {"Authorization": "Bearer secret"}
    peer_by_field = {**initial, "idempotency_key": "plan-pricing-projection:" + "b" * 64}
    path = "/imports"
    if other == "same_key":
        peer_by_field = initial
    elif other == "retry":
        _, parent = await clients[1].post(path, json=peer_by_field, headers=headers_by_name)
        assert parent.status == 201
        parent_id = parent.json["run_id"]
        await db.execute(update(ImportRun).where(ImportRun.run_id == parent_id).values(status="failed"))
        retry_digest = pricing_control_digest(
            {"admission_key": peer_by_field["idempotency_key"], "retry_of_run_id": parent_id},
            domain="plan_pricing_projection_retry_v1",
        )
        peer_by_field = {
            "idempotency_key": "plan-pricing-projection-retry:" + retry_digest,
            "triggered_by": "release",
        }
        path = f"/imports/{parent_id}/retry"
        enqueue.reset_mock()
    else:
        peer_by_field["params"] = {**initial["params"], "projection_contract": PROJECTION_CONTRACT}
        if other == "manual_v4":
            peer_by_field.update(triggered_by="api", idempotency_key="manual-projection")
    _race_at_native_insert(monkeypatch)
    (_, factor), (_, peer) = await asyncio.gather(
        clients[0].post("/imports", json=initial, headers=headers_by_name),
        clients[1].post(path, json=peer_by_field, headers=headers_by_name),
    )
    assert enqueue.await_count == 1
    stored = (await db.execute(select(ImportRun.run_id).where(ImportRun.status == "queued"))).scalars().one()
    if other == "same_key":
        assert (
            sorted((factor.status, peer.status)) == [201, 409]
            and factor.json["run_id"] == peer.json["run_id"] == stored
        )
    elif factor.status == 201:
        assert factor.json["run_id"] == stored
        assert peer.status == {"release_v4": 400, "manual_v4": 409, "retry": 503}[other]
        if peer.status == 409:
            assert peer.json["run_id"] == stored
    else:
        assert factor.status == 503 and factor.headers["Retry-After"] == "5"
        assert peer.status in (200, 201) and peer.json["run_id"] == stored


async def test_native_free_space_deferral_and_replay_before_headroom(pricing_admission_enqueue, monkeypatch):
    request = _release_request(monkeypatch)
    request.pop("run_id")
    client = _pricing_client()
    headers_by_name = {"Authorization": "Bearer secret"}
    monkeypatch.setenv(policy.MIN_FREE_SETTING, str(10**30))
    _, refused = await client.post("/imports", json=request, headers=headers_by_name)
    assert refused.status == 503 and refused.headers["Retry-After"] == "5"
    assert not (await db.execute(select(ImportRun.run_id))).scalars().all()
    pricing_admission_enqueue.assert_not_awaited()
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "1")
    _, admitted = await client.post("/imports", json=request, headers=headers_by_name)
    assert admitted.status == 201
    run_id = admitted.json["run_id"]
    await db.execute(update(ImportRun).where(ImportRun.run_id == run_id).values(status="failed"))
    monkeypatch.setenv(policy.MIN_FREE_SETTING, str(10**30))
    _, replayed = await client.post("/imports", json=request, headers=headers_by_name)
    assert replayed.status == 409 and replayed.json["run_id"] == run_id
    receipt = pricing_control_digest(
        {"admission_key": request["idempotency_key"], "retry_of_run_id": run_id},
        domain="plan_pricing_projection_retry_v1",
    )
    retry_by_field = {"triggered_by": "release", "idempotency_key": "plan-pricing-projection-retry:" + receipt}
    _, refused_retry = await client.post(f"/imports/{run_id}/retry", json=retry_by_field, headers=headers_by_name)
    assert refused_retry.status == 503 and refused_retry.headers["Retry-After"] == "5"
    assert (await db.execute(select(ImportRun.run_id))).scalars().all() == [run_id]
    pricing_admission_enqueue.assert_awaited_once()


async def test_factor_cancellation_and_queue_delivery_are_ordered(pricing_admission_enqueue, monkeypatch):
    request = _release_request(monkeypatch)
    request.pop("run_id")
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "1")
    _, accepted = await _pricing_client().post("/imports", json=request, headers={"Authorization": "Bearer secret"})
    assert accepted.status == 201
    run_id = accepted.json["run_id"]
    pending_by_field = {**accepted.json, "phase_detail": "created"}
    pending_by_field["metrics"] = {**pending_by_field["metrics"], DELIVERY_FIELD: initial_delivery(run_id)}
    await db.execute(
        update(ImportRun)
        .where(ImportRun.run_id == run_id)
        .values(phase_detail="created", metrics=pending_by_field["metrics"])
    )
    entered, finish = asyncio.Event(), asyncio.Event()

    async def sending(run):
        entered.set()
        await asyncio.wait_for(finish.wait(), 5)
        from tests.test_plan_pricing_idempotency_postgres import _fake_enqueue

        return await _fake_enqueue(run)

    monkeypatch.setattr(control_imports, "_enqueue_selected_import", sending)
    producer = asyncio.create_task(policy.deliver_pending_factor_run(pending_by_field))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        with pytest.raises(ServiceUnavailable) as contended:
            await cancellation.request_factor_cancel({"run_id": run_id})
        assert contended.value.status_code == 503 and contended.value.headers["Retry-After"] == "1"
    finally:
        finish.set()
        assert (await producer)["run_id"] == run_id
    assert (await cancellation._reserve(run_id))["status"] == "canceling"
    skipped = AsyncMock()
    monkeypatch.setattr(control_imports, "_enqueue_selected_import", skipped)
    assert (await policy.deliver_pending_factor_run(pending_by_field))["status"] == "canceling"
    skipped.assert_not_awaited()


async def test_invalid_factor_run_ids_are_refused_before_queueing(pricing_admission_enqueue, monkeypatch):
    request = _release_request(monkeypatch)
    monkeypatch.setenv(policy.MIN_FREE_SETTING, "1")
    client = _pricing_client()
    for bad_id in ("external-run", "run_" + "a" * 31, "run_" + "G" * 32):
        _, refused = await client.post(
            "/imports", json={**request, "run_id": bad_id}, headers={"Authorization": "Bearer secret"}
        )
        assert refused.status == 400
    assert (await db.execute(select(ImportRun.run_id))).scalars().all() == []
    pricing_admission_enqueue.assert_not_awaited()
    canonical = "run_" + uuid4().hex
    _, admitted = await client.post(
        "/imports", json={**request, "run_id": canonical}, headers={"Authorization": "Bearer secret"}
    )
    assert admitted.status == 201 and admitted.json["run_id"] == canonical
    pricing_admission_enqueue.assert_awaited_once()
    await db.execute(update(ImportRun).where(ImportRun.run_id == canonical).values(status="succeeded"))
    legacy_by_field = {
        **request,
        "run_id": "existing-format",
        "idempotency_key": "plan-pricing-projection:" + "b" * 64,
        "params": {**request["params"], "projection_contract": PROJECTION_CONTRACT},
    }
    _, legacy_run = await client.post("/imports", json=legacy_by_field, headers={"Authorization": "Bearer secret"})
    assert legacy_run.status == 201 and legacy_run.json["run_id"] == legacy_by_field["run_id"]
    _, replay = await client.post("/imports", json=legacy_by_field, headers={"Authorization": "Bearer secret"})
    assert (
        replay.status == 409
        and replay.json["run_id"] == legacy_by_field["run_id"]
        and pricing_admission_enqueue.await_count == 2
    )
