# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Recover a committed pricing intent after the producer loses its Redis send or SQL acknowledgment."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from api import control_imports as control
from api import plan_pricing_build_admission as admission
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PROJECTION_CONTRACT
from db.models import ImportRun, db
from process.plan_pricing_control import DELIVERY_FIELD, initial_delivery
from tests.plan_pricing_admission_postgres_cases import _pricing_client
from tests.test_plan_pricing_free_space import _release_request


def _submitted_job_id(options, jobs):
    key = options["_job_id"]
    if key in jobs:
        return None
    jobs.add(key)
    return SimpleNamespace(job_id=key)


async def test_unreserved_factor_build_never_occupies_slot(pricing_admission_enqueue, monkeypatch):
    request = _release_request(monkeypatch)
    client = _pricing_client()
    headers_by_name = {"Authorization": "Bearer secret"}
    monkeypatch.setenv(admission.MIN_FREE_SETTING, "1")
    for key in (None, "ordinary-request"):
        for trigger in (None, "release"):
            unmanaged_by_field = {**request, "idempotency_key": key, "triggered_by": trigger}
            _, result = await client.post("/imports", json=unmanaged_by_field, headers=headers_by_name)
            assert result.status == 400
    assert not (await db.execute(select(ImportRun.run_id))).scalars().all()
    pricing_admission_enqueue.assert_not_awaited()
    _, accepted = await client.post("/imports", json=request, headers=headers_by_name)
    assert accepted.status == 201


async def _recover(client, route, request, headers_by_name):
    if route == "post":
        _, response = await client.post("/imports", json=request, headers=headers_by_name)
        assert response.status == 409
        return response.json
    if route == "run":
        _, response = await client.get("/imports/" + request["run_id"], headers=headers_by_name)
        assert response.status == 200
        return response.json
    _, response = await client.get(
        "/imports",
        params={"importer": request["importer"], "idempotency_key": request["idempotency_key"]},
        headers=headers_by_name,
    )
    assert response.status == 200
    return response.json["items"][0]


@pytest.mark.parametrize("before_redis", [True, False])
@pytest.mark.parametrize("route", ["post", "run", "key"])
async def test_pending_delivery_recovers_one_job_and_acknowledgement(
    pricing_admission_enqueue, monkeypatch, route, before_redis
):
    request = _release_request(monkeypatch)
    client, peer = _pricing_client(), _pricing_client()
    headers_by_name = {"Authorization": "Bearer secret"}
    monkeypatch.setenv(admission.MIN_FREE_SETTING, "1")
    jobs = set()
    redis = AsyncMock()
    redis.enqueue_job.side_effect = lambda *args, **options: _submitted_job_id(options, jobs)
    monkeypatch.setattr(control, "create_pool", AsyncMock(return_value=redis))
    if before_redis:
        pricing_admission_enqueue.side_effect = RuntimeError("delivery interrupted")
    else:
        monkeypatch.setattr(control, "_enqueue_selected_import", _SELECTED_ENQUEUE)
    with monkeypatch.context() as interrupted:
        interrupted.setattr(
            control, "_write_enqueue_result", AsyncMock(side_effect=RuntimeError("acknowledgement interrupted"))
        )
        _, stopped = await client.post("/imports", json=request, headers=headers_by_name)
    assert stopped.status == 500
    pending = (await db.execute(select(ImportRun.metrics))).scalar_one()
    assert pending[DELIVERY_FIELD] == initial_delivery(request["run_id"])
    assert len(jobs) == int(not before_redis)
    monkeypatch.setattr(control, "_enqueue_selected_import", _SELECTED_ENQUEUE)
    replies = await asyncio.gather(
        *(_recover(observer, route, request, headers_by_name) for observer in (client, peer))
    )
    assert all(reply["run_id"] == request["run_id"] for reply in replies)
    assert "settled" in {reply["metrics"][DELIVERY_FIELD]["state"] for reply in replies}
    assert jobs == {pending["job_id"]} and redis.enqueue_job.await_count == 1 + int(not before_redis)
    settled = await _recover(peer, route, request, headers_by_name)
    assert settled["metrics"][DELIVERY_FIELD]["state"] == "settled"
    assert redis.enqueue_job.await_count == 1 + int(not before_redis)


_SELECTED_ENQUEUE = control._enqueue_selected_import


@pytest.mark.parametrize("contract", [FACTOR_CONTRACT, PROJECTION_CONTRACT])
async def test_other_status_reads_do_not_send_or_wait(pricing_admission_enqueue, monkeypatch, contract):
    request = _release_request(monkeypatch, contract)
    client = _pricing_client()
    headers_by_name = {"Authorization": "Bearer secret"}
    monkeypatch.setenv(admission.MIN_FREE_SETTING, "1")
    pricing_admission_enqueue.side_effect = RuntimeError("delivery interrupted")
    _, stopped = await client.post("/imports", json=request, headers=headers_by_name)
    assert stopped.status == 500
    pricing_admission_enqueue.reset_mock()
    _, page = await client.get("/imports", params={"status": "queued"}, headers=headers_by_name)
    assert page.status == 200 and [row["run_id"] for row in page.json["items"]] == [request["run_id"]]
    async with db.engine.begin() as writer:
        await writer.scalar(select(ImportRun.run_id).where(ImportRun.run_id == request["run_id"]).with_for_update())
        observed = await asyncio.wait_for(_recover(client, "key", request, headers_by_name), timeout=2)
        assert observed["metrics"][DELIVERY_FIELD]["state"] == "pending"
    if contract == PROJECTION_CONTRACT:
        assert (await _recover(client, "run", request, headers_by_name))["metrics"][DELIVERY_FIELD][
            "state"
        ] == "pending"
    pricing_admission_enqueue.assert_not_awaited()
