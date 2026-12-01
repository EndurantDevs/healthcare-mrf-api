# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Imported source preparation shares writer capacity and keeps dated checkpoints valid."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import AsyncMock, Mock

import pytest

from process import registry_imported_source_preparation as preparation
from tests.test_registry_imported_source_preparation import prepared_case as prepared_case
from tests.test_registry_typed_source_recipe import _recipe


def test_capture_size_uses_counted_families_when_header_total_is_missing():
    receipt_by_field = {"publication": {}, "families": {"Location": {"rows": 8}, "PractitionerRole": {"rows": 3}}}
    assert preparation._capture_size({"admission": receipt_by_field}) == 11
    receipt_by_field["publication"]["claimed_resource_count"] = 0
    assert preparation._capture_size({"admission": receipt_by_field}) == 11
    receipt_by_field["publication"]["claimed_resource_count"] = 12
    assert preparation._capture_size({"admission": receipt_by_field}) == 12


@pytest.mark.asyncio
async def test_transport_checkpoint_can_resume_before_reopening_source(prepared_case, monkeypatch):
    case = prepared_case
    descriptor = case.descriptors[0]
    descriptor["admission"]["publication"]["resource_hash_contract"] = "transport_bound_v1"
    retained = _recipe()
    retained.source_pin.capture["graph"]["origin"]["semantic_projection_as_of"] = None
    completed = AsyncMock(return_value=retained)
    monkeypatch.setattr(preparation, "completed_capture", completed)
    assert await preparation._prepare_recipe(case.connection, case.runtime, descriptor, "2026-10-01") == (
        retained,
        False,
    )
    completed.assert_awaited_once_with(case.connection, descriptor, "2026-10-01")
    assert not case.events


@pytest.mark.asyncio
async def test_expired_predecessor_and_checkpoint_rebuild_at_the_current_date(prepared_case, monkeypatch):
    case = prepared_case
    retained = _recipe()
    capture = retained.source_pin.capture
    capture["graph"]["origin"]["semantic_projection_as_of"] = None
    descriptor = case.descriptors[0]
    old_date = capture["graph"]["membership_as_of"]
    today = "2026-11-01"
    boundary_check = AsyncMock(return_value=False)
    monkeypatch.setattr(preparation, "can_reuse_imported_capture_date", boundary_check)
    completed = AsyncMock(side_effect=[None, retained])
    monkeypatch.setattr(preparation, "completed_capture", completed)
    assert await preparation._recover_dated_capture(case.connection, descriptor, today, old_date) is None
    assert [call.args[-1] for call in completed.await_args_list] == [today, old_date]
    fresh = _recipe(capture_id=7)
    prepare = AsyncMock(return_value=(fresh, True))
    monkeypatch.setattr(preparation, "_prepare_recipe", prepare)

    @asynccontextmanager
    async def transaction():
        yield case.connection

    assert await preparation._capture_or_reuse_fhir(transaction, case.runtime, descriptor, today, (retained,)) == (
        fresh,
        True,
    )
    assert boundary_check.await_count == 2
    prepare.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["complete", "native_error", "cancel"])
async def test_source_families_overlap_within_pool_and_drain(prepared_case, monkeypatch, outcome):
    case = prepared_case
    runtime = replace(
        case.runtime,
        capture_source_exports=tuple(Mock() for _ in range(4)),
        catalog_bindings=replace(case.runtime.catalog_bindings, prepared_inventory_token="a" * 64),
    )
    active, entered = set(), set()
    full, release = asyncio.Event(), asyncio.Event()

    @asynccontextmanager
    async def transaction():
        worker = asyncio.current_task()
        active.add(worker)
        entered.add(worker.get_name().split("-")[0])
        assert len(active) <= 4
        if len(active) == 4:
            full.set()
        try:
            yield
        finally:
            active.remove(worker)

    async def writer(open_transaction):
        async with open_transaction():
            await release.wait()

    async def family(name, open_transaction):
        writers = [asyncio.create_task(writer(open_transaction), name=f"{name}-{i}") for i in range(3)]
        try:
            await full.wait()
            if name == "native" and outcome == "native_error":
                raise ValueError("native source failed")
            await asyncio.gather(*writers)
        finally:
            for task in writers:
                task.cancel()
            await asyncio.gather(*writers, return_exceptions=True)
        return name

    monkeypatch.setattr(preparation, "_prepare_fhir_recipes", lambda tx, *_: family("fhir", tx))
    monkeypatch.setattr(preparation, "_prepare_native_recipes", lambda tx, *_: family("native", tx))
    async with asyncio.timeout(10):
        task = asyncio.create_task(preparation._prepare_source_families(transaction, runtime, "gen", (), "date", ()))
        await full.wait()
        if outcome == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        elif outcome == "native_error":
            with pytest.raises(ValueError, match="native source failed"):
                await task
        else:
            release.set()
            assert tuple(await task) == ("fhir", "native")
    assert entered == {"native", "fhir"} and not active
