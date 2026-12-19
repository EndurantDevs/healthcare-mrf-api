# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import attributes


class _TrackedTransaction:
    def __init__(self, state):
        self.state = state

    async def __aenter__(self):
        self.state["active"] = True
        self.state["events"].append("begin")

    async def __aexit__(self, error_type, *_args):
        self.state["active"] = False
        self.state["events"].append("rollback" if error_type else "commit")


@pytest.mark.asyncio
async def test_idle_attribute_shutdown_does_not_touch_database(monkeypatch):
    ensure = AsyncMock()
    monkeypatch.setattr(attributes, "ensure_database", ensure)

    await attributes.finalize_attribute_tables({"context": {"tables_prepared": False}})

    ensure.assert_not_awaited()


@pytest.mark.asyncio
async def test_partial_attribute_family_fails_before_cutover_or_generation(monkeypatch):
    monkeypatch.setattr(attributes, "ensure_database", AsyncMock())
    monkeypatch.setattr(
        attributes,
        "make_class",
        lambda model, *_args, **_kwargs: SimpleNamespace(__tablename__=model.__tablename__ + "_stage"),
    )
    monkeypatch.setattr(
        attributes,
        "_is_table_available",
        AsyncMock(side_effect=[True, False, True, True]),
    )
    writer = AsyncMock()
    monkeypatch.setattr(attributes, "publish_local_reference_family_generation", writer)

    with pytest.raises(RuntimeError, match="stages are missing"):
        await attributes.finalize_attribute_tables(
            {
                "import_date": "20260914",
                "context": {"tables_prepared": True, "test_mode": True},
            }
        )

    writer.assert_not_awaited()


@pytest.fixture
def cutover(monkeypatch):
    """Fake a complete staged family and record what happens inside its cutover transaction."""
    state_by_field = {"active": False, "events": []}
    generation_writes = []
    swaps = []
    monkeypatch.setattr(attributes, "_TABLE_STATE_BY_KEY", {"is_prepared": True})
    monkeypatch.setattr(attributes, "ensure_database", AsyncMock())
    monkeypatch.setattr(
        attributes,
        "make_class",
        lambda model, *_args, **_kwargs: SimpleNamespace(__tablename__=model.__tablename__ + "_stage"),
    )
    monkeypatch.setattr(attributes, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(attributes, "_finalize_attribute_stage", AsyncMock())

    async def status(statement):
        assert state_by_field["active"] is True
        state_by_field["events"].append(statement)

    async def swap(*_args):
        assert state_by_field["active"] is True
        swaps.append(_args)
        state_by_field["events"].append(_args[1].__tablename__)

    async def write(*_args, **_kwargs):
        assert state_by_field["active"] is True
        generation_writes.append((_args, _kwargs))
        state_by_field["events"].append("generation")

    monkeypatch.setattr(attributes, "_swap_attribute_stage", swap)
    monkeypatch.setattr(attributes, "publish_local_reference_family_generation", write)
    monkeypatch.setattr(attributes.db, "status", status)
    monkeypatch.setattr(attributes.db, "transaction", lambda: _TrackedTransaction(state_by_field))
    monkeypatch.setattr(attributes, "print_time_info", lambda _start: None)
    monkeypatch.setattr(attributes, "rebuild_plan_search_summary", AsyncMock())
    context_by_field = {
        "import_date": "20260914",
        "context": {"tables_prepared": True, "test_mode": True, "start": None},
    }
    return SimpleNamespace(
        state=state_by_field, swaps=swaps, generation_writes=generation_writes, context=context_by_field
    )


@pytest.mark.asyncio
async def test_complete_attribute_family_writes_generation_inside_cutover(cutover):
    await attributes.finalize_attribute_tables(cutover.context)
    await attributes.finalize_attribute_tables(cutover.context)

    assert cutover.state["active"] is False
    assert len(cutover.swaps) == 4
    assert len(cutover.generation_writes) == 1
    assert cutover.context["context"]["tables_prepared"] is False
    assert attributes._TABLE_STATE_BY_KEY["is_prepared"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [None, RuntimeError("summary failure")])
async def test_finished_import_refreshes_summary_once_after_cutover_commits(cutover, monkeypatch, error):
    async def refresh(**_kwargs):
        assert cutover.state["active"] is False
        assert len(cutover.swaps) == 4
        if error:
            raise error

    rebuild = AsyncMock(side_effect=refresh)
    monkeypatch.setattr(attributes, "rebuild_plan_search_summary", rebuild)

    with pytest.raises(RuntimeError, match="summary failure") if error else nullcontext():
        await attributes.finalize_attribute_tables(cutover.context)
    await attributes.finalize_attribute_tables(cutover.context)

    rebuild.assert_awaited_once_with(test_mode=True)


@pytest.mark.asyncio
async def test_import_before_first_mrf_publication_skips_summary(cutover, monkeypatch):
    async def is_available(_schema, table_name):
        return table_name != "plan"

    monkeypatch.setattr(attributes, "_is_table_available", is_available)

    await attributes.finalize_attribute_tables(cutover.context)

    assert len(cutover.swaps) == 4
    attributes.rebuild_plan_search_summary.assert_not_awaited()


@pytest.mark.asyncio
async def test_lock_timeout_rolls_back_and_retries_the_whole_cutover(cutover, monkeypatch):
    swap = attributes._swap_attribute_stage
    lock_timeout = RuntimeError("canceling statement due to lock timeout")
    lock_timeout.sqlstate = "55P03"

    async def time_out_on_second_table(*args):
        await swap(*args)
        if len(cutover.swaps) == 2:
            raise lock_timeout

    async def sleep(_seconds):
        cutover.state["events"].append("sleep")

    monkeypatch.setattr(attributes, "_swap_attribute_stage", time_out_on_second_table)
    monkeypatch.setattr("process.mrf_publication_receipt.asyncio.sleep", sleep)

    await attributes.finalize_attribute_tables(cutover.context)

    opening_events = ["begin", "SET LOCAL lock_timeout = '100ms'", "plan_attributes_stage", "plan_prices_stage"]
    assert cutover.state["events"] == [
        *(*opening_events, "rollback", "sleep"),
        *(*opening_events, "plan_rating_areas_stage", "plan_benefits_stage", "generation", "commit"),
    ]
    assert cutover.context["context"]["tables_prepared"] is False
