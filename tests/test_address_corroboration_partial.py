# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Boundaries and failure handling for partial payer preparation."""

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import address_corroboration_partial as loader


def test_native_page_keeps_parent_descriptions_and_rejects_excess_rows():
    module = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    row = (101, "200 North First St", None, "55443-1234", None, "ak-1", "Example", None, None)
    other = (*row[:6], "Example", None, "Other")
    items, parents, skipped, duplicates = module.prepare_payer_evidence_v3(
        [row, row, other, (101, None, None, None, None, None, None, None, None)]
    )
    assert sorted(items) == [
        (101, "200|1ST|55443", "|N||1ST|ST", 0, "ak-1"),
        (101, "200|1ST|55443", "|N||1ST|ST", 1, "ak-1"),
    ]
    assert parents == [row[6:], other[6:]]
    assert (skipped, duplicates) == (1, 1)
    with pytest.raises(ValueError, match="page exceeds"):
        module.prepare_payer_evidence_v3([row] * (loader._PAGE_ROWS + 1))


def test_only_unbound_partial_writer_with_native_page_support(monkeypatch):
    database = SimpleNamespace(transaction=object, _transaction_binding=lambda: None, _reader_binding=lambda: None)
    callbacks = SimpleNamespace(database=database, is_env_enabled=lambda *_: True)
    config = SimpleNamespace(affected_group_table="affected")
    module = SimpleNamespace()
    monkeypatch.setattr(loader.rows, "native_preparation_module", lambda: module)
    monkeypatch.setattr(loader.admission, "_native", lambda: SimpleNamespace(db=database))

    obs_source = SimpleNamespace(address_key_expr="o.address_key")

    def options():
        return loader.phase_options(callbacks, "sample", "pairs", config, obs_source)

    assert not options()
    module.prepare_payer_evidence_v3 = object
    assert callable(options()["execute"])
    for owner, field, replacement in (
        (config, "affected_group_table", None),
        (loader.scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False),
        (callbacks, "database", SimpleNamespace()),
        (database, "_transaction_binding", object),
        (database, "_reader_binding", object),
        (loader.candidate, "has_source_query", lambda: True),
        (loader.ordinary, "current", object),
        (loader.candidate, "current", object),
    ):
        with monkeypatch.context() as change:
            change.setattr(owner, field, replacement)
            assert not options()
    for scope in (loader.admission._ADMISSION, loader.source_policy._FACTORY, loader.source_policy._PUBLISHER):
        token = scope.set(object())
        try:
            assert not options()
        finally:
            scope.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "slot, skipped, parents, status, error",
    [
        (0, 1, [], "", "observation accounting"),
        (0, 0, [], "", "parent mapping"),
        (-1, 0, [("parent",)], "", "parent mapping"),
        (1, 0, [("parent",)], "", "parent mapping"),
        (0, 0, [("parent",)], "COPY 0", "COPY accounting"),
    ],
)
async def test_page_rejects_bad_counts_and_parent_mapping(slot, skipped, parents, status, error):
    query = SimpleNamespace(fetch=AsyncMock(return_value=parents))
    driver = SimpleNamespace(copy_records_to_table=AsyncMock(return_value=status))

    def prepare(_):
        return [(101, "key", "sig", slot, None)], [("Example", None, None)], skipped, 0

    with pytest.raises(RuntimeError, match=error):
        await loader._copy_page(driver, "scratch", prepare, [(101,)], query)
    assert driver.copy_records_to_table.await_count == int(bool(status))


@pytest.mark.asyncio
async def test_cancelled_page_drains_before_driver_reuse():
    started = asyncio.Event()
    release = threading.Event()
    finished = threading.Event()
    loop = asyncio.get_running_loop()

    def prepare(_):
        loop.call_soon_threadsafe(started.set)
        release.wait(timeout=5)
        finished.set()
        return [], [], 1, 0

    task = asyncio.create_task(loader._copy_page(None, "scratch", prepare, [(101,)], None))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished.is_set()


@pytest.mark.asyncio
async def test_stage_rejects_autocommit_and_unexpected_rows(monkeypatch):
    driver = SimpleNamespace(is_in_transaction=lambda: False)
    with pytest.raises(RuntimeError, match="executing transaction"):
        await loader._stage_channel(driver, "scratch", None, None)
    driver.is_in_transaction = lambda: True
    driver.cursor = AsyncMock(return_value=SimpleNamespace(fetch=AsyncMock(return_value=[])))
    driver.execute = AsyncMock()
    driver.prepare = AsyncMock()
    driver.fetchval = AsyncMock(return_value=1)
    monkeypatch.setattr(loader, "_observation_sql", lambda _: "SELECT 1")

    def prepare_payer_evidence_v3(_):
        return [], [], 0, 0

    with pytest.raises(RuntimeError, match="stage count"):
        await loader._stage_channel(driver, "scratch", None, prepare_payer_evidence_v3)
    driver.execute.assert_awaited_once()
