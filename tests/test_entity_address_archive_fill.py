# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Decisions of the refresh's archive step that need no database."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import entity_address_archive_fill as archive_fill

TRUST_FLAG = "HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY"


def _refresh(*, is_archive_present=True, missing=()):
    """Stand in for the refresh module; every count query returns the same missing addresses."""
    return SimpleNamespace(
        _has_table=AsyncMock(return_value=is_archive_present),
        _run_sql_phase=AsyncMock(return_value=0),
        _archived_identifier=lambda table, suffix: f"{table}_{suffix}",
        enqueue_live_progress=Mock(),
        db=SimpleNamespace(
            status=AsyncMock(), all=AsyncMock(return_value=list(missing)), scalar=AsyncMock(return_value=0)
        ),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("flag", "is_archive_present", "reason"),
    [
        ("true", True, "stored_keys_preferred"),
        ("false", False, "archive_absent"),
        ("false", True, "no_native_keys"),
    ],
)
async def test_step_says_why_it_did_not_run(monkeypatch, flag, is_archive_present, reason):
    monkeypatch.setenv(TRUST_FLAG, flag)
    refresh = _refresh(is_archive_present=is_archive_present)
    context_map = {}

    await archive_fill.archive_missing_addresses(refresh, "mrf", "raw", context=context_map, run_id="run-1")

    assert archive_fill.publish_metrics(context_map)["address_archive_fill"] == {"skipped": reason}
    refresh.db.status.assert_not_awaited()


@pytest.mark.asyncio
async def test_addresses_of_an_unknown_source_are_reported(monkeypatch):
    """A source nobody mapped to an archive bit is named in the run's progress instead of passing unnoticed."""
    monkeypatch.setenv(TRUST_FLAG, "false")
    monkeypatch.setattr(archive_fill.batches, "_drop_live", AsyncMock())
    refresh = _refresh(missing=[("new_source", 3)])
    context_map = {}
    token = archive_fill.batches._TABLE.set("mrf.cache")
    try:
        await archive_fill.archive_missing_addresses(refresh, "mrf", "raw", context=context_map, run_id="run-1")
    finally:
        archive_fill.batches._TABLE.reset(token)

    assert context_map["address_archive_fill"]["inserted"] == {}
    assert context_map["address_archive_fill"]["still_missing"] == {"new_source": 3}
    progress = refresh.enqueue_live_progress.call_args.kwargs
    assert (progress["status"], progress["run_id"]) == ("warning", "run-1")
    assert "new_source" in progress["message"]
