# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
from types import SimpleNamespace

import pytest

from process import control_lifecycle, import_free_space
from process.control_lifecycle import control_single_job_start
from process.import_free_space import LowFreeSpaceError, run_above_free_space_floor

GUARDED = "entity-address-unified"
DISK = "/synthetic/import-disk"


def _configure(monkeypatch, free_bytes_by_poll, *, min_free_bytes=100):
    """Guard the synthetic disk and report successive free-space readings."""
    readings = iter(free_bytes_by_poll)
    polled_paths = []

    def disk_usage(path):
        polled_paths.append(path)
        return SimpleNamespace(free=next(readings))

    monkeypatch.setenv(import_free_space.FREE_SPACE_PATH_SETTING, DISK)
    monkeypatch.setenv(import_free_space.MIN_FREE_BYTES_SETTING, str(min_free_bytes))
    monkeypatch.setattr(import_free_space.shutil, "disk_usage", disk_usage)
    monkeypatch.setattr(import_free_space, "POLL_SECONDS", 0.01)
    return polled_paths


async def _finished():
    return {"ok": True}


@pytest.mark.parametrize(
    ("importer", "path", "min_free_bytes"),
    [(GUARDED, "", "100"), (GUARDED, DISK, ""), (GUARDED, DISK, "not-a-number"), ("npi", DISK, "100")],
)
async def test_guard_stays_off_without_complete_settings_or_for_other_importers(
    monkeypatch, importer, path, min_free_bytes
):
    monkeypatch.setenv(import_free_space.FREE_SPACE_PATH_SETTING, path)
    monkeypatch.setenv(import_free_space.MIN_FREE_BYTES_SETTING, min_free_bytes)
    monkeypatch.setattr(import_free_space.shutil, "disk_usage", pytest.fail)

    assert await run_above_free_space_floor(importer, _finished) == {"ok": True}


async def test_guard_refuses_to_start_below_the_floor(monkeypatch):
    _configure(monkeypatch, [99])
    start_calls = []

    async def step():
        start_calls.append(True)

    with pytest.raises(LowFreeSpaceError, match="below the 100-byte floor"):
        await run_above_free_space_floor(GUARDED, step)
    assert start_calls == []


async def test_guard_cancels_a_running_step_when_free_space_falls(monkeypatch):
    polled_paths = _configure(monkeypatch, [500, 300, 99])
    cancelled = asyncio.Event()

    async def step():
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    with pytest.raises(LowFreeSpaceError):
        await run_above_free_space_floor(GUARDED, step)
    assert cancelled.is_set()
    assert polled_paths == [DISK, DISK, DISK]


async def test_guard_returns_the_step_result_while_space_remains(monkeypatch):
    _configure(monkeypatch, [500] * 100)

    async def step():
        await asyncio.sleep(0.03)
        return "published"

    assert await run_above_free_space_floor(GUARDED, step) == "published"


async def test_guard_keeps_running_when_the_disk_cannot_be_read(monkeypatch):
    _configure(monkeypatch, [])

    def unreadable(path):
        raise OSError("stale file handle")

    monkeypatch.setattr(import_free_space.shutil, "disk_usage", unreadable)

    async def step():
        await asyncio.sleep(0.03)
        return "published"

    assert await run_above_free_space_floor(GUARDED, step) == "published"


async def test_control_run_fails_with_low_free_space_before_the_rebuild_starts(monkeypatch):
    _configure(monkeypatch, [10])
    marks = []
    start_calls = []

    async def is_control_run_marked(run_id, **kwargs):
        marks.append(kwargs)
        return True

    async def process_data(ctx, task):
        start_calls.append(task)

    monkeypatch.setattr(control_lifecycle, "mark_control_run", is_control_run_marked)
    monkeypatch.setattr(
        control_lifecycle,
        "import_module",
        lambda name: SimpleNamespace(process_data=process_data) if name == "fake.module" else None,
    )

    with pytest.raises(LowFreeSpaceError):
        await control_single_job_start(
            {"redis": object()},
            {
                "run_id": "run_1",
                "importer": GUARDED,
                "target_module": "fake.module",
                "target_function": "process_data",
            },
        )

    assert start_calls == []
    assert [mark["status"] for mark in marks] == ["running", "failed"]
    assert marks[-1]["error"]["code"] == "low_free_space"


async def test_guarded_rebuild_hands_its_context_to_unguarded_publication(monkeypatch):
    _configure(monkeypatch, [500] * 100)
    marks = []

    async def is_control_run_marked(run_id, **kwargs):
        marks.append(kwargs)
        return True

    async def process_data(ctx, task):
        await asyncio.sleep(0.03)
        ctx.setdefault("context", {})["run"] = 1

    async def shutdown(ctx):
        return {"published_after_run": ctx["context"]["run"]}

    monkeypatch.setattr(control_lifecycle, "mark_control_run", is_control_run_marked)
    monkeypatch.setattr(
        control_lifecycle,
        "import_module",
        lambda name: SimpleNamespace(process_data=process_data, shutdown=shutdown) if name == "fake.module" else None,
    )

    run_response = await control_single_job_start(
        {"redis": object()},
        {
            "run_id": "run_1",
            "importer": GUARDED,
            "target_module": "fake.module",
            "target_function": "process_data",
            "run_shutdown": True,
        },
    )

    assert run_response["status"] == "succeeded"
    assert run_response["result"] == {"published_after_run": 1}
    assert [mark["status"] for mark in marks] == ["running", "succeeded"]
