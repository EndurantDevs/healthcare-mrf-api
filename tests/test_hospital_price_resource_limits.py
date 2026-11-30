# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Capacity admission proof for hospital-price orchestration."""

from __future__ import annotations

import asyncio
import hashlib
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from tests.hospital_price_orchestration_support import (
    ArtifactStore as _ArtifactStore,
)
from tests.hospital_price_orchestration_support import (
    Attempt,
    DownloadedSource,
)
from tests.hospital_price_orchestration_support import (
    orchestrator_module as _orchestrator_module,
)


def _configure_resource_budgets(orchestrator, monkeypatch) -> int:
    parser_memory = orchestrator._runtime.HOSPITAL_MRF_PARSER_BASE_MEMORY_BYTES + 80
    configured_env_by_name = {
        "HLTHPRT_HOSPITAL_MRF_MAX_BYTES": "100",
        "HLTHPRT_HOSPITAL_MRF_MAX_DECOMPRESSED_BYTES": "120",
        "HLTHPRT_HOSPITAL_MRF_MAX_OUTPUT_BYTES": "80",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_RAW_BYTES": "250",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_SCRATCH_BYTES": "650",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_MEMORY_BYTES": str(2 * parser_memory),
        "HLTHPRT_HOSPITAL_PRICE_DATABASE_GROWTH_BYTES": "200",
        "HLTHPRT_HOSPITAL_PRICE_MIN_FREE_BYTES": "20",
    }
    for env_name, env_value in configured_env_by_name.items():
        monkeypatch.setenv(env_name, env_value)
    monkeypatch.setattr(
        orchestrator._runtime.shutil,
        "disk_usage",
        lambda _path: SimpleNamespace(free=2000),
    )
    return parser_memory


def test_artifact_store_requires_dedicated_absolute_root(tmp_path, monkeypatch):
    orchestrator = _orchestrator_module()
    env_name = orchestrator._runtime.HOSPITAL_PRICE_ARTIFACT_DIR_ENV
    monkeypatch.delenv(env_name, raising=False)
    with pytest.raises(RuntimeError, match="must be an absolute path"):
        orchestrator._runtime.hospital_price_artifact_store()
    monkeypatch.setenv(env_name, "relative")
    with pytest.raises(RuntimeError, match="must be an absolute path"):
        orchestrator._runtime.hospital_price_artifact_store()
    monkeypatch.setenv(env_name, str(tmp_path))
    assert orchestrator._runtime.hospital_price_artifact_store().root == tmp_path


def test_resource_limits_derive_workers_from_explicit_byte_budgets(tmp_path, monkeypatch):
    orchestrator = _orchestrator_module()
    parser_memory = _configure_resource_budgets(orchestrator, monkeypatch)

    assert orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 8, 5, 0) == (
        2,
        2,
        2,
        2,
        100,
        120,
        80,
        1640,
    )
    assert orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 1, 1, 0)[:4] == (1, 1, 2, 2)

    free_bytes = 3_001_640
    monkeypatch.setattr(
        orchestrator._runtime.shutil,
        "disk_usage",
        lambda _path: SimpleNamespace(free=free_bytes),
    )
    store = _ArtifactStore(tmp_path)
    assert orchestrator._runtime.resource_limits(store, 8, 5, 3)[:4] == (2, 2, 2, 2)
    free_bytes = 3_000_119
    with pytest.raises(RuntimeError, match="storage capacity is insufficient"):
        orchestrator._runtime.resource_limits(store, 8, 5, 3)

    free_bytes = 1840
    limits = orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 8, 5, 0)
    free_bytes = limits[-1]
    orchestrator._runtime.require_disk_capacity(_ArtifactStore(tmp_path), limits[-1])
    free_bytes -= 1
    with pytest.raises(RuntimeError, match="storage capacity is insufficient"):
        orchestrator._runtime.require_disk_capacity(_ArtifactStore(tmp_path), limits[-1])

    monkeypatch.setenv("HLTHPRT_HOSPITAL_PRICE_ACTIVE_MEMORY_BYTES", str(parser_memory - 1))
    with pytest.raises(RuntimeError, match="cannot admit one source"):
        orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 8, 5, 0)
    monkeypatch.setenv("HLTHPRT_HOSPITAL_PRICE_ACTIVE_MEMORY_BYTES", str(2 * parser_memory))
    monkeypatch.setenv("HLTHPRT_HOSPITAL_PRICE_ACTIVE_RAW_BYTES", "99")
    with pytest.raises(RuntimeError, match="cannot admit one source"):
        orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 8, 5, 0)


def test_resource_limits_fail_before_work_when_capacity_is_unconfigured_or_low(tmp_path, monkeypatch):
    orchestrator = _orchestrator_module()
    for name in (
        "HLTHPRT_HOSPITAL_MRF_MAX_OUTPUT_BYTES",
        "HLTHPRT_HOSPITAL_MRF_MAX_DECOMPRESSED_BYTES",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_RAW_BYTES",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_SCRATCH_BYTES",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_MEMORY_BYTES",
        "HLTHPRT_HOSPITAL_PRICE_DATABASE_GROWTH_BYTES",
        "HLTHPRT_HOSPITAL_PRICE_MIN_FREE_BYTES",
    ):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(RuntimeError, match="MAX_OUTPUT_BYTES"):
        orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 1, 1, 0)
    for env_name, env_value in {
        "HLTHPRT_HOSPITAL_MRF_MAX_BYTES": "100",
        "HLTHPRT_HOSPITAL_MRF_MAX_DECOMPRESSED_BYTES": "100",
        "HLTHPRT_HOSPITAL_MRF_MAX_OUTPUT_BYTES": "100",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_RAW_BYTES": "100",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_SCRATCH_BYTES": "400",
        "HLTHPRT_HOSPITAL_PRICE_ACTIVE_MEMORY_BYTES": str(
            2 * orchestrator._runtime.HOSPITAL_MRF_PARSER_BASE_MEMORY_BYTES + 200
        ),
        "HLTHPRT_HOSPITAL_PRICE_DATABASE_GROWTH_BYTES": "100",
        "HLTHPRT_HOSPITAL_PRICE_MIN_FREE_BYTES": "1",
    }.items():
        monkeypatch.setenv(env_name, env_value)
    monkeypatch.setattr(
        orchestrator._runtime.shutil,
        "disk_usage",
        lambda _path: SimpleNamespace(free=200),
    )
    monkeypatch.delenv("HLTHPRT_HOSPITAL_PRICE_DATABASE_GROWTH_BYTES", raising=False)
    with pytest.raises(RuntimeError, match="DATABASE_GROWTH_BYTES"):
        orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 1, 1, 0)
    monkeypatch.setenv("HLTHPRT_HOSPITAL_PRICE_DATABASE_GROWTH_BYTES", "100")
    limits = orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 1, 1, 0)
    assert limits[:4] == (1, 1, 1, 0)
    assert limits[-1] == 101
    monkeypatch.setattr(orchestrator._runtime.shutil, "disk_usage", lambda _: SimpleNamespace(free=100))
    with pytest.raises(RuntimeError, match="storage capacity is insufficient"):
        orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 1, 1, 0)


@pytest.mark.parametrize(
    ("free", "expected"),
    [
        (1640, (2, 2, 2, 2, 1640)),
        (1260, (2, 2, 2, 2, 1260)),
        (760, (2, 1, 2, 1, 740)),
        (640, (1, 1, 1, 1, 640)),
        (639, (2, 1, 2, 0, 220)),
        (120, (1, 1, 1, 0, 120)),
    ],
)
def test_capacity_scales_whole_lanes(tmp_path, monkeypatch, free, expected):
    orchestrator = _orchestrator_module()
    _configure_resource_budgets(orchestrator, monkeypatch)
    monkeypatch.setattr(orchestrator._runtime.shutil, "disk_usage", lambda _: SimpleNamespace(free=free))
    limits = orchestrator._runtime.resource_limits(_ArtifactStore(tmp_path), 8, 5, 0)
    assert (*limits[:4], limits[-1]) == expected


def _probe_worker_plan(root, free):
    runtime = _orchestrator_module()._runtime

    async def probe():
        async with asyncio.timeout(0.25):
            async with runtime.worker_resource_limits(_ArtifactStore(root), 0) as limits:
                return limits[:4]

    with patch.object(runtime.shutil, "disk_usage", return_value=SimpleNamespace(free=free)):
        try:
            return asyncio.run(probe())
        except TimeoutError:
            return None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held_free", "next_free", "overlap"),
    [
        (1640, 1640, True),
        (1640, 760, False),
        (760, 1640, False),
        (760, 760, False),
    ],
)
async def test_worker_plans_interlock_across_processes(
    tmp_path,
    monkeypatch,
    held_free,
    next_free,
    overlap,
):
    orchestrator = _orchestrator_module()
    _configure_resource_budgets(orchestrator, monkeypatch)
    runtime = orchestrator._runtime
    monkeypatch.setattr(runtime.shutil, "disk_usage", lambda _: SimpleNamespace(free=held_free))
    expected = (2, 2, 2, 2) if next_free == 1640 else (2, 1, 2, 1)
    with ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context("spawn")) as workers:
        async with runtime.worker_resource_limits(_ArtifactStore(tmp_path), 0):
            held = workers.submit(_probe_worker_plan, tmp_path, next_free).result(timeout=30)
            assert held == (expected if overlap else None)
        assert workers.submit(_probe_worker_plan, tmp_path, next_free).result(timeout=30) == expected


@pytest.mark.asyncio
async def test_constrained_run_reuses_known_content_and_retries_new_source(tmp_path, monkeypatch):
    """Report partial reuse and stage the missing content on a fresh admission."""
    worker = _orchestrator_module()
    _configure_resource_budgets(worker, monkeypatch)
    store = _ArtifactStore(tmp_path)
    hospitals = tuple({"hospital_id": key, "cms_hpt_url": "https://example.org/locator"} for key in ("known", "new"))
    attempts_by_url = {}
    for hospital in hospitals:
        key = hospital["hospital_id"]
        url = f"https://example.org/{key}"
        attempts_by_url[url] = [Attempt(key, key, key, url, 0)]
    known_digest = hashlib.sha256(b"known").hexdigest()
    free = 121

    def disk_usage(_root):
        written = sum(path.stat().st_size for path in tmp_path.rglob("*.data"))
        return SimpleNamespace(free=free - written)

    async def download(job, source_store, _max_bytes):
        url, attempts = job
        payload = attempts[0].hospital_id.encode()
        path = Path(source_store.root) / "raw" / "source.data"
        path.parent.mkdir()
        path.write_bytes(payload)
        raw = SimpleNamespace(raw_sha256=hashlib.sha256(payload).hexdigest(), byte_count=len(payload), raw_path=path)
        return DownloadedSource(url, raw, tuple(attempts))

    async def parse(_source, output, *_args):
        (output / "projection.data").write_bytes(b"0123456789")
        return SimpleNamespace(artifacts=(SimpleNamespace(bytes=10),))

    failed, staged = AsyncMock(return_value=1), AsyncMock()
    published = AsyncMock(side_effect=lambda _, digest, attempt: (0, 0, 1) if digest == known_digest else (1, 0, 0))
    monkeypatch.setattr(worker._runtime, "MAX_HOSPITAL_HPT_LOCATOR_BYTES", 1)
    monkeypatch.setattr(worker._runtime.shutil, "disk_usage", disk_usage)
    monkeypatch.setattr(worker, "_resolve_attempts", AsyncMock(return_value=(attempts_by_url, 0, 0)))
    for name, operation in (
        ("download_source", download),
        ("has_existing_version", AsyncMock(side_effect=lambda _, digest, size: (digest, size) == (known_digest, 5))),
        ("run_native_parser", parse),
        ("stage_content", staged),
        ("publish_existing", published),
        ("_fail_attempts", failed),
    ):
        monkeypatch.setattr(worker, name, operation)

    context_by_name = {}
    with pytest.raises(RuntimeError, match="did not complete every selected hospital"):
        await worker._run_import(context_by_name, {}, hospitals, store, [], "owner", 30)
    first = context_by_name["context"]["hospital_price_metrics"]
    assert (first["unchanged"], first["published"], first["failed"]) == (1, 0, 1)
    assert "retry when space is available" in failed.await_args.args[2]
    staged.assert_not_awaited()

    free = 641
    retry = await worker._run_import({}, {}, hospitals, store, [], "owner", 30)
    assert (retry["unchanged"], retry["published"], retry["failed"]) == (1, 1, 0)
    staged.assert_awaited_once()
    failed.assert_awaited_once()
    assert not list(tmp_path.rglob("*.data"))


@pytest.mark.asyncio
async def test_staggered_downloads_share_exact_space_with_an_incomplete_peer(tmp_path, monkeypatch):
    """Wait for a partial download and consume its credit before the file is unlinked."""
    worker = _orchestrator_module()
    _configure_resource_budgets(worker, monkeypatch)
    first_download, checked_partial, second_download = asyncio.Event(), asyncio.Event(), asyncio.Event()
    store = _ArtifactStore(tmp_path)
    attempts_by_url = {
        url: [Attempt(url, url, url, url, 0)] for url in ("https://example.org/a", "https://example.org/b")
    }

    def disk_usage(_root):
        written = sum(path.stat().st_size for path in tmp_path.rglob("*.data"))
        if written and first_download.is_set():
            checked_partial.set()
        return SimpleNamespace(free=220 - written)

    async def download(job, source_store, _max_bytes):
        url, attempts = job
        payload = url.encode()
        path = Path(source_store.root) / "raw" / "source.data"
        path.parent.mkdir()
        path.write_bytes(payload)
        if first_download.is_set():
            second_download.set()
        else:
            first_download.set()
            await asyncio.wait_for(checked_partial.wait(), timeout=5)
        raw = SimpleNamespace(raw_sha256=hashlib.sha256(payload).hexdigest(), byte_count=len(payload), raw_path=path)
        return DownloadedSource(url, raw, tuple(attempts))

    async def has_existing_version(*_args):
        await asyncio.wait_for(second_download.wait(), timeout=5)
        return True

    monkeypatch.setattr(worker._runtime.shutil, "disk_usage", disk_usage)
    monkeypatch.setattr(worker, "download_source", download)
    monkeypatch.setattr(worker, "has_existing_version", has_existing_version)
    monkeypatch.setattr(worker, "publish_existing", AsyncMock(return_value=(0, 0, 1)))
    async with worker._resource_limits(store, 0) as limits:
        assert limits[:4] == (2, 1, 2, 0)
        metrics = await worker._stream_sources(
            {},
            {},
            store,
            attempts_by_url,
            limits[:4],
            (None, 0, 2),
            ("owner", *limits[4:]),
        )
    assert (metrics["unchanged"], metrics["failed"]) == (2, 0)
    assert not list(tmp_path.rglob("*.data"))


def _hold_shared_download(root, messages):
    runtime = _orchestrator_module()._runtime
    store = _ArtifactStore(root)
    artifact = root / "peer.data"

    async def hold():
        async with runtime.worker_resource_limits(store, 0) as limits:
            messages.send("admitted")
            assert messages.recv() == "write"
            with runtime.artifact_cleanup() as resources:
                async with runtime.disk_write(store, limits[-1], runtime.require_disk_capacity):
                    artifact.write_bytes(b"0123456789")
                    messages.send("partial")
                    assert messages.recv() == "complete"
                    resources.enter_context(runtime.account_artifact(artifact, artifact.stat().st_size))
                messages.send("credited")
                messages.recv()

    with patch.object(runtime.shutil, "disk_usage", return_value=SimpleNamespace(free=1640)):
        asyncio.run(hold())


@pytest.mark.asyncio
async def test_shared_workers_wait_for_partial_and_ignore_crashed_owner_credits(tmp_path, monkeypatch):
    """Reuse only a live peer's footprint and reject its abandoned bytes after a crash."""
    worker = _orchestrator_module()
    _configure_resource_budgets(worker, monkeypatch)
    runtime = worker._runtime
    store = _ArtifactStore(tmp_path)
    artifact = tmp_path / "peer.data"
    checked_partial = asyncio.Event()

    def disk_usage(_path):
        if artifact.exists():
            checked_partial.set()
            return SimpleNamespace(free=1640 - artifact.stat().st_size)
        return SimpleNamespace(free=1640)

    async def write():
        async with runtime.disk_write(store, 1640, runtime.require_disk_capacity):
            return "admitted"

    monkeypatch.setattr(runtime.shutil, "disk_usage", disk_usage)
    processes = multiprocessing.get_context("spawn")
    local, remote = processes.Pipe()
    peer = processes.Process(target=_hold_shared_download, args=(tmp_path, remote))
    async with runtime.worker_resource_limits(store, 0), asyncio.timeout(30):
        peer.start()
        remote.close()
        try:
            assert local.poll(20) and local.recv() == "admitted"
            local.send("write")
            assert local.poll(5) and local.recv() == "partial"
            waiting = asyncio.create_task(write())
            await asyncio.wait_for(checked_partial.wait(), timeout=5)
            assert not waiting.done()
            local.send("complete")
            assert local.poll(5) and local.recv() == "credited"
            assert await asyncio.wait_for(waiting, timeout=5) == "admitted"
        finally:
            peer.kill()
            peer.join(timeout=5)
            local.close()
        assert peer.exitcode is not None
        with pytest.raises(runtime.DiskCapacityError, match="storage capacity is insufficient"):
            await write()
        artifact.unlink()
        assert await write() == "admitted"
    assert not list((tmp_path / ".hospital-price-activity").glob("*.run"))


def test_failed_shared_record_write_revokes_credit_before_cleanup(tmp_path):
    from process.hospital_price_disk import SharedDiskActivity

    with SharedDiskActivity.open(tmp_path) as state:
        state.update(10, 1)
        with patch.object(state.record, "write", return_value=1):
            with pytest.raises(OSError, match="accounting write was incomplete"):
                state.update(0, 0)
        assert state.record.closed
        with state.snapshot() as totals:
            assert totals == (0, 0)
