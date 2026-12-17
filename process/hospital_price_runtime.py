# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared resource and cancellation guards for hospital-price imports."""

from __future__ import annotations

import asyncio
import fcntl
import itertools
import os
import shutil
from contextlib import ExitStack, asynccontextmanager, contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Sequence

from process.control_cancel import raise_if_cancelled
from process.formulary_fhir.async_safety import drain_operation
from process.hospital_price_acquisition import (
    MAX_HOSPITAL_HPT_LOCATOR_BYTES,
    PTG2_DEFAULT_MAX_BYTES,
    positive_env,
)
from process.hospital_price_disk import SharedDiskActivity
from process.hospital_price_native import HOSPITAL_MRF_MAX_DECOMPRESSED_BYTES_ENV
from process.hospital_price_store import renew_attempt_leases
from process.live_progress import enqueue_live_progress
from process.ptg_parts.artifacts import PTG2ArtifactStore

HOSPITAL_MRF_SELECTOR_KEY_MEMORY_BYTES = 256 * 1024**2
HOSPITAL_MRF_PARSER_BASE_MEMORY_BYTES = 256 * 1024**2
DEFAULT_FETCH_CONCURRENCY = 8
DEFAULT_LOAD_CONCURRENCY = 2
DEFAULT_LOCATOR_CONCURRENCY = 16
MAX_LOCATOR_CONCURRENCY = 32
HOSPITAL_PRICE_LOCATOR_CONCURRENCY_ENV = "HLTHPRT_HOSPITAL_PRICE_LOCATOR_CONCURRENCY"
HOSPITAL_PRICE_ARTIFACT_DIR_ENV = "HLTHPRT_HOSPITAL_PRICE_ARTIFACT_DIR"
_SLOT_SCAN_STARTS = itertools.count()
type ResourceLimits = tuple[int, int, int, int, int, int, int, int]


def hospital_price_artifact_store() -> PTG2ArtifactStore:
    """Open the dedicated shared hospital-price artifact volume."""

    raw_root = os.getenv(HOSPITAL_PRICE_ARTIFACT_DIR_ENV, "").strip()
    root = Path(raw_root)
    if not raw_root or not root.is_absolute():
        raise RuntimeError(f"{HOSPITAL_PRICE_ARTIFACT_DIR_ENV} must be an absolute path")
    return PTG2ArtifactStore(root)


def strict_positive_env(name: str, default: int | None = None) -> int:
    """Read one required positive integer environment value."""

    raw_value = os.getenv(name)
    if raw_value is None and default is not None:
        return default
    try:
        value = int(raw_value or "")
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a positive integer") from exc
    if value < 1:
        raise RuntimeError(f"{name} must be a positive integer")
    return value


def _disk_plan(
    available: int,
    minimum_free: int,
    max_raw: int,
    load_bytes: int,
    fetches: int,
    loads: int,
) -> tuple[int, int, int]:
    """Fit whole bounded operations, leaving room for at least one source."""
    spendable = available - minimum_free
    if spendable < max_raw:
        raise DiskCapacityError("hospital price artifact storage capacity is insufficient")
    loads = min(loads, fetches, spendable // (max_raw + load_bytes))
    fetches = min(fetches, (spendable - loads * load_bytes) // max_raw)
    return fetches, loads, minimum_free + fetches * max_raw + loads * load_bytes


def _resource_plan(
    store: PTG2ArtifactStore,
    requested_fetches: int,
    requested_loads: int,
    locator_count: int,
) -> tuple[bool, ResourceLimits]:
    """Determine whether the configured shared pool or a smaller pool fits."""

    max_raw = strict_positive_env("HLTHPRT_HOSPITAL_MRF_MAX_BYTES", PTG2_DEFAULT_MAX_BYTES)
    max_output = strict_positive_env("HLTHPRT_HOSPITAL_MRF_MAX_OUTPUT_BYTES")
    max_decompressed = strict_positive_env(HOSPITAL_MRF_MAX_DECOMPRESSED_BYTES_ENV)
    active_raw = strict_positive_env("HLTHPRT_HOSPITAL_PRICE_ACTIVE_RAW_BYTES")
    active_scratch = strict_positive_env("HLTHPRT_HOSPITAL_PRICE_ACTIVE_SCRATCH_BYTES")
    active_memory = strict_positive_env("HLTHPRT_HOSPITAL_PRICE_ACTIVE_MEMORY_BYTES")
    database_growth = strict_positive_env("HLTHPRT_HOSPITAL_PRICE_DATABASE_GROWTH_BYTES")
    minimum_free = strict_positive_env("HLTHPRT_HOSPITAL_PRICE_MIN_FREE_BYTES")
    fetch_slots = active_raw // max_raw
    # Retained output and selector sort scratch are each bounded by max_output.
    packed_peak = 2 * max_output
    parser_memory = HOSPITAL_MRF_PARSER_BASE_MEMORY_BYTES + min(max_output, HOSPITAL_MRF_SELECTOR_KEY_MEMORY_BYTES)
    load_slots = min(active_scratch // packed_peak, active_memory // parser_memory)
    fetches = min(requested_fetches, fetch_slots)
    loads = min(requested_loads, load_slots)
    if fetches < 1 or loads < 1:
        raise RuntimeError("hospital price byte and memory budgets cannot admit one source")
    available = shutil.disk_usage(store.root).free - locator_count * MAX_HOSPITAL_HPT_LOCATOR_BYTES
    operating_free = active_raw + active_scratch + (packed_peak + database_growth) * load_slots + minimum_free
    can_share_pool = available >= operating_free
    if not can_share_pool:
        # Keep both scratch reserves and the complete database growth allowance per loader.
        fetch_slots, load_slots, operating_free = _disk_plan(
            available,
            minimum_free,
            max_raw,
            2 * packed_peak + database_growth,
            fetches,
            loads,
        )
        fetches = fetch_slots
        # A consumer still verifies existing digests and acknowledges each raw download.
        loads = max(1, load_slots)
    return can_share_pool, (
        fetches,
        loads,
        fetch_slots,
        load_slots,
        max_raw,
        max_decompressed,
        max_output,
        operating_free,
    )


def resource_limits(
    store: PTG2ArtifactStore,
    requested_fetches: int,
    requested_loads: int,
    locator_count: int,
) -> ResourceLimits:
    """Inspect one admission plan without reserving the volume."""
    return _resource_plan(store, requested_fetches, requested_loads, locator_count)[1]


def _configured_plan(store: PTG2ArtifactStore, locator_count: int) -> tuple[bool, ResourceLimits]:
    return _resource_plan(
        store,
        positive_env("HLTHPRT_HOSPITAL_PRICE_FETCH_CONCURRENCY", DEFAULT_FETCH_CONCURRENCY),
        positive_env("HLTHPRT_HOSPITAL_PRICE_LOAD_CONCURRENCY", DEFAULT_LOAD_CONCURRENCY),
        locator_count,
    )


def configured_resource_limits(store: PTG2ArtifactStore, locator_count: int) -> ResourceLimits:
    """Preflight a hospital request using this volume's current free space."""
    return _configured_plan(store, locator_count)[1]


class DiskCapacityError(RuntimeError):
    """The current hospital operation cannot fit its remaining disk budget."""


class _DiskActivity:
    """Track finished artifacts and ongoing writes within one hospital run."""

    def __init__(self, shared: SharedDiskActivity | None) -> None:
        self.shared = shared
        self.bytes_by_artifact: dict[int, int] = {}
        self.writers = 0
        self.changed = asyncio.Event()

    def notify(self) -> None:
        """Wake waiters so they recheck the measured volume and outstanding writes."""
        if self.shared is not None:
            self.shared.update(sum(self.bytes_by_artifact.values()), self.writers)
        self.changed.set()
        self.changed = asyncio.Event()


_disk_activity: ContextVar[_DiskActivity | None] = ContextVar("hospital_disk_activity", default=None)


@contextmanager
def account_artifact(artifact: Any, byte_count: int):
    """Credit immutable bytes only while this run retains the artifact."""
    activity = _disk_activity.get()
    if activity is not None:
        activity.bytes_by_artifact[id(artifact)] = byte_count
        activity.notify()
    try:
        yield
    finally:
        release_artifact(artifact)


def release_artifact(artifact: Any) -> None:
    """Retire the credit before the artifact can be unlinked."""
    activity = _disk_activity.get()
    if activity is not None and activity.bytes_by_artifact.pop(id(artifact), None) is not None:
        activity.notify()


@contextmanager
def updating_disk():
    """Signal when a bounded write or cleanup finishes changing the volume."""
    activity = _disk_activity.get()
    if activity is not None:
        activity.writers += 1
        activity.notify()
    try:
        yield
    finally:
        if activity is not None:
            activity.writers -= 1
            activity.notify()


@contextmanager
def artifact_cleanup():
    """Track cleanup until all credits are retired and the files have been removed."""
    with ExitStack() as resources:
        try:
            yield resources
        finally:
            with updating_disk():
                resources.close()


@asynccontextmanager
async def disk_write(
    store: PTG2ArtifactStore,
    required_free: int,
    check_capacity: Callable[[PTG2ArtifactStore, int], None],
):
    """Wait for a peer's partial write to finish without giving credit for database growth."""
    activity = _disk_activity.get()
    if activity is None:
        check_capacity(store, required_free)
    else:
        await _wait_for_disk(store, required_free, check_capacity, activity)
    with updating_disk():
        yield


async def _wait_for_disk(store, required_free, check_capacity, activity: _DiskActivity) -> None:
    while True:
        shared = activity.shared
        snapshot = (
            shared.snapshot() if shared else nullcontext((sum(activity.bytes_by_artifact.values()), activity.writers))
        )
        with snapshot as (credited, writers):
            try:
                check_capacity(store, required_free - credited)
                return
            except DiskCapacityError:
                if not writers:
                    raise
        if shared:
            await asyncio.sleep(0.1)
        else:
            await activity.changed.wait()


@asynccontextmanager
async def worker_resource_limits(store: PTG2ArtifactStore, locator_count: int) -> AsyncIterator[ResourceLimits]:
    """Isolate a constrained pool from other hospital pools until its work drains."""
    with (
        (store.root / ".hospital-price-capacity.lock").open("a+b") as gate,
        SharedDiskActivity.open(store.root) as peers,
    ):
        operation = fcntl.LOCK_SH
        while True:
            try:
                fcntl.flock(gate, operation | fcntl.LOCK_NB)
            except BlockingIOError:
                await asyncio.sleep(0.1)
                continue
            can_share_pool, limits = _configured_plan(store, locator_count)
            needed = fcntl.LOCK_SH if can_share_pool else fcntl.LOCK_EX
            if operation == needed:
                break
            fcntl.flock(gate, fcntl.LOCK_UN)
            operation = needed
        with _disk_activity.set(_DiskActivity(peers if can_share_pool else None)):
            yield limits


def require_disk_capacity(store: PTG2ArtifactStore, required_free: int) -> None:
    """Reject work unless the artifact volume has the required free bytes."""

    if shutil.disk_usage(store.root).free < required_free:
        raise DiskCapacityError("hospital price artifact storage capacity is insufficient")


async def _try_acquire_slot(lock: Any) -> Any:
    acquire_task = asyncio.create_task(asyncio.to_thread(lock.try_acquire))
    try:
        return await asyncio.shield(acquire_task)
    except BaseException:
        while not acquire_task.done():
            try:
                await asyncio.shield(acquire_task)
            except asyncio.CancelledError:
                continue
        if acquire_task.result() is not None:
            lock.release()
        raise


def configured_locator_concurrency() -> int:
    """Return the bounded concurrency for lightweight cms-hpt.txt locator fetches."""

    requested = positive_env(
        HOSPITAL_PRICE_LOCATOR_CONCURRENCY_ENV,
        DEFAULT_LOCATOR_CONCURRENCY,
    )
    return min(requested, MAX_LOCATOR_CONCURRENCY)


def uncompressed_raw_limit(max_raw: int, max_decompressed: int, fetch_slots: int) -> int | None:
    """Return the larger uncompressed-only raw cap supported by all fetch slots, if any."""

    slot_budget = max_raw * max(fetch_slots, 1)
    candidate = min(max_decompressed, slot_budget)
    return candidate if candidate > max_raw else None


@asynccontextmanager
async def hospital_exclusive_resource_slots(
    store: PTG2ArtifactStore,
    resource: str,
    slot_count: int,
):
    """Hold every crash-releasing cross-process resource slot in deterministic order."""

    if resource not in {"fetch", "load", "locator"} or slot_count < 1:
        raise ValueError("hospital resource slot is invalid")
    locks = tuple(store.named_lock("hospital-price", f"{resource}-slot-{index:03d}") for index in range(slot_count))
    acquired_locks: list[Any] = []
    try:
        for lock in locks:
            while await _try_acquire_slot(lock) is None:
                await asyncio.sleep(0.1)
            acquired_locks.append(lock)
        yield
    finally:
        for lock in reversed(acquired_locks):
            lock.release()


@asynccontextmanager
async def hospital_resource_slot(store: PTG2ArtifactStore, resource: str, slot_count: int):
    """Hold one crash-releasing cross-process resource slot."""

    if resource not in {"fetch", "load", "locator"} or slot_count < 1:
        raise ValueError("hospital resource slot is invalid")
    locks = tuple(store.named_lock("hospital-price", f"{resource}-slot-{index:03d}") for index in range(slot_count))
    scan_start = next(_SLOT_SCAN_STARTS) % slot_count
    while True:
        for offset in range(slot_count):
            lock = locks[(scan_start + offset) % slot_count]
            if await _try_acquire_slot(lock) is None:
                continue
            try:
                yield
            finally:
                lock.release()
            return
        scan_start = (scan_start + 1) % slot_count
        await asyncio.sleep(0.1)


@asynccontextmanager
async def hospital_digest_lock(store: PTG2ArtifactStore, digest: str):
    """Serialize one immutable content projection across worker processes."""

    lock = store.named_lock("hospital-price", f"digest-{digest}")
    while await _try_acquire_slot(lock) is None:
        await asyncio.sleep(0.1)
    try:
        yield
    finally:
        lock.release()


async def bounded(items: Sequence[Any], concurrency: int, operation: Any) -> list[Any]:
    """Run operations concurrently and drain every task after failure."""

    semaphore = asyncio.Semaphore(concurrency)

    async def _run_one(item: Any) -> Any:
        """Run one operation while holding a bounded slot."""
        async with semaphore:
            return await operation(item)

    operation_tasks = [asyncio.create_task(_run_one(item)) for item in items]

    async def _join() -> list[Any]:
        return list(await asyncio.gather(*operation_tasks))

    join_task = asyncio.create_task(_join())
    try:
        return await asyncio.shield(join_task)
    except BaseException:
        await cancel_and_drain(
            operation_tasks,
            wait_for=(join_task,),
            preserve_cancellation=False,
        )
        raise


async def cancel_and_drain(
    tasks: Sequence[asyncio.Task[Any]],
    *,
    wait_for: Sequence[asyncio.Task[Any]] = (),
    preserve_cancellation: bool,
) -> None:
    """Cancel owned tasks and finish their cleanup through repeated cancellation."""

    for owned_task in tasks:
        if not owned_task.done() and owned_task.cancelling() == 0:
            owned_task.cancel()

    async def _join() -> None:
        await asyncio.gather(*tasks, *wait_for, return_exceptions=True)

    await drain_operation(_join(), preserve_cancellation=preserve_cancellation)


async def guard_cancellation(
    ctx: dict[str, Any],
    task: dict[str, Any],
    operation: Any,
    attempts: list[Any],
    lease_owner: str,
    lease_seconds: int,
    heartbeat_seconds: int,
) -> Any:
    """Monitor cancellation and renew durable attempt leases during work."""

    operation_task = asyncio.ensure_future(operation)

    async def _monitor() -> None:
        loop = asyncio.get_running_loop()
        next_heartbeat = loop.time() + heartbeat_seconds
        while True:
            await asyncio.sleep(positive_env("HLTHPRT_HOSPITAL_PRICE_CANCEL_POLL_SECONDS", 2))
            await raise_if_cancelled(ctx, task)
            if loop.time() >= next_heartbeat:
                await renew_attempt_leases(
                    attempts,
                    lease_owner=lease_owner,
                    lease_seconds=lease_seconds,
                )
                next_heartbeat = loop.time() + heartbeat_seconds

    monitor_task = asyncio.create_task(_monitor())
    try:
        completed, _pending = await asyncio.wait(
            {operation_task, monitor_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if operation_task in completed:
            return await operation_task
        return await monitor_task
    finally:
        await cancel_and_drain((operation_task, monitor_task), preserve_cancellation=True)


def progress(run_id: str | None, phase: str, done: int, total: int, message: str) -> None:
    """Publish one hospital-price progress update."""

    enqueue_live_progress(
        run_id=run_id,
        importer="hospital-prices",
        status="running",
        phase=phase,
        unit="hospital",
        done=done,
        total=total,
        pct=(100 * done / total if total else 100),
        message=message,
    )


def locator_groups(
    hospitals: Sequence[dict[str, str]],
) -> tuple[tuple[str, tuple[dict[str, str], ...]], ...]:
    """Group hospitals by locator while preserving registry order."""

    hospitals_by_locator: dict[str, list[dict[str, str]]] = {}
    for hospital in hospitals:
        hospitals_by_locator.setdefault(hospital["cms_hpt_url"], []).append(hospital)
    return tuple((url, tuple(hospital_rows)) for url, hospital_rows in hospitals_by_locator.items())
