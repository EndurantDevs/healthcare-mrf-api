# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MRF file HEAD probing, host interleaving, and observation persistence."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import aiohttp
from sqlalchemy import func, or_, select, update

from db.models import MRFFile, MRFPayer, MRFUrlObservation, db
from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.models import (
    DEFAULT_CONCURRENCY,
    USER_AGENT,
    WRITE_BATCH_SIZE,
    _canonical_or_none,
    _id,
)
from process.ext.utils import push_objects
from process.live_progress import enqueue_live_progress


def _file_probe_target_host(target: dict[str, Any]) -> str:
    return (urlsplit(str(target.get("url") or "")).netloc or "unknown").lower()


def _interleave_file_probe_targets_by_host(
    targets: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    by_host: dict[str, list[dict[str, Any]]] = {}
    for target in targets:
        by_host.setdefault(_file_probe_target_host(target), []).append(target)
    ordered_hosts = sorted(by_host, key=lambda host: (-len(by_host[host]), host))
    interleaved_targets: list[dict[str, Any]] = []
    while ordered_hosts:
        next_hosts = []
        for host in ordered_hosts:
            bucket = by_host[host]
            if bucket:
                interleaved_targets.append(bucket.pop(0))
            if bucket:
                next_hosts.append(host)
        ordered_hosts = next_hosts
    return interleaved_targets


async def _load_file_probe_targets(
    file_types: tuple[str, ...],
    limit: int | None,
    *,
    entity_types: tuple[str, ...] = (),
    payer_query: str | None = None,
) -> list[dict[str, Any]]:
    stmt = (
        select(
            MRFFile.mrf_file_id,
            MRFFile.url,
            MRFFile.file_type,
            MRFFile.payer_id,
            MRFPayer.canonical_name,
            MRFPayer.entity_type,
        )
        .select_from(MRFFile)
        .join(MRFPayer, MRFFile.payer_id == MRFPayer.payer_id, isouter=True)
        .where(MRFFile.file_type.in_(list(file_types)))
        .where(MRFFile.url.is_not(None))
        .where(or_(MRFFile.url.like("http://%"), MRFFile.url.like("https://%")))
        .order_by(MRFFile.last_seen_at.desc(), MRFFile.mrf_file_id.asc())
    )
    if entity_types:
        entity_value = func.lower(func.coalesce(MRFPayer.entity_type, ""))
        stmt = stmt.where(or_(*[entity_value.like(f"%{entity_type}%") for entity_type in entity_types]))
    if payer_query:
        payer_value = func.lower(func.coalesce(MRFPayer.canonical_name, ""))
        stmt = stmt.where(payer_value.like(f"%{payer_query.lower()}%"))
    active_db: Any = discovery_override("db", db)
    file_rows = await active_db.all(stmt)
    probe_targets = [
        {
            "mrf_file_id": file_row[0],
            "url": file_row[1],
            "file_type": file_row[2],
            "payer_id": file_row[3],
            "payer_name": file_row[4],
            "entity_type": file_row[5],
        }
        for file_row in file_rows
    ]
    interleave_targets = discovery_override(
        "_interleave_file_probe_targets_by_host", _interleave_file_probe_targets_by_host
    )
    probe_targets = interleave_targets(probe_targets)
    return probe_targets[: max(1, int(limit))] if limit else probe_targets


def _file_probe_observation(probe_target: dict[str, Any], head: dict[str, Any], run_id: str | None) -> dict[str, Any]:
    checked_at = head["checked_at"]
    return {
        "observation_id": _id(
            "mrfurlobs",
            {
                "file_id": probe_target["mrf_file_id"],
                "url": probe_target["url"],
                "body_file_head": checked_at.isoformat(),
            },
        ),
        "source_id": None,
        "url": str(probe_target["url"]),
        "canonical_url": discovery_override("_canonical_or_none", _canonical_or_none)(str(probe_target["url"])),
        "url_type": "body_file_head",
        "status": str(head.get("status") or "unknown"),
        "http_status": head.get("http_status"),
        "etag": head.get("etag"),
        "last_modified": head.get("last_modified"),
        "content_length": head.get("content_length"),
        "content_type": head.get("content_type"),
        "final_url": head.get("final_url"),
        "checked_at": checked_at,
        "error": head.get("error"),
        "metadata_json": {
            "run_id": run_id,
            "mrf_file_id": probe_target["mrf_file_id"],
            "file_type": probe_target.get("file_type"),
            "payer_id": probe_target.get("payer_id"),
            "payer_name": probe_target.get("payer_name"),
            "entity_type": probe_target.get("entity_type"),
        },
    }


def _file_probe_update_values(target: dict[str, Any], head: dict[str, Any]) -> dict[str, Any]:
    if str(head.get("status") or "") != "ok":
        return {}
    update_values_by_field: dict[str, Any] = {}
    if head.get("content_length") is not None:
        update_values_by_field["size_bytes"] = head.get("content_length")
    if head.get("etag") is not None:
        update_values_by_field["etag"] = head.get("etag")
    if head.get("last_modified") is not None:
        update_values_by_field["last_modified"] = head.get("last_modified")
    return (
        {
            "mrf_file_id": target["mrf_file_id"],
            **update_values_by_field,
        }
        if update_values_by_field
        else {}
    )


async def _update_mrf_file_probe_metadata(updates: list[dict[str, Any]]) -> None:
    if not updates:
        return
    active_db: Any = discovery_override("db", db)
    async with active_db.session() as session:
        for update_row in updates:
            file_id = update_row.get("mrf_file_id")
            update_values_by_field = {
                field_name: field_value for field_name, field_value in update_row.items() if field_name != "mrf_file_id"
            }
            if not file_id or not update_values_by_field:
                continue
            await session.execute(
                update(MRFFile).where(MRFFile.mrf_file_id == file_id).values(**update_values_by_field)
            )


@dataclass(frozen=True)
class _FileProbeExecutionContext:
    """Share queues, limits, and reporting identity across probe tasks."""

    target_queue: asyncio.Queue[dict[str, Any] | None]
    result_queue: asyncio.Queue[tuple[dict[str, Any], dict[str, Any]] | None]
    worker_count: int
    run_id: str | None
    progress_run_id: str | None
    total: int


async def _file_probe_worker(
    execution_context: _FileProbeExecutionContext,
    session: aiohttp.ClientSession,
) -> None:
    """Consume file-probe targets and enqueue response heads."""
    head_url = discovery_attr("_head_url")
    while True:
        probe_target = await execution_context.target_queue.get()
        try:
            if probe_target is None:
                await execution_context.result_queue.put(None)
                return
            head = await head_url(str(probe_target["url"]), session=session)
            await execution_context.result_queue.put((probe_target, head))
        finally:
            execution_context.target_queue.task_done()


async def _flush_file_probe_rows(
    observation_rows: list[dict[str, Any]],
    update_rows: list[dict[str, Any]],
    *,
    force: bool = False,
) -> None:
    """Persist full probe batches, or all remaining rows when forced."""
    write_batch_size = discovery_override("WRITE_BATCH_SIZE", WRITE_BATCH_SIZE)
    active_push_objects = discovery_override("push_objects", push_objects)
    update_metadata = discovery_override("_update_mrf_file_probe_metadata", _update_mrf_file_probe_metadata)
    if observation_rows and (force or len(observation_rows) >= write_batch_size):
        await active_push_objects(
            observation_rows,
            MRFUrlObservation,
            rewrite=True,
            use_copy=False,
        )
        observation_rows.clear()
    if update_rows and (force or len(update_rows) >= write_batch_size):
        await update_metadata(update_rows)
        update_rows.clear()


async def _file_probe_writer(
    execution_context: _FileProbeExecutionContext,
) -> tuple[list[dict[str, Any]], int]:
    """Persist file-probe observations and report completion counts."""
    emit_progress = discovery_override("enqueue_live_progress", enqueue_live_progress)
    flush_probe_rows = discovery_override("_flush_file_probe_rows", _flush_file_probe_rows)
    build_observation = discovery_override("_file_probe_observation", _file_probe_observation)
    build_update = discovery_override("_file_probe_update_values", _file_probe_update_values)
    done = 0
    ok_count = 0
    finished_workers = 0
    all_observations: list[dict[str, Any]] = []
    observation_rows: list[dict[str, Any]] = []
    update_rows: list[dict[str, Any]] = []
    while finished_workers < execution_context.worker_count:
        queue_result = await execution_context.result_queue.get()
        if queue_result is None:
            finished_workers += 1
            continue
        probe_target, head = queue_result
        done += 1
        if str(head.get("status") or "") == "ok":
            ok_count += 1
        observation = build_observation(probe_target, head, execution_context.run_id)
        all_observations.append(observation)
        observation_rows.append(observation)
        update_values = build_update(probe_target, head)
        if update_values:
            update_rows.append(update_values)
        await flush_probe_rows(observation_rows, update_rows)
        if execution_context.progress_run_id:
            emit_progress(
                run_id=execution_context.progress_run_id,
                importer="mrf-source-discovery",
                status="running",
                phase="probing MRF file headers",
                unit="files",
                done=done,
                total=execution_context.total,
                message=f"probed {done}/{execution_context.total} file headers",
                label=str(probe_target.get("url") or ""),
            )
    await flush_probe_rows(observation_rows, update_rows, force=True)
    return all_observations, ok_count


async def _probe_mrf_file_heads(
    *,
    file_types: tuple[str, ...],
    limit: int | None,
    entity_types: tuple[str, ...] = (),
    payer_query: str | None = None,
    run_id: str | None,
    progress_run_id: str | None = None,
    concurrency: int,
) -> tuple[list[dict[str, Any]], int]:
    """Probe MRF file URLs and persist their response observations."""
    load_targets = discovery_override("_load_file_probe_targets", _load_file_probe_targets)
    probe_targets = await load_targets(file_types, limit, entity_types=entity_types, payer_query=payer_query)
    if not probe_targets:
        return [], 0
    default_concurrency = discovery_override("DEFAULT_CONCURRENCY", DEFAULT_CONCURRENCY)
    worker_count = max(1, int(concurrency or default_concurrency))
    timeout = aiohttp.ClientTimeout(total=60, connect=10, sock_read=30)
    connector = discovery_attr("_tcp_connector")(limit=worker_count * 2)
    target_queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
    result_queue: asyncio.Queue[tuple[dict[str, Any], dict[str, Any]] | None] = asyncio.Queue(
        maxsize=max(worker_count * 4, 1)
    )
    for probe_target in probe_targets:
        target_queue.put_nowait(probe_target)
    for _ in range(worker_count):
        target_queue.put_nowait(None)
    execution_context = _FileProbeExecutionContext(
        target_queue=target_queue,
        result_queue=result_queue,
        worker_count=worker_count,
        run_id=run_id,
        progress_run_id=progress_run_id,
        total=len(probe_targets),
    )
    user_agent = discovery_override("USER_AGENT", USER_AGENT)
    probe_worker = discovery_override("_file_probe_worker", _file_probe_worker)
    probe_writer = discovery_override("_file_probe_writer", _file_probe_writer)

    async with aiohttp.ClientSession(
        headers={"User-Agent": user_agent},
        timeout=timeout,
        connector=connector,
        trust_env=False,
    ) as session:
        try:
            async with asyncio.TaskGroup() as tasks:
                for _ in range(worker_count):
                    tasks.create_task(probe_worker(execution_context, session))
                writer_task = tasks.create_task(probe_writer(execution_context))
                await target_queue.join()
        except BaseExceptionGroup as failure_group:
            if len(failure_group.exceptions) == 1:
                raise failure_group.exceptions[0] from None
            raise
        return writer_task.result()
