# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Database table setup, source retagging, URL observations, and bounded batch writes."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import aiohttp
from sqlalchemy import bindparam, update
from sqlalchemy.exc import SQLAlchemyError

from api.mrf_discovery_catalog_manifest import CATALOG_PAGING_MANIFEST_METADATA_KEY
from db.models import (
    MRFCrawlRun,
    MRFDiscoveryBatch,
    MRFDiscoverySourceCheckpoint,
    MRFFile,
    MRFPayer,
    MRFPayerScorecard,
    MRFPlan,
    MRFSource,
    MRFUrlObservation,
    db,
)
from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.http.session import _discovery_http_session, _head_url
from process.discovery.models import DEFAULT_CONCURRENCY, _canonical_or_none, _id, _utc_now
from process.discovery.storage.rows import _normalize_url_observation_rows
from process.ext.utils import push_objects
from process.live_progress import enqueue_live_progress

DISCOVERY_TABLES = (
    MRFPayer,
    MRFSource,
    MRFPlan,
    MRFFile,
    MRFCrawlRun,
    MRFDiscoveryBatch,
    MRFDiscoverySourceCheckpoint,
    MRFPayerScorecard,
    MRFUrlObservation,
)
WRITE_BATCH_BYTES = max(
    int(
        os.getenv(
            "HLTHPRT_MRF_DISCOVERY_WRITE_BATCH_BYTES",
            str(16 * 1024 * 1024),
        )
    ),
    1,
)


async def _ensure_catalog_tables() -> None:
    active_db: Any = discovery_override("db", db)
    for model in discovery_override("DISCOVERY_TABLES", DISCOVERY_TABLES):
        await active_db.create_table(model.__table__, checkfirst=True)


async def _retag_sources_for_discovery_run(source_rows: list[dict[str, Any]], discovery_run_id: str) -> None:
    """Expose a resumed frozen source set through the current catalog run."""
    updated_at = discovery_override("_utc_now", _utc_now)()
    retag_parameters: list[dict[str, Any]] = []
    for source_row in source_rows:
        source_metadata_by_key = dict(source_row.get("metadata_json") or {})
        source_metadata_by_key.pop(CATALOG_PAGING_MANIFEST_METADATA_KEY, None)
        source_metadata_by_key["discovery_run_id"] = discovery_run_id
        retag_parameters.append(
            {
                "retag_source_id": source_row["source_id"],
                "retag_metadata_json": source_metadata_by_key,
                "retag_updated_at": updated_at,
            }
        )
    if not retag_parameters:
        return
    retag_statement = (
        update(MRFSource.__table__)
        .where(MRFSource.source_id == bindparam("retag_source_id"))
        .values(
            metadata_json=bindparam("retag_metadata_json"),
            updated_at=bindparam("retag_updated_at"),
        )
    )
    active_db: Any = discovery_override("db", db)
    async with active_db.session() as session:
        await session.execute(retag_statement, retag_parameters)


async def _source_url_observation(
    source_row: dict[str, Any],
    url: Any,
    *,
    test_mode: bool,
    run_id: str | None,
    semaphore: asyncio.Semaphore,
    session: aiohttp.ClientSession,
) -> dict[str, Any]:
    """Check one source URL and return its normalized observation row."""
    async with semaphore:
        if test_mode:
            head_by_field: dict[str, Any] = {
                "status": "skipped_test_mode",
                "checked_at": discovery_override("_utc_now", _utc_now)(),
            }
        else:
            head_by_field = await discovery_override("_head_url", _head_url)(str(url), session=session)
    return {
        "observation_id": _id(
            "mrfurlobs",
            {
                "source_id": source_row["source_id"],
                "url": url,
                "checked_at": head_by_field["checked_at"].isoformat(),
            },
        ),
        "source_id": source_row["source_id"],
        "url": str(url),
        "canonical_url": discovery_override("_canonical_or_none", _canonical_or_none)(str(url)),
        "url_type": "index_or_landing",
        "status": str(head_by_field.get("status") or "unknown"),
        "http_status": head_by_field.get("http_status"),
        "etag": head_by_field.get("etag"),
        "last_modified": head_by_field.get("last_modified"),
        "content_length": head_by_field.get("content_length"),
        "content_type": head_by_field.get("content_type"),
        "final_url": head_by_field.get("final_url"),
        "checked_at": head_by_field["checked_at"],
        "error": head_by_field.get("error"),
        "metadata_json": {"run_id": run_id},
    }


async def _store_observations(
    source_rows: list[dict[str, Any]],
    *,
    test_mode: bool,
    run_id: str | None,
    progress_run_id: str | None = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    session: aiohttp.ClientSession | None = None,
) -> list[dict[str, Any]]:
    """Check source URLs and build normalized URL observations."""
    observations: list[dict[str, Any]] = []
    source_url_pairs = [
        (source_row, source_row.get("index_url") or source_row.get("human_url"))
        for source_row in source_rows
        if source_row.get("index_url") or source_row.get("human_url")
    ]
    total = len(source_url_pairs)
    worker_limit = max(1, int(concurrency or discovery_override("DEFAULT_CONCURRENCY", DEFAULT_CONCURRENCY)))
    semaphore = asyncio.Semaphore(worker_limit)
    timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=15)
    source_observation = discovery_override("_source_url_observation", _source_url_observation)

    async with discovery_override("_discovery_http_session", _discovery_http_session)(
        existing_session=session,
        timeout=timeout,
        connector_limit=worker_limit * 2,
    ) as active_session:
        tasks = [
            asyncio.create_task(
                source_observation(
                    source_row, url, test_mode=test_mode, run_id=run_id, semaphore=semaphore, session=active_session
                )
            )
            for source_row, url in source_url_pairs
        ]
        for done, task in enumerate(asyncio.as_completed(tasks), start=1):
            observation = await task
            observations.append(observation)
            if progress_run_id:
                discovery_override("enqueue_live_progress", enqueue_live_progress)(
                    run_id=progress_run_id,
                    importer="mrf-source-discovery",
                    status="running",
                    phase="checking source URLs",
                    unit="urls",
                    done=done,
                    total=total,
                    message=f"checked {done}/{total} URLs",
                    label=str(observation["url"]),
                )
    await discovery_override("push_objects", push_objects)(
        observations, MRFUrlObservation, rewrite=True, use_copy=False
    )
    return observations


def _estimate_crawl_row_write_bytes(row_dict: dict[str, Any]) -> int:
    """Estimate encoded bind bytes without retaining another row payload."""
    estimated_bytes = 0
    for field_value in row_dict.values():
        if field_value is None:
            continue
        if isinstance(field_value, bytes):
            estimated_bytes += len(field_value)
        elif isinstance(field_value, str):
            estimated_bytes += len(field_value.encode("utf-8"))
        elif isinstance(field_value, (dict, list, tuple)):
            encoded_value = json.dumps(
                field_value,
                ensure_ascii=False,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")
            estimated_bytes += len(encoded_value)
        else:
            estimated_bytes += len(str(field_value).encode("utf-8"))
    return max(estimated_bytes, 1)


def _next_crawl_write_chunk(
    row_dict_list: list[dict[str, Any]], row_limit: int, byte_limit: int
) -> list[dict[str, Any]]:
    """Select a non-empty chunk bounded by row count and encoded bytes."""
    selected_row_dict_list: list[dict[str, Any]] = []
    selected_bytes = 0
    for row_dict in row_dict_list[:row_limit]:
        row_bytes = _estimate_crawl_row_write_bytes(row_dict)
        if selected_row_dict_list and selected_bytes + row_bytes > byte_limit:
            break
        selected_row_dict_list.append(row_dict)
        selected_bytes += row_bytes
    return selected_row_dict_list


async def _push_crawl_row_batches(
    plan_rows: list[dict[str, Any]],
    file_rows: list[dict[str, Any]],
    observation_rows: list[dict[str, Any]],
    *,
    batch_size: int | None = None,
    row_write_timeout: float | None = None,
) -> None:
    def should_split_failed_batch(error: BaseException) -> bool:
        """Return whether a smaller idempotent batch can avoid the write failure."""
        error_text = str(getattr(error, "orig", error)).lower()
        return isinstance(error, BufferError) or any(
            marker in error_text
            for marker in (
                "message is too large",
                "connection was closed in the middle of operation",
                "connectiondoesnotexisterror",
            )
        )

    async def push_chunked(rows: list[dict[str, Any]], model: type[Any]) -> None:
        """Write pending crawl rows in bounded chunks."""
        size = max(1, int(batch_size or len(rows) or 1))
        byte_limit = discovery_override("WRITE_BATCH_BYTES", WRITE_BATCH_BYTES)
        active_push_objects = discovery_override("push_objects", push_objects)
        while rows:
            chunk = _next_crawl_write_chunk(rows, size, byte_limit)
            write_coro = active_push_objects(chunk, model, rewrite=True, use_copy=False)
            try:
                if row_write_timeout and row_write_timeout > 0:
                    await asyncio.wait_for(write_coro, timeout=row_write_timeout)
                else:
                    await write_coro
            except (BufferError, SQLAlchemyError) as error:
                if len(chunk) <= 1 or not should_split_failed_batch(error):
                    raise
                size = max(1, len(chunk) // 2)
                discovery_logger().warning(
                    "retrying oversized %s crawl write with %d-row batches",
                    model.__tablename__,
                    size,
                )
                continue
            del rows[: len(chunk)]

    if plan_rows:
        await push_chunked(plan_rows, MRFPlan)
    if file_rows:
        await push_chunked(file_rows, MRFFile)
    if observation_rows:
        _normalize_url_observation_rows(observation_rows)
        await push_chunked(observation_rows, MRFUrlObservation)
