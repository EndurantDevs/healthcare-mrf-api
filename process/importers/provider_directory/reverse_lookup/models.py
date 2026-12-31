# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""FHIR acquisition context, cancellation hook, and reverse-lookup worker state models."""

from __future__ import annotations

import asyncio
import datetime
from dataclasses import dataclass, field
from typing import Any

from db.models import ProviderDirectoryReverseLookupCheckpoint
from process.importers.provider_directory.compat import monolith_attr
from process.importers.provider_directory.pagination.models import (
    _PractitionerRoleReverseLookupRequest,
    _StreamedResourceRowBuffer,
)

__all__ = (
    "FHIRAcquisitionContext",
    "_PractitionerRoleReverseLookupState",
    "_ResourceImportCancellation",
)


@dataclass(frozen=True)
class FHIRAcquisitionContext:
    self_url: str | None = None
    fetch_url: str | None = None
    fetch_mode: str | None = None
    semantic_projection_as_of: datetime.date | None = None

    def __post_init__(self) -> None:
        if self.fetch_mode is not None and self.fetch_mode not in monolith_attr("FHIR_FETCH_MODES"):
            raise ValueError(f"unsupported FHIR fetch mode: {self.fetch_mode}")
        if self.semantic_projection_as_of is not None and not isinstance(
            self.semantic_projection_as_of,
            datetime.date,
        ):
            raise ValueError("provider_directory_semantic_projection_as_of_invalid")


@dataclass(frozen=True)
class _ResourceImportCancellation:
    context: dict[str, Any] | None
    task: dict[str, Any] | None

    async def check(self) -> None:
        """Raise before an irreversible acquisition lifecycle transition."""
        await monolith_attr("_raise_if_resource_import_cancelled")(self.context, self.task)


@dataclass
class _PractitionerRoleReverseLookupState:
    """Shared counters and streaming output for concurrent role lookup workers."""

    result_model: type
    retained_resource_rows: list[dict[str, Any]]
    streamed_rows: _StreamedResourceRowBuffer
    retain_rows: bool
    page_limit: int
    seen_role_ids: set[str] | None = None
    seed_count: int = 0
    fetched_count: int = 0
    page_count: int = 0
    reverse_error_count: int = 0
    error_message: str | None = None
    is_hard_page_limit_reached: bool = False
    is_deadline_reached: bool = False
    has_next_url_remaining: bool = False
    completed_seed_rows: list[dict[str, Any]] = field(default_factory=list)
    state_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    writer_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def add_seed(self) -> None:
        """Count a queued reverse lookup seed."""
        async with self.state_lock:
            self.seed_count += 1

    async def mark_deadline_reached(self) -> None:
        """Record that unfinished reverse lookup work remains after deadline."""
        async with self.state_lock:
            self.is_deadline_reached = True
            self.has_next_url_remaining = True

    async def record_reverse_lookup_error(self, current_error: str) -> None:
        """Record the latest reverse lookup error with a running count."""
        async with self.state_lock:
            self.reverse_error_count += 1
            self.error_message = f"reverse_lookup_errors_{self.reverse_error_count}_last_{current_error}"

    async def add_completed_seed(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed_resource_type: str,
        seed_resource_id: str,
    ) -> None:
        """Persist finished reverse lookup seeds in bounded batches for resumption."""
        if not request.options.resume_completed_seeds:
            return
        checkpoint_rows: list[dict[str, Any]] = []
        async with self.checkpoint_lock:
            self.completed_seed_rows.append(
                monolith_attr("_reverse_lookup_checkpoint_row")(
                    request.source,
                    seed_resource_type,
                    seed_resource_id,
                    request.options.run_id,
                )
            )
            if len(self.completed_seed_rows) >= monolith_attr("_reverse_lookup_checkpoint_flush_rows")():
                checkpoint_rows = list(self.completed_seed_rows)
                self.completed_seed_rows.clear()
        if checkpoint_rows:
            await monolith_attr("_upsert_rows")(ProviderDirectoryReverseLookupCheckpoint, checkpoint_rows)

    async def flush_completed_seed_rows(self) -> None:
        """Write checkpoints that did not fill a full streaming batch."""
        async with self.checkpoint_lock:
            checkpoint_rows = list(self.completed_seed_rows)
            self.completed_seed_rows.clear()
        if checkpoint_rows:
            await monolith_attr("_upsert_rows")(ProviderDirectoryReverseLookupCheckpoint, checkpoint_rows)

    async def has_reached_page_limit(self) -> bool:
        """Return whether the shared reverse lookup page limit has been reached."""
        async with self.state_lock:
            return self.is_hard_page_limit_reached

    async def add_practitioner_role_page(self, resource_rows: list[dict[str, Any]]) -> None:
        """Add parsed PractitionerRole rows and update shared page counters."""
        clean_text = monolith_attr("_clean_text")
        accepted_rows: list[dict[str, Any]] = []
        async with self.state_lock:
            self.page_count += 1
            if self.page_limit > 0 and self.page_count >= self.page_limit:
                self.is_hard_page_limit_reached = True
                self.has_next_url_remaining = True
            for row in resource_rows:
                role_id = clean_text(row.get("resource_id"))
                if not role_id:
                    continue
                if self.seen_role_ids is not None and role_id in self.seen_role_ids:
                    continue
                if self.seen_role_ids is not None:
                    self.seen_role_ids.add(role_id)
                if self.retain_rows:
                    self.retained_resource_rows.append(row)
                self.fetched_count += 1
                accepted_rows.append(row)
        if not accepted_rows:
            return
        async with self.writer_lock:
            for row in accepted_rows:
                await self.streamed_rows.add(row)

    async def produce_seed_rows(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed_queue: asyncio.Queue[tuple[str, str, str] | None],
        worker_count: int,
    ) -> None:
        """Queue Practitioner/Organization/Location seeds for reverse lookup workers."""
        try:
            async for seed in monolith_attr("_iter_scan_practitioner_role_seed_rows")(
                request.rows_by_resource,
                request.options,
            ):
                if request.options.cancel_ctx is not None:
                    await monolith_attr("_raise_if_resource_import_cancelled")(
                        request.options.cancel_ctx,
                        request.options.cancel_task,
                    )
                if monolith_attr("_is_lookup_deadline_elapsed")(request.deadline_at):
                    await self.mark_deadline_reached()
                    break
                await self.add_seed()
                await seed_queue.put(seed)
        finally:
            for _unused_worker_index in range(worker_count):
                await seed_queue.put(None)

    async def fetch_seed_rows(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed_queue: asyncio.Queue[tuple[str, str, str] | None],
    ) -> None:
        """Consume queued seeds and fetch matching PractitionerRole pages."""
        while True:
            seed = await seed_queue.get()
            try:
                if seed is None:
                    return
                await self.fetch_seed_pages(request, seed)
            finally:
                seed_queue.task_done()

    async def fetch_seed_pages(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed: tuple[str, str, str],
    ) -> None:
        """Fetch all PractitionerRole pages for one reverse lookup seed."""
        search_param, seed_resource_type, seed_resource_id = seed
        next_lookup_url = monolith_attr("_scan_practitioner_role_reverse_lookup_url")(
            request.source,
            search_param,
            seed_resource_type,
            seed_resource_id,
            page_count=request.options.page_count,
        )
        while next_lookup_url:
            if request.options.cancel_ctx is not None:
                await monolith_attr("_raise_if_resource_import_cancelled")(
                    request.options.cancel_ctx,
                    request.options.cancel_task,
                )
            if monolith_attr("_is_lookup_deadline_elapsed")(request.deadline_at):
                await self.mark_deadline_reached()
                return
            if await self.has_reached_page_limit():
                return
            status_code, bundle_payload, error, _elapsed = await monolith_attr("_fetch_source_json")(
                request.source, next_lookup_url, timeout=request.resource_timeout
            )
            if status_code != 200 or error:
                await self.record_reverse_lookup_error(error or f"http_{status_code}")
                return
            if not bundle_payload or bundle_payload.get("resourceType") != "Bundle":
                await self.record_reverse_lookup_error("non_bundle_payload")
                return
            resource_rows = monolith_attr("_parse_practitioner_role_reverse_lookup_rows")(
                request.source["source_id"], bundle_payload, request.options.run_id, fetch_url=next_lookup_url
            )
            await self.add_practitioner_role_page(resource_rows)
            next_link = monolith_attr("_next_link")(bundle_payload)
            try:
                next_lookup_url = monolith_attr("_resolved_fhir_next_url")(request.source, next_lookup_url, next_link)
            except ValueError as exc:
                await self.record_reverse_lookup_error(str(exc))
                return
            if await self.has_reached_page_limit():
                return
        await self.add_completed_seed(request, seed_resource_type, seed_resource_id)
