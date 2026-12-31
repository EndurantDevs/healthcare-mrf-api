# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ResourceGroupScanRunner and stale-row count merge helpers."""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Any

from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_resource_retry as rest_retry
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.acquisition.resource_fetch_models import _record_resource_group_fetch_timing
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.ingestion.checkpoints import (
    _is_resource_diagnostic_acquisition_complete,
    _reset_unexpected_empty_pagination_checkpoint,
)
from process.importers.provider_directory.ingestion.source_group_prep import _raise_if_resource_import_cancelled
from process.importers.provider_directory.options import ResourceGroupScanOptions as ResourceGroupScanOptions
from process.provider_directory_fetch_types import ResourceFetchResult, ResourceScanConcurrencyOptions
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_BLOCKED_ERROR,
    CURRENT_VERSION_CENSUS_RETRYABLE_ERROR,
)
from process.provider_directory_generic_source_adapters import resource_scan_types

__all__ = (
    "ResourceGroupScanRunner",
    "_merge_stale_deleted_count",
)


@dataclass
class ResourceGroupScanRunner:
    """Own shared state while independent resource cursors run concurrently."""

    source_record: dict[str, Any]
    source_ids: list[str]
    group_key: int
    options: ResourceGroupScanOptions
    progress_lock: asyncio.Lock
    active_group_by_key: dict[int, dict[str, Any]]
    report_progress: Callable[..., Awaitable[None]]
    persist_rows: Callable[[type, list[dict[str, Any]]], Awaitable[int]]
    partial_progress: Callable[[int, str, int], Awaitable[None]]
    mark_stale_ready: Callable[[str, ResourceFetchResult], Awaitable[None]]
    count_by_resource: dict[str, int]
    stats_by_resource: dict[str, dict[str, Any]]
    resource_completion: dict[str, set[str]] | None
    rows_by_resource: dict[str, list[dict[str, Any]]]
    diagnostic_by_resource: dict[str, dict[str, Any]]
    effective_concurrency: int = field(init=False, default=1)

    @property
    def is_streaming(self) -> bool:
        """Return whether page rows are persisted through the batch callback."""
        return self.options.stream_batch_size > 0

    async def activate(
        self,
        resource_types: tuple[str, ...],
        *,
        summary: str | None = None,
    ) -> None:
        """Publish every resource cursor active for this source group."""
        started_at = monolith_attr("_now")().isoformat(timespec="seconds") + "Z"
        async with self.progress_lock:
            active_group = self.active_group_by_key[self.group_key]
            active_group["current_resource"] = summary or resource_types[0]
            active_group["current_resources"] = list(resource_types)
            active_group["resource_scan_concurrency_requested"] = self.options.requested_resource_concurrency
            active_group["resource_scan_concurrency_effective"] = self.effective_concurrency
            active_group["resource_started_at"] = started_at
            active_group["resource_started_monotonic"] = monolith_override("time", time).monotonic()
        await self.report_progress(force=True)

    async def report_bulk_wait(self, resource_type: str, observation: dict[str, Any] | None) -> None:
        """Observe one cursor without advancing its resource-row counters."""
        async with self.progress_lock:
            wait_by_resource = dict(self.active_group_by_key[self.group_key].get("bulk_export_wait") or {})
            if observation is None and resource_type not in wait_by_resource:
                return
            if observation is None:
                wait_by_resource.pop(resource_type)
            else:
                wait_by_resource[resource_type] = observation
            self.active_group_by_key[self.group_key]["bulk_export_wait"] = wait_by_resource
        await self.report_progress(force=True)

    async def persist_batch(
        self,
        resource_type: str,
        model: type,
        resource_rows: list[dict[str, Any]],
    ) -> int:
        """Persist one resource-owned batch and publish partial progress."""
        if self.options.linked_resource_limit > 0 or (
            self.options.scan_role_reverse_lookup_planned
            and resource_type in monolith_attr("_practitioner_role_reverse_lookup_resources")(self.source_record)
        ):
            self.rows_by_resource.setdefault(resource_type, []).extend(
                monolith_attr("_compact_linked_reference_rows")(resource_type, resource_rows)
            )
        written = await self.persist_rows(model, resource_rows)
        await self.partial_progress(self.group_key, resource_type, written)
        return written

    async def fetch(
        self,
        resource_type: str,
        source_record_by_field: dict[str, Any],
        *,
        report_start: bool,
        deadline_seconds: float | None = None,
    ) -> ResourceFetchResult | None:
        """Fetch and persist one isolated resource cursor."""
        await monolith_override("_raise_if_resource_import_cancelled", _raise_if_resource_import_cancelled)(
            self.options.cancel_ctx,
            self.options.cancel_task,
        )
        if resource_type == "PractitionerRole" and (
            monolith_attr("_needs_practitioner_role_reverse_lookup")(
                self.source_record,
                "PractitionerRole",
            )
        ):
            return None
        if report_start:
            await self.activate((resource_type,))
        if (
            self.options.stale_cleanup
            and resource_type == "PractitionerRole"
            and (monolith_attr("_is_uhc_role_postal_partition_enabled")(self.source_record))
        ):
            await monolith_attr("_mark_postal_checkpointed_roles_seen")(
                self.source_record,
                [self.source_record["source_id"]],
                self.options.run_id,
                self.options.seen_stage_table,
            )
        async with monolith_override("fhir_response", fhir_response).bulk_export_wait_scope(
            partial(self.report_bulk_wait, resource_type)
        ):
            options = {"deadline_seconds": deadline_seconds} if deadline_seconds is not None else {}
            return await self._fetch_rows(resource_type, source_record_by_field, **options)

    async def _fetch_rows(
        self,
        resource_type: str,
        source_record_by_field: dict[str, Any],
        *,
        deadline_seconds: float | None = None,
    ) -> ResourceFetchResult | None:
        """Invoke the generic FHIR reader with one task-local source record."""
        return await monolith_attr("_fetch_resource_rows")(
            source_record_by_field,
            resource_type,
            per_resource_limit=self.options.per_resource_limit,
            page_limit=self.options.page_limit,
            page_count=self.options.page_count,
            timeout=self.options.timeout,
            run_id=self.options.run_id,
            row_batch_handler=(partial(self.persist_batch, resource_type) if self.is_streaming else None),
            row_batch_size=monolith_override("uhc_scan", uhc_scan).resource_batch_size(
                monolith_module(), self, source_record_by_field
            ),
            retain_rows=not self.is_streaming,
            cancel_ctx=self.options.cancel_ctx,
            cancel_task=self.options.cancel_task,
            bulk_export=self.options.bulk_export,
            bulk_export_max_pending_seconds=(self.options.bulk_export_max_pending_seconds),
            deadline_seconds=(self.options.resource_deadline_seconds if deadline_seconds is None else deadline_seconds),
            pagination_checkpoint=source_record_by_field.get("_pagination_checkpoint_context"),
            deferred_materialization=self.options.deferred_materialization,
            timing_progress_callback=partial(
                monolith_override("_record_resource_group_fetch_timing", _record_resource_group_fetch_timing),
                self.active_group_by_key[self.group_key],
                resource_type,
            ),
        )

    async def record(
        self,
        resource_type: str,
        source_record_by_field: dict[str, Any],
        fetch_result: ResourceFetchResult | None,
    ) -> ResourceFetchResult | None:
        """Merge one settled fetch in resource-owned result slots."""
        if fetch_result is None:
            return None
        fetch_result = monolith_attr("_fail_closed_on_unexpected_empty_resource")(
            source_record_by_field,
            resource_type,
            fetch_result,
        )
        await monolith_override(
            "_reset_unexpected_empty_pagination_checkpoint", _reset_unexpected_empty_pagination_checkpoint
        )(
            source_record_by_field,
            resource_type,
            self.options.page_count,
            fetch_result,
        )
        from process.provider_directory_generic_source_adapters import retain_partition_references

        await retain_partition_references(monolith_module(), self, resource_type, source_record_by_field, fetch_result)
        self._record_stats(resource_type, source_record_by_field, fetch_result)
        written_total = await self._written_total(fetch_result)
        self.count_by_resource[resource_type] += written_total
        resource_diagnostic = monolith_attr("_resource_fetch_diagnostic")(
            fetch_result,
            rows_written=written_total,
        )
        resource_diagnostic["resource_scan_concurrency_requested"] = self.options.requested_resource_concurrency
        resource_diagnostic["resource_scan_concurrency_effective"] = self.effective_concurrency
        self.diagnostic_by_resource[resource_type] = resource_diagnostic
        resource_diagnostic["resource_scan"] = await monolith_override("rest_retry", rest_retry).settled(
            monolith_module(), self, resource_type, fetch_result
        )
        is_zero_role = bool(
            resource_type == "PractitionerRole"
            and fetch_result.complete
            and not fetch_result.error
            and not fetch_result.is_bounded
            and fetch_result.rows_fetched == 0
            and written_total == 0
        )
        if is_zero_role:
            return fetch_result
        await self.mark_stale_ready(resource_type, fetch_result)
        return None

    def _record_stats(
        self,
        resource_type: str,
        source_record_by_field: dict[str, Any],
        fetch_result: ResourceFetchResult,
    ) -> None:
        """Record completion, fetch timing, and retained linked rows."""
        checkpoint_context = (
            source_record_by_field.get("_pagination_checkpoint_context")
            if self.is_streaming and self.options.per_resource_limit <= 0 and self.options.page_limit <= 0
            else None
        )
        monolith_attr("_record_resource_fetch_stats")(
            self.stats_by_resource,
            resource_type,
            fetch_result,
            bulk_export_selection=monolith_attr("_source_bulk_export_selection")(
                source_record_by_field,
                self.options.bulk_export,
                per_resource_limit=self.options.per_resource_limit,
                checkpoint_context=checkpoint_context,
            ),
        )
        monolith_attr("_record_resource_completion")(
            self.resource_completion,
            resource_type,
            self.source_ids,
            fetch_result,
        )
        if fetch_result.rows or resource_type not in self.rows_by_resource:
            self.rows_by_resource[resource_type] = fetch_result.rows

    async def _written_total(self, fetch_result: ResourceFetchResult) -> int:
        """Return callback writes or persist a retained result once."""
        if self.is_streaming:
            return fetch_result.rows_written
        return await self.persist_rows(fetch_result.model, fetch_result.rows)

    async def import_one(
        self,
        resource_type: str,
        *,
        report_start: bool,
        resource_semaphore: asyncio.Semaphore | None = None,
    ) -> ResourceFetchResult | None:
        """Fetch one task-local source view and merge its settled outcome."""
        return await monolith_override("rest_retry", rest_retry).import_one(
            monolith_module(), self, resource_type, report_start, resource_semaphore
        )

    def _is_reviewed_serial_stop_required(self, resource_type: str) -> bool:
        """Return whether reviewed traversal must finalize before another cursor."""

        contract = monolith_override("current_version_census_contract", current_version_census_contract)(
            self.source_record
        )
        diagnostic = self.diagnostic_by_resource.get(resource_type)
        if not (
            contract is not None
            and contract.is_server_issued_subset_v3
            and resource_type in contract.resources
            and isinstance(diagnostic, dict)
        ):
            return False
        error = monolith_attr("_clean_text")(diagnostic.get("error"))
        is_terminal_failure = bool(
            error
            and error.startswith(
                monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR)
            )
        )
        return bool(
            not is_terminal_failure
            and (
                not monolith_override(
                    "_is_resource_diagnostic_acquisition_complete", _is_resource_diagnostic_acquisition_complete
                )(diagnostic)
                or error
                or diagnostic.get("bounded")
            )
        )

    def _warn_reviewed_serial_stop(self, resource_type: str) -> None:
        """Log bounded evidence before the existing finalizer classifies it."""

        diagnostic = self.diagnostic_by_resource[resource_type]
        raw_error = monolith_attr("_clean_text")(diagnostic.get("error")) or "incomplete"
        error_prefix, separator, error_class = raw_error.partition(":")
        if error_prefix not in {
            monolith_override("CURRENT_VERSION_CENSUS_RETRYABLE_ERROR", CURRENT_VERSION_CENSUS_RETRYABLE_ERROR),
            monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR),
        }:
            safe_error = "incomplete"
        elif separator and re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", error_class):
            safe_error = f"{error_prefix}:{error_class}"
        else:
            safe_error = error_prefix
        monolith_logger().warning(
            "Provider Directory reviewed serial scan stopped: "
            "resource_type=%s error=%s pages=%s rows=%s retry_not_before=%s",
            resource_type,
            safe_error,
            diagnostic.get("pages_fetched"),
            diagnostic.get("rows_fetched"),
            diagnostic.get("retry_not_before"),
        )

    async def _run_bounded(
        self,
        resource_type: str,
        resource_semaphore: asyncio.Semaphore,
        role_done: asyncio.Event | None,
    ) -> ResourceFetchResult | None:
        """Release the resource slot while its retained cursor waits to retry."""
        if role_done is not None:
            await monolith_override("uhc_scan", uhc_scan).hydrate_before_scan(
                monolith_module(), self, resource_type, role_done
            )
        result = await self.import_one(resource_type, report_start=False, resource_semaphore=resource_semaphore)
        if role_done is not None:
            await monolith_override("uhc_scan", uhc_scan).hydrate_after_scan(
                monolith_module(), self, resource_type, role_done
            )
        return result

    async def wave(
        self,
        resource_types: tuple[str, ...],
        concurrency: int,
    ) -> list[ResourceFetchResult | None]:
        """Run a fail-fast wave and always cancel and join every sibling."""
        resource_semaphore = monolith_override("bulk_parallel", bulk_parallel).resource_slots(
            self.source_record, concurrency
        )
        role_done = (
            monolith_override("asyncio", asyncio).Event()
            if "PractitionerRole" in resource_types
            and monolith_attr("_is_uhc_role_postal_partition_enabled")(self.source_record)
            else None
        )
        resource_tasks = [
            monolith_override("asyncio", asyncio).create_task(
                self._run_bounded(resource_type, resource_semaphore, role_done),
                name="provider-directory-resource-scan",
            )
            for resource_type in resource_types
        ]
        try:
            return list(await monolith_override("asyncio", asyncio).gather(*resource_tasks))
        finally:
            for resource_task in resource_tasks:
                if not resource_task.done():
                    resource_task.cancel()
            if resource_tasks:
                await monolith_override("asyncio", asyncio).gather(*resource_tasks, return_exceptions=True)

    def _effective_concurrency(
        self,
        ordered_resource_types: tuple[str, ...],
    ) -> int:
        """Return the fail-closed cursor concurrency for this source group."""
        return monolith_attr("_effective_resource_scan_concurrency")(
            self.source_record,
            monolith_override("ResourceScanConcurrencyOptions", ResourceScanConcurrencyOptions)(
                resource_types=ordered_resource_types,
                requested_concurrency=(self.options.requested_resource_concurrency),
                per_resource_limit=self.options.per_resource_limit,
                page_limit=self.options.page_limit,
                page_count=self.options.page_count,
                stream_batch_size=self.options.stream_batch_size,
                source_concurrency=self.options.source_concurrency,
                linked_resource_limit=self.options.linked_resource_limit,
                stale_cleanup=self.options.stale_cleanup,
                bulk_export=self.options.bulk_export,
                checkpointing_enabled=self.options.checkpointing_enabled,
                deferred_materialization=(self.options.deferred_materialization),
            ),
        )

    async def scan(
        self,
        requested_resource_types: list[str],
    ) -> ResourceFetchResult | None:
        """Run independent cursors and retain any zero-role result for retry."""
        self.source_record.setdefault("_provider_directory_request_pacing_state", {})
        if monolith_override("uhc_scan", uhc_scan).is_source(monolith_module(), self.source_record):
            self.active_group_by_key[self.group_key]["_request_state_source"] = self.source_record
        ordered_resource_types = tuple(
            monolith_attr("_source_resource_fetch_order")(
                self.source_record,
                requested_resource_types,
            )
        )
        concurrency = self._effective_concurrency(ordered_resource_types)
        self.effective_concurrency = concurrency
        if monolith_override("bulk_parallel", bulk_parallel).is_bulk_scan(
            monolith_module(), self.source_record, self.options
        ):
            monolith_override("bulk_parallel", bulk_parallel).prepare_scan(
                monolith_module(), self.source_record, concurrency
            )
        zero_role_result = None
        if concurrency > 1:
            from process.provider_directory_generic_source_adapters import resource_scan_estimates

            resource_count_by_type = await resource_scan_estimates(monolith_module(), self.source_record)
            foundation_types = tuple(
                sorted(
                    monolith_override("resource_scan_types", resource_scan_types)(
                        monolith_module(),
                        self.source_record,
                        ordered_resource_types,
                        self.options,
                    ),
                    key=lambda resource: resource_count_by_type.get(resource, -1),
                    reverse=True,
                )
            )
            await self.activate(
                foundation_types,
                summary="parallel FHIR resources",
            )
            wave_results = await self.wave(foundation_types, concurrency)
            zero_role_result = next((fetch_result for fetch_result in wave_results if fetch_result is not None), None)
            serial_types = tuple(
                resource_type for resource_type in ordered_resource_types if resource_type not in foundation_types
            )
        else:
            serial_types = ordered_resource_types
        for resource_type in serial_types:
            candidate = await self.import_one(resource_type, report_start=True)
            if candidate is not None:
                zero_role_result = candidate
            if self._is_reviewed_serial_stop_required(resource_type):
                self._warn_reviewed_serial_stop(resource_type)
                break
        return zero_role_result


def _merge_stale_deleted_count(
    stale_counts: dict[str, int] | None,
    resource_type: str,
    stale_deleted: int,
) -> None:
    """Add one completed stale-row cleanup to its resource count."""

    if stale_counts is not None and stale_deleted:
        stale_counts[resource_type] = stale_counts.get(resource_type, 0) + stale_deleted
