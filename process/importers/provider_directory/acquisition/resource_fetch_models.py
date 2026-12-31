# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed request/state models, prefetch eligibility, and timing helpers for resource fetches."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import aiohttp

from process import provider_directory_cigna as cigna
from process import provider_directory_incremental_baseline as incremental_baseline
from process import provider_directory_timestamp_recovery as timestamp_recovery
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination.models import (
    DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS,
    DEFAULT_STREAM_BATCH_SIZE,
)
from process.provider_directory_fetch_types import (
    PaginationCheckpointContext,
    PaginationResumeState,
    RestPagePrefetchEligibility,
    RestPagePrefetchState,
)
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_source_selection import is_anonymous_source_url as _is_anonymous_source_url

__all__ = (
    "ResourceFetchRequest",
    "_ResourceFetchState",
    "_is_prefetch_base_enabled",
    "_is_rest_page_prefetch_eligible",
    "_is_rest_page_prefetch_request_eligible",
    "_record_resource_group_fetch_timing",
    "_report_resource_fetch_timing",
    "_rest_page_prefetch_session",
    "_unavailable_resource_timings",
)


@dataclass(frozen=True, kw_only=True)
class ResourceFetchRequest:
    """Immutable parameter bundle for one FHIR resource acquisition request."""

    source_record: dict[str, Any]
    resource_type: str
    per_resource_limit: int
    page_limit: int
    page_count: int
    timeout: int
    run_id: str | None
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None = None
    row_batch_size: int = DEFAULT_STREAM_BATCH_SIZE
    retain_rows: bool = True
    cancel_ctx: dict[str, Any] | None = None
    cancel_task: dict[str, Any] | None = None
    bulk_export: bool = False
    bulk_export_max_pending_seconds: int = DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS
    deadline_seconds: int = 0
    pagination_checkpoint: PaginationCheckpointContext | None = None
    deferred_materialization: bool = False
    timing_progress_callback: Callable[[dict[str, Any]], None] | None = None


@dataclass
class _ResourceFetchState:
    """Mutable coordinator state for one paged FHIR resource acquisition loop."""

    request: ResourceFetchRequest
    model: type
    page_count: int
    resource_timeout: int
    source_api_base: str | None
    checkpoint_context: PaginationCheckpointContext | None
    checkpoint_start_url: str | None
    resume_state: PaginationResumeState | None
    pending_start_urls: list[str]
    is_partitioned_fetch: bool
    is_caresource_census_enabled: bool
    is_current_version_census_enabled: bool
    is_anthem_source: bool
    is_highmark_source: bool
    is_minnesota_cache: bool
    is_timestamp_source: bool
    current_version_page_count: int | None
    resource_import_cancellation: Any
    deadline_at: float | None
    max_pages: int
    caresource_proof_by_field: dict[str, Any] | None = None
    current_version_proof_by_field: dict[str, Any] | None = None
    timestamp_proof: dict[str, Any] | None = None
    timestamp_identity: Any = None
    cached_total: int | None = None
    previous_anthem_id: str | None = None
    anthem_proof_by_field: dict[str, Any] = field(default_factory=dict)
    retained_resource_rows: list[dict[str, Any]] = field(default_factory=list)
    pending_rows: list[dict[str, Any]] = field(default_factory=list)
    rows_fetched: int = 0
    rows_written: int = 0
    stream_write_elapsed_seconds: float = 0.0
    attempt_pages_fetched: int = 0
    attempt_rows_fetched: int = 0
    attempt_rows_written: int = 0
    source_fetch_elapsed_ms: int = 0
    checkpoint_persist_elapsed_seconds: float = 0.0
    pages: int = 0
    resumed_pages_processed: int = 0
    resumed_rows_processed: int = 0
    timing_started_at: float = 0.0
    seen_urls: set[str] = field(default_factory=set)
    recent_url_hashes: list[str] = field(default_factory=list)
    persisted_url_hashes: set[str] = field(default_factory=set)
    has_restart_attempted: bool = False
    has_reached_row_limit: bool = False
    has_reached_page_limit: bool = False
    has_reached_hard_page_limit: bool = False
    has_next_url: bool = False
    is_deadline_reached: bool = False
    error_message: str | None = None
    retry_not_before: str | None = None
    fetch_diagnostic: dict[str, Any] | None = None
    current_version_terminal_page_entry_count: int | None = None
    pagination_cooldown_retries: int = 0
    pagination_cooldown_wait_seconds: float = 0.0
    is_pagination_cooldown_recovered: bool = False
    is_pagination_cooldown_exhausted: bool = False
    is_pagination_cooldown_deadline_blocked: bool = False
    previous_synthetic_resource_identities: tuple[str, ...] = ()
    recent_synthetic_page_fingerprints: tuple[str, ...] = ()
    partition_error_count: int = 0
    url: str | None = None
    incremental_obs: Any = field(
        default_factory=lambda: monolith_override(
            "incremental_baseline", incremental_baseline
        ).CollectionScanObservation()
    )
    page_prefetch_state: Any = field(
        default_factory=lambda: monolith_override("RestPagePrefetchState", RestPagePrefetchState)()
    )
    is_page_prefetch_eligible: bool = False

    def active_fetch_mode(self) -> str:
        """Return the effective acquisition mode for timing and final result reporting."""
        if self.timestamp_proof is not None:
            return monolith_override("timestamp_recovery", timestamp_recovery).FETCH_MODE
        if self.is_current_version_census_enabled:
            contract = monolith_override("current_version_census_contract", current_version_census_contract)(
                self.request.source_record
            )
            return monolith_attr("_current_version_census_fetch_mode")(
                self.current_version_proof_by_field, contract=contract
            )
        if self.is_caresource_census_enabled:
            return monolith_attr("CARESOURCE_OPAQUE_CURSOR_FETCH_MODE")
        return "checkpointed_paged" if self.checkpoint_context else "paged"

    def report_page_timing(self) -> None:
        """Record this attempt's work without changing checkpoint accounting."""
        callback = self.request.timing_progress_callback
        if callback is None:
            return
        clock = monolith_override("time", time)
        monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
            callback,
            self.active_fetch_mode(),
            timing_available=True,
            timing_scope="paged_acquisition_loop",
            attempt_elapsed_seconds=max(0.0, clock.monotonic() - self.timing_started_at),
            attempt_pages_fetched=self.attempt_pages_fetched,
            attempt_rows_fetched=self.attempt_rows_fetched,
            attempt_rows_written=self.attempt_rows_written,
            resumed_pages_processed=self.resumed_pages_processed,
            resumed_rows_processed=self.resumed_rows_processed,
            lineage_pages_processed=self.pages,
            lineage_rows_processed=self.rows_fetched,
            pagination_restarted=self.has_restart_attempted,
            source_fetch_elapsed_ms=self.source_fetch_elapsed_ms,
            stream_write_elapsed_seconds=self.stream_write_elapsed_seconds,
            checkpoint_persist_elapsed_seconds=self.checkpoint_persist_elapsed_seconds,
            page_prefetch_eligible=self.is_page_prefetch_eligible,
            page_prefetch_started=self.page_prefetch_state.started,
            page_prefetch_consumed=self.page_prefetch_state.consumed,
            page_prefetch_discarded=self.page_prefetch_state.discarded,
            page_prefetch_wait_seconds=self.page_prefetch_state.wait_seconds,
            pagination_cooldown_retries=self.pagination_cooldown_retries,
            pagination_cooldown_wait_seconds=self.pagination_cooldown_wait_seconds,
        )

    async def flush_pending_rows(self) -> None:
        """Persist buffered resource rows and clear the pending batch."""
        handler = self.request.row_batch_handler
        if not handler or not self.pending_rows:
            return
        pending_rows_list = list(self.pending_rows)
        self.pending_rows.clear()
        clock = monolith_override("time", time)
        write_started_at = clock.monotonic()
        try:
            written = await handler(self.model, pending_rows_list)
            self.rows_written += written
            self.attempt_rows_written += written
        finally:
            self.stream_write_elapsed_seconds += max(0.0, clock.monotonic() - write_started_at)


def _rest_page_prefetch_session(
    source_record: dict[str, Any],
    request_url: str,
) -> aiohttp.ClientSession | None:
    """Select a cancellable session only for a credential-free pilot GET."""
    source_session = monolith_attr("_SOURCE_HTTP_SESSION").get()
    is_eligible = bool(
        source_session is not None
        and not source_session.closed
        and monolith_override("_is_anonymous_source_url", _is_anonymous_source_url)(request_url)
        and not monolith_attr("_has_source_declared_credentialed_access")(source_record)
        and not monolith_attr("_credential_spec_for_source")(source_record)
    )
    return source_session if is_eligible else None


def _is_rest_page_prefetch_request_eligible(
    source_record: dict[str, Any],
    request_url: str,
) -> bool:
    """Return whether one pilot GET has a pinned anonymous transport."""
    return (
        monolith_override("_rest_page_prefetch_session", _rest_page_prefetch_session)(source_record, request_url)
        is not None
    )


def _is_prefetch_base_enabled(source_api_base: str | None) -> bool:
    """Keep deterministic expansion independently reversible from the pilot."""
    if source_api_base in monolith_attr("REST_PAGE_PREFETCH_PILOT_API_BASES"):
        return True
    return bool(
        source_api_base in monolith_attr("REST_PAGE_PREFETCH_DETERMINISTIC_API_BASES")
        and monolith_attr("DEFAULT_DETERMINISTIC_PAGE_PREFETCH_ENABLED")
    )


def _is_rest_page_prefetch_eligible(
    source_record: dict[str, Any],
    request_url: str,
    options: RestPagePrefetchEligibility,
) -> bool:
    """Fail closed unless the request matches the narrow REST pilot shape."""
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    source_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    checkpoint_context = options.checkpoint_context
    is_reviewed_subset_prefetch = bool(
        census_contract is not None
        and census_contract.is_server_issued_subset_v3
        and monolith_attr("DEFAULT_SUBSET_PAGE_PREFETCH_ENABLED")
        and checkpoint_context is not None
        and checkpoint_context.dataset_id
        and checkpoint_context.endpoint_id
        and checkpoint_context.lineage_verified is True
        and checkpoint_context.source_ids == (census_contract.source_id,)
        and checkpoint_context.canonical_api_base == source_api_base
        and checkpoint_context.owner_run_id
        and checkpoint_context.acquisition_root_run_id
        and checkpoint_context.retry_of_run_id is None
        and checkpoint_context.owner_run_id == checkpoint_context.acquisition_root_run_id
    )
    is_generic_prefetch = bool(
        census_contract is None
        and monolith_override("_is_prefetch_base_enabled", _is_prefetch_base_enabled)(source_api_base)
    )
    task_prefetch = monolith_attr("_REST_PAGE_PREFETCH_OVERRIDE").get()
    default_prefetch = monolith_attr("SOURCE_HTTP_PAGE_PREFETCH_DEFAULT")
    is_proxied_cigna_default = monolith_override("cigna", cigna).is_proxied_prefetch_default(
        monolith_module(), source_record, source_api_base, task_prefetch, default_prefetch
    )
    prefetch_enabled = bool(
        task_prefetch is not False
        and (default_prefetch if default_prefetch is not None else (task_prefetch is True or is_proxied_cigna_default))
    )
    return bool(
        prefetch_enabled
        and (is_generic_prefetch or is_reviewed_subset_prefetch)
        and checkpoint_context is not None
        and checkpoint_context.canonical_api_base == source_api_base
        and options.start_url_count == 1
        and not options.is_partitioned_fetch
        and options.row_batch_handler is not None
        and options.row_batch_size > 0
        and not options.retain_rows
        and options.per_resource_limit <= 0
        and options.page_limit <= 0
        and monolith_override("_is_rest_page_prefetch_request_eligible", _is_rest_page_prefetch_request_eligible)(
            source_record, request_url
        )
    )


def _report_resource_fetch_timing(
    callback: Callable[[dict[str, Any]], None] | None,
    fetch_mode: str,
    **measurements: Any,
) -> None:
    """Publish numbers and mode coverage without adding I/O to acquisition."""
    if callback is not None:
        callback(
            {
                "fetch_mode": fetch_mode,
                "timing_available": False,
                "timing_scope": "unavailable",
                **measurements,
            }
        )


def _unavailable_resource_timings(
    resource_types: list[str],
    fetch_mode: str,
) -> dict[str, dict[str, Any]]:
    return {
        resource_type: {
            "fetch_mode": fetch_mode,
            "timing_available": False,
            "timing_scope": "unavailable",
        }
        for resource_type in resource_types
    }


def _record_resource_group_fetch_timing(
    active_group: dict[str, Any],
    resource_type: str,
    snapshot: dict[str, Any],
) -> None:
    """Replace nested maps so an already published snapshot stays stable."""
    active_group["resource_fetch_timing"] = {
        **active_group.get("resource_fetch_timing", {}),
        resource_type: dict(snapshot),
    }
