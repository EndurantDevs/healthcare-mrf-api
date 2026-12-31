# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Discovery resolver dispatch, source target resolution, batching, and command stages."""

from __future__ import annotations

from process.discovery.orchestration.batch import DISCOVERY_HTTP_CONNECTION_LIMIT as DISCOVERY_HTTP_CONNECTION_LIMIT
from process.discovery.orchestration.batch import DISCOVERY_HTTP_PER_HOST_LIMIT_ENV as DISCOVERY_HTTP_PER_HOST_LIMIT_ENV
from process.discovery.orchestration.batch import DISCOVERY_PROCESS_WORKERS_ENV as DISCOVERY_PROCESS_WORKERS_ENV
from process.discovery.orchestration.batch import DISCOVERY_TARGET_CONCURRENCY as DISCOVERY_TARGET_CONCURRENCY
from process.discovery.orchestration.batch import MAX_DISCOVERY_PROCESS_WORKERS as MAX_DISCOVERY_PROCESS_WORKERS
from process.discovery.orchestration.batch import MAX_DISCOVERY_TARGET_CONCURRENCY as MAX_DISCOVERY_TARGET_CONCURRENCY
from process.discovery.orchestration.batch import DiscoverySourceBatchContext as DiscoverySourceBatchContext
from process.discovery.orchestration.batch import DiscoverySourceProcessingOptions as DiscoverySourceProcessingOptions
from process.discovery.orchestration.batch import _bounded_discovery_env_int as _bounded_discovery_env_int
from process.discovery.orchestration.batch import _discovery_http_connection_limit as _discovery_http_connection_limit
from process.discovery.orchestration.batch import _discovery_http_per_host_limit as _discovery_http_per_host_limit
from process.discovery.orchestration.batch import _discovery_process_http_limits as _discovery_process_http_limits
from process.discovery.orchestration.batch import _discovery_process_worker_count as _discovery_process_worker_count
from process.discovery.orchestration.batch import _discovery_target_concurrency as _discovery_target_concurrency
from process.discovery.orchestration.batch import _execute_discovery_source_batch as _execute_discovery_source_batch
from process.discovery.orchestration.batch import (
    _execute_process_discovery_source_batch as _execute_process_discovery_source_batch,
)
from process.discovery.orchestration.batch import (
    _execute_shared_discovery_source_batch as _execute_shared_discovery_source_batch,
)
from process.discovery.orchestration.batch import _process_discovery_source_record as _process_discovery_source_record
from process.discovery.orchestration.batch import _run_discovery_source_process as _run_discovery_source_process
from process.discovery.orchestration.batch import (
    _source_checkpoint_progress_reporter as _source_checkpoint_progress_reporter,
)
from process.discovery.orchestration.command import CONTROL_EVENT_FLUSH_SECONDS as CONTROL_EVENT_FLUSH_SECONDS
from process.discovery.orchestration.command import _announce_discovery_run as _announce_discovery_run
from process.discovery.orchestration.command import (
    _control_status_from_crawl_status as _control_status_from_crawl_status,
)
from process.discovery.orchestration.command import _discovery_crawl_run_row as _discovery_crawl_run_row
from process.discovery.orchestration.command import _discovery_run_params as _discovery_run_params
from process.discovery.orchestration.command import _DiscoveryCommandState as _DiscoveryCommandState
from process.discovery.orchestration.command import _emit_discovery_control_event as _emit_discovery_control_event
from process.discovery.orchestration.command import _execute_discovery_command as _execute_discovery_command
from process.discovery.orchestration.command import _execute_discovery_source_work as _execute_discovery_source_work
from process.discovery.orchestration.command import _filter_discovery_candidates as _filter_discovery_candidates
from process.discovery.orchestration.command import _flush_discovery_control_events as _flush_discovery_control_events
from process.discovery.orchestration.command import (
    _initialize_discovery_command_context as _initialize_discovery_command_context,
)
from process.discovery.orchestration.command import (
    _initialize_discovery_persistence as _initialize_discovery_persistence,
)
from process.discovery.orchestration.command import _load_discovery_candidates as _load_discovery_candidates
from process.discovery.orchestration.command import (
    _normalize_discovery_command_state as _normalize_discovery_command_state,
)
from process.discovery.orchestration.command import _persist_discovery_success as _persist_discovery_success
from process.discovery.orchestration.command import (
    _persist_failed_discovery_crawl_row as _persist_failed_discovery_crawl_row,
)
from process.discovery.orchestration.command import _probe_discovery_files as _probe_discovery_files
from process.discovery.orchestration.command import _publish_discovery_success as _publish_discovery_success
from process.discovery.orchestration.command import _publish_failed_discovery_state as _publish_failed_discovery_state
from process.discovery.orchestration.command import (
    _record_discovery_command_failure as _record_discovery_command_failure,
)
from process.discovery.orchestration.command import _record_failed_discovery_state as _record_failed_discovery_state
from process.discovery.orchestration.command import _store_discovery_sources as _store_discovery_sources
from process.discovery.orchestration.dispatch import _ASYNC_CRAWL_RESOLVER_NAMES as _ASYNC_CRAWL_RESOLVER_NAMES
from process.discovery.orchestration.dispatch import _SYNC_CRAWL_RESOLVER_NAMES as _SYNC_CRAWL_RESOLVER_NAMES
from process.discovery.orchestration.dispatch import _configured_crawl_targets as _configured_crawl_targets
from process.discovery.orchestration.dispatch import _crawl_target_rank as _crawl_target_rank
from process.discovery.orchestration.dispatch import _crawl_targets_for_source as _crawl_targets_for_source
from process.discovery.orchestration.dispatch import _direct_mrf_body_crawl_target as _direct_mrf_body_crawl_target
from process.discovery.orchestration.dispatch import _direct_toc_crawl_target as _direct_toc_crawl_target
from process.discovery.orchestration.dispatch import _fallback_crawl_targets as _fallback_crawl_targets
from process.discovery.orchestration.dispatch import _sapphire_html_crawl_targets as _sapphire_html_crawl_targets
from process.discovery.orchestration.resolve_targets import (
    SOURCE_RESOLVE_TIMEOUT_SECONDS as SOURCE_RESOLVE_TIMEOUT_SECONDS,
)
from process.discovery.orchestration.resolve_targets import (
    _crawl_representative_source_ids as _crawl_representative_source_ids,
)
from process.discovery.orchestration.resolve_targets import _crawl_source_identity_key as _crawl_source_identity_key
from process.discovery.orchestration.resolve_targets import _crawl_source_score as _crawl_source_score
from process.discovery.orchestration.resolve_targets import _crawl_target_search_values as _crawl_target_search_values
from process.discovery.orchestration.resolve_targets import _CrawlTargetResolverContext as _CrawlTargetResolverContext
from process.discovery.orchestration.resolve_targets import (
    _dedupe_source_rows_for_crawl as _dedupe_source_rows_for_crawl,
)
from process.discovery.orchestration.resolve_targets import (
    _filter_query_expansion_targets as _filter_query_expansion_targets,
)
from process.discovery.orchestration.resolve_targets import (
    _matched_query_expansion_target as _matched_query_expansion_target,
)
from process.discovery.orchestration.resolve_targets import _query_probe_targets as _query_probe_targets
from process.discovery.orchestration.resolve_targets import _resolve_crawl_targets as _resolve_crawl_targets
from process.discovery.orchestration.resolve_targets import _resolve_one_crawl_source as _resolve_one_crawl_source
from process.discovery.orchestration.resolve_targets import (
    _source_payer_query_candidates as _source_payer_query_candidates,
)
from process.discovery.orchestration.resolve_targets import _source_progress_label as _source_progress_label
from process.discovery.orchestration.resolve_targets import (
    _supports_toc_plan_query_scan as _supports_toc_plan_query_scan,
)
from process.discovery.orchestration.resolve_targets import (
    _toc_level_query_expansion_target as _toc_level_query_expansion_target,
)
from process.discovery.orchestration.resolve_targets import _with_query_expansion_match as _with_query_expansion_match

__all__ = [
    "_ASYNC_CRAWL_RESOLVER_NAMES",
    "_SYNC_CRAWL_RESOLVER_NAMES",
    "_crawl_target_rank",
    "_direct_mrf_body_crawl_target",
    "_direct_toc_crawl_target",
    "_configured_crawl_targets",
    "_sapphire_html_crawl_targets",
    "_fallback_crawl_targets",
    "_crawl_targets_for_source",
    "SOURCE_RESOLVE_TIMEOUT_SECONDS",
    "_source_payer_query_candidates",
    "_crawl_target_search_values",
    "_with_query_expansion_match",
    "_supports_toc_plan_query_scan",
    "_matched_query_expansion_target",
    "_toc_level_query_expansion_target",
    "_filter_query_expansion_targets",
    "_CrawlTargetResolverContext",
    "_query_probe_targets",
    "_resolve_one_crawl_source",
    "_source_progress_label",
    "_resolve_crawl_targets",
    "_crawl_source_score",
    "_crawl_source_identity_key",
    "_dedupe_source_rows_for_crawl",
    "_crawl_representative_source_ids",
    "DISCOVERY_PROCESS_WORKERS_ENV",
    "MAX_DISCOVERY_PROCESS_WORKERS",
    "DISCOVERY_TARGET_CONCURRENCY",
    "MAX_DISCOVERY_TARGET_CONCURRENCY",
    "DISCOVERY_HTTP_CONNECTION_LIMIT",
    "DISCOVERY_HTTP_PER_HOST_LIMIT_ENV",
    "DiscoverySourceProcessingOptions",
    "DiscoverySourceBatchContext",
    "_discovery_process_worker_count",
    "_bounded_discovery_env_int",
    "_discovery_target_concurrency",
    "_discovery_http_connection_limit",
    "_discovery_http_per_host_limit",
    "_discovery_process_http_limits",
    "_process_discovery_source_record",
    "_run_discovery_source_process",
    "_source_checkpoint_progress_reporter",
    "_execute_process_discovery_source_batch",
    "_execute_shared_discovery_source_batch",
    "_execute_discovery_source_batch",
    "CONTROL_EVENT_FLUSH_SECONDS",
    "_control_status_from_crawl_status",
    "_discovery_crawl_run_row",
    "_persist_failed_discovery_crawl_row",
    "_emit_discovery_control_event",
    "_flush_discovery_control_events",
    "_publish_failed_discovery_state",
    "_record_failed_discovery_state",
    "_DiscoveryCommandState",
    "_normalize_discovery_command_state",
    "_discovery_run_params",
    "_initialize_discovery_command_context",
    "_announce_discovery_run",
    "_record_discovery_command_failure",
    "_initialize_discovery_persistence",
    "_load_discovery_candidates",
    "_filter_discovery_candidates",
    "_store_discovery_sources",
    "_execute_discovery_source_work",
    "_probe_discovery_files",
    "_persist_discovery_success",
    "_publish_discovery_success",
    "_execute_discovery_command",
]
