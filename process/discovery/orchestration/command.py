# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Discovery command lifecycle, status/control events, and stage orchestration."""

from __future__ import annotations

import asyncio
import datetime as dt
from dataclasses import dataclass, field
from typing import Any

from db.connection import init_db
from db.models import MRFCrawlRun, db
from process.discovery.compat import discovery_attr, discovery_logger, discovery_override
from process.discovery.file_probing import _probe_mrf_file_heads
from process.discovery.models import (
    DEFAULT_CONCURRENCY,
    MAX_TOC_BYTES_DEFAULT,
    DiscoveryResult,
    SourceCandidate,
    _clean_text,
    _id,
    _utc_now,
)
from process.discovery.orchestration.batch import (
    DiscoverySourceBatchContext,
    DiscoverySourceProcessingOptions,
    _discovery_http_connection_limit,
    _discovery_http_per_host_limit,
    _discovery_process_http_limits,
    _discovery_process_worker_count,
    _discovery_target_concurrency,
    _execute_discovery_source_batch,
)
from process.discovery.sources.config import _parse_provider_list
from process.discovery.sources.master_list import (
    _dedupe_candidates,
    _is_candidate_text_filter_match,
    _normalize_text_query,
    _parse_file_probe_types,
    _parse_text_filter_values,
)
from process.discovery.sources.private_context import _load_candidates
from process.discovery.storage.persistence import _ensure_catalog_tables, _retag_sources_for_discovery_run
from process.discovery.target_filtering import (
    _candidate_with_target_payer_query,
    _discovery_run_mode,
    _has_candidate_catalog_source,
    _is_candidate_query_expansion_supported,
    _query_tokens,
    _rank_query_expansion_candidates,
)
from process.ext.utils import ensure_database, push_objects
from process.import_status_events import enqueue_status_event, flush_terminal_status_event
from process.live_progress import enqueue_live_progress
from process.mrf_discovery_catalog_manifest import refresh_catalog_paging_manifests
from process.mrf_discovery_checkpoints import DatabaseDiscoveryCheckpointStore
from process.mrf_discovery_partial_batch import finished_partial_batch

CONTROL_EVENT_FLUSH_SECONDS = 1.0


def _control_status_from_crawl_status(crawl_status: str) -> str:
    return "succeeded" if crawl_status == "succeeded_with_errors" else crawl_status


def _discovery_crawl_run_row(
    run_context_dict: dict[str, Any],
    *,
    status: str,
    result: DiscoveryResult | None = None,
    finished_at: dt.datetime | None = None,
    bytes_streamed: int = 0,
    error_dicts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build the persisted crawl-run summary row for any terminal or active state."""
    return {
        "crawl_run_id": run_context_dict["crawl_run_id"],
        "run_id": run_context_dict["control_run_id"],
        "provider": ",".join(run_context_dict["providers"]),
        "mode": run_context_dict["run_mode"],
        "status": status,
        "started_at": run_context_dict["started_at"],
        "finished_at": finished_at,
        "params": run_context_dict["run_params"],
        "sources_discovered": result.sources if result is not None else 0,
        "urls_checked": result.urls_checked if result is not None else 0,
        "etag_skipped": 0,
        "plans_discovered": result.plans if result is not None else 0,
        "files_discovered": result.files if result is not None else 0,
        "bytes_streamed": bytes_streamed,
        "errors": error_dicts if error_dicts is not None else [],
    }


async def _persist_failed_discovery_crawl_row(failure_context_dict: dict[str, Any]) -> None:
    """Persist the crawl-run row for an already-announced discovery failure."""
    discovery_result = failure_context_dict["result"]
    error_dict = failure_context_dict["error_dict"]
    finished_at = failure_context_dict["finished_at"]
    run_context_dict = failure_context_dict["run_context_dict"]
    try:
        await discovery_override("push_objects", push_objects)(
            [
                _discovery_crawl_run_row(
                    run_context_dict,
                    status="failed",
                    result=discovery_result,
                    finished_at=finished_at,
                    error_dicts=[*discovery_result.errors, error_dict],
                )
            ],
            MRFCrawlRun,
            rewrite=True,
            use_copy=False,
        )
    except Exception:  # pragma: no cover - preserve the original failure.
        discovery_logger().debug(
            "failed to persist mrf source discovery failure",
            exc_info=True,
        )


def _emit_discovery_control_event(
    run_context_dict: dict[str, Any],
    *,
    status: str,
    phase_detail: str,
    progress: dict[str, Any],
    finished_at: dt.datetime | None = None,
    triggered_by: str | None = None,
    metrics: dict[str, Any] | None = None,
    error: dict[str, Any] | None = None,
) -> None:
    control_run_id = run_context_dict["control_run_id"]
    if not control_run_id:
        return
    started_at = run_context_dict["started_at"]
    heartbeat_at = finished_at or discovery_override("_utc_now", _utc_now)()
    event_by_field: dict[str, Any] = {
        "run_id": control_run_id,
        "importer": "mrf-source-discovery",
        "status": status,
        "phase_detail": phase_detail,
        "params": run_context_dict["run_params"],
        "progress": progress,
        "metrics": {"crawl_run_id": run_context_dict["crawl_run_id"], **(metrics or {})},
        "error": error,
        "created_at": started_at,
        "started_at": started_at,
        "heartbeat_at": heartbeat_at,
    }
    if finished_at is not None:
        event_by_field["finished_at"] = finished_at
    if triggered_by:
        event_by_field["triggered_by"] = triggered_by
    discovery_override("enqueue_status_event", enqueue_status_event)(event_by_field)


async def _flush_discovery_control_events(control_run_id: str) -> None:
    timeout = float(discovery_override("CONTROL_EVENT_FLUSH_SECONDS", CONTROL_EVENT_FLUSH_SECONDS))
    if timeout <= 0:
        return
    await discovery_override("flush_terminal_status_event", flush_terminal_status_event)(
        control_run_id, timeout_seconds=timeout
    )


async def _publish_failed_discovery_state(failure_context_dict: dict[str, Any]) -> None:
    """Publish terminal progress/events for an already-announced discovery failure."""
    discovery_result = failure_context_dict["result"]
    failure_message = failure_context_dict["message"]
    error_dict = failure_context_dict["error_dict"]
    finished_at = failure_context_dict["finished_at"]
    run_context_dict = failure_context_dict["run_context_dict"]
    control_run_id = run_context_dict["control_run_id"]
    if not control_run_id:
        return
    progress_dict = {
        "unit": "sources",
        "done": discovery_result.sources,
        "total": max(discovery_result.sources, 1),
        "pct": 0,
        "message": failure_message,
        "phase": "mrf source discovery failed",
    }
    discovery_override("enqueue_live_progress", enqueue_live_progress)(
        run_id=control_run_id,
        importer="mrf-source-discovery",
        status="failed",
        **progress_dict,
    )
    if not failure_context_dict["emit_standalone_control_events"]:
        return
    discovery_override("_emit_discovery_control_event", _emit_discovery_control_event)(
        run_context_dict,
        status="failed",
        phase_detail="mrf source discovery failed",
        progress=progress_dict,
        metrics=discovery_attr("_discovery_control_metrics")(
            discovery_result,
            crawl_status="failed",
            crawl_run_id=run_context_dict["crawl_run_id"],
            run_mode=run_context_dict["run_mode"],
        ),
        error=error_dict,
        finished_at=finished_at,
        triggered_by=failure_context_dict["triggered_by"],
    )
    await discovery_override("_flush_discovery_control_events", _flush_discovery_control_events)(control_run_id)


async def _record_failed_discovery_state(failure_context_dict: dict[str, Any]) -> None:
    """Persist and publish terminal state for an already-announced discovery failure."""
    await discovery_override("_persist_failed_discovery_crawl_row", _persist_failed_discovery_crawl_row)(
        failure_context_dict
    )
    await discovery_override("_publish_failed_discovery_state", _publish_failed_discovery_state)(failure_context_dict)


@dataclass
class _DiscoveryCommandState:
    test_mode: bool
    provider: str | None
    limit: int | None
    source_entity_types: Any
    source_payer_query: str | None
    dry_run: bool
    check_urls: bool
    crawl: bool
    probe_files: bool
    file_probe_limit: int | None
    file_probe_types: Any
    file_probe_entity_types: Any
    file_probe_payer_query: str | None
    max_toc_bytes: int
    concurrency: int
    crawl_target_limit: int | None
    run_id: str | None
    retry_of_run_id: str | None
    mrf_discovery_root_run_id: str | None
    parsed_source_entity_types: tuple[str, ...] = field(init=False)
    parsed_source_payer_query: str | None = field(init=False)
    parsed_file_probe_types: tuple[str, ...] = field(init=False)
    parsed_file_probe_entity_types: tuple[str, ...] = field(init=False)
    parsed_file_probe_payer_query: str | None = field(init=False)
    providers: list[str] = field(init=False)
    bounded_limit: int | None = field(init=False)
    process_workers: int = field(init=False)
    target_concurrency: int = field(init=False)
    source_http_connection_limit: int = field(init=False)
    source_http_per_host_limit: int = field(init=False)
    result: DiscoveryResult = field(init=False)
    crawl_run_id: str = field(init=False)
    control_run_id: str = field(init=False)
    run_mode: str = field(init=False)
    run_params_dict: dict[str, Any] = field(init=False)
    run_context_dict: dict[str, Any] = field(init=False)
    emit_standalone_control_events: bool = field(init=False)
    retry_parent_run_id: str | None = field(init=False)
    checkpoint_root_run_id: str = field(init=False)
    checkpoint_store: DatabaseDiscoveryCheckpointStore = field(init=False)
    resumed_source_rows: list[dict[str, Any]] | None = field(init=False, default=None)
    recorded_failure_run_ids: set[str] = field(default_factory=set)
    needs_source_load: bool = field(init=False)


def _normalize_discovery_command_state(state: _DiscoveryCommandState) -> None:
    state.max_toc_bytes = state.max_toc_bytes or discovery_override("MAX_TOC_BYTES_DEFAULT", MAX_TOC_BYTES_DEFAULT)
    state.concurrency = max(1, int(state.concurrency or discovery_override("DEFAULT_CONCURRENCY", DEFAULT_CONCURRENCY)))
    state.crawl_target_limit = max(1, int(state.crawl_target_limit)) if state.crawl_target_limit else None
    state.parsed_source_entity_types = _parse_text_filter_values(state.source_entity_types)
    state.parsed_source_payer_query = _normalize_text_query(state.source_payer_query)
    state.file_probe_limit = max(1, int(state.file_probe_limit)) if state.file_probe_limit else None
    state.parsed_file_probe_types = _parse_file_probe_types(state.file_probe_types)
    state.parsed_file_probe_entity_types = _parse_text_filter_values(state.file_probe_entity_types)
    state.parsed_file_probe_payer_query = _normalize_text_query(state.file_probe_payer_query)
    state.providers = _parse_provider_list(state.provider, test_mode=state.test_mode)
    state.bounded_limit = max(1, int(state.limit)) if state.limit else (25 if state.test_mode else None)
    state.process_workers = (
        1 if state.test_mode or state.dry_run else _discovery_process_worker_count(state.concurrency)
    )
    state.target_concurrency = 1 if state.test_mode else _discovery_target_concurrency()


def _discovery_run_params(
    state: _DiscoveryCommandState,
    global_connection_limit: int,
    global_per_host_limit: int,
) -> dict[str, Any]:
    return {
        "test_mode": state.test_mode,
        "provider": state.provider,
        "limit": state.limit,
        "source_entity_types": list(state.parsed_source_entity_types),
        "source_payer_query": state.parsed_source_payer_query,
        "check_urls": state.check_urls,
        "crawl": state.crawl,
        "probe_files": state.probe_files,
        "file_probe_limit": state.file_probe_limit,
        "file_probe_types": list(state.parsed_file_probe_types),
        "file_probe_entity_types": list(state.parsed_file_probe_entity_types),
        "file_probe_payer_query": state.parsed_file_probe_payer_query,
        "max_toc_bytes": state.max_toc_bytes,
        "concurrency": state.concurrency,
        "crawl_target_limit": state.crawl_target_limit,
        "retry_of_run_id": state.retry_of_run_id,
        "mrf_discovery_root_run_id": state.mrf_discovery_root_run_id,
        "process_workers": state.process_workers,
        "target_concurrency": state.target_concurrency,
        "http_connection_limit": state.source_http_connection_limit,
        "http_per_host_limit": state.source_http_per_host_limit,
        "http_limit_scope": "shared_session" if state.process_workers == 1 else "per_process",
        "http_global_connection_budget": global_connection_limit,
        "http_global_per_host_budget": global_per_host_limit,
    }


def _initialize_discovery_command_context(state: _DiscoveryCommandState) -> None:
    global_connection_limit = _discovery_http_connection_limit(state.concurrency, state.target_concurrency)
    global_per_host_limit = _discovery_http_per_host_limit()
    state.source_http_connection_limit, state.source_http_per_host_limit = _discovery_process_http_limits(
        global_connection_limit,
        global_per_host_limit,
        state.process_workers,
    )
    state.result = DiscoveryResult(
        providers=state.providers,
        process_workers=state.process_workers,
    )
    started_at = discovery_override("_utc_now", _utc_now)()
    state.crawl_run_id = _id(
        "mrfcrawl",
        {
            "started_at": started_at.isoformat(),
            "providers": state.providers,
            "run_id": state.run_id,
        },
    )
    state.run_mode = _discovery_run_mode(
        crawl=state.crawl,
        check_urls=state.check_urls,
        probe_files=state.probe_files,
    )
    state.result.crawl_run_id = state.crawl_run_id
    state.control_run_id = state.run_id or state.crawl_run_id
    state.run_params_dict = _discovery_run_params(
        state,
        global_connection_limit,
        global_per_host_limit,
    )
    state.run_context_dict = {
        "crawl_run_id": state.crawl_run_id,
        "control_run_id": state.control_run_id,
        "providers": state.providers,
        "run_mode": state.run_mode,
        "started_at": started_at,
        "run_params": state.run_params_dict,
    }
    state.emit_standalone_control_events = bool(not state.dry_run and not state.run_id)


def _announce_discovery_run(state: _DiscoveryCommandState) -> None:
    if state.emit_standalone_control_events:
        discovery_override("_emit_discovery_control_event", _emit_discovery_control_event)(
            state.run_context_dict,
            status="running",
            phase_detail="loading source providers",
            progress={
                "unit": "providers",
                "done": 0,
                "total": len(state.providers),
                "pct": 0,
                "message": "loading source providers",
                "phase": "loading source providers",
            },
            triggered_by="direct_cli" if not state.run_id else None,
        )
    if state.control_run_id and not state.dry_run:
        discovery_override("enqueue_live_progress", enqueue_live_progress)(
            run_id=state.control_run_id,
            importer="mrf-source-discovery",
            status="running",
            phase="loading source providers",
            unit="providers",
            done=0,
            total=len(state.providers),
            message="loading source providers",
        )


async def _record_discovery_command_failure(state: _DiscoveryCommandState, exc: BaseException) -> None:
    if state.control_run_id in state.recorded_failure_run_ids:
        return
    state.recorded_failure_run_ids.add(state.control_run_id)
    finished_at = discovery_override("_utc_now", _utc_now)()
    message = str(exc).strip() or exc.__class__.__name__
    await discovery_override("_record_failed_discovery_state", _record_failed_discovery_state)(
        {
            "run_context_dict": state.run_context_dict,
            "result": state.result,
            "message": message,
            "error_dict": {"code": "source_discovery_failed", "message": message},
            "finished_at": finished_at,
            "emit_standalone_control_events": state.emit_standalone_control_events,
            "triggered_by": "direct_cli" if not state.run_id else None,
        }
    )


async def _initialize_discovery_persistence(state: _DiscoveryCommandState) -> None:
    state.retry_parent_run_id = str(state.retry_of_run_id or "").strip() or None
    requested_root_run_id = str(
        state.mrf_discovery_root_run_id or state.retry_parent_run_id or state.control_run_id
    ).strip()
    state.checkpoint_root_run_id = requested_root_run_id
    checkpoint_store_cls = discovery_override("DatabaseDiscoveryCheckpointStore", DatabaseDiscoveryCheckpointStore)
    state.checkpoint_store = checkpoint_store_cls()
    if not state.dry_run:
        try:
            active_db: Any = discovery_override("db", db)
            await discovery_override("init_db", init_db)(active_db, asyncio.get_event_loop())
            await discovery_override("ensure_database", ensure_database)(state.test_mode)
            await discovery_override("_ensure_catalog_tables", _ensure_catalog_tables)()
            pending_identity_errors = (
                await discovery_attr("_load_pending_identity_errors")(state.retry_parent_run_id)
                if state.retry_parent_run_id
                else []
            )
            state.result.errors.extend(pending_identity_errors)
            await discovery_attr("_persist_running_identity_errors")(state.run_context_dict, state.result)
            if state.retry_parent_run_id:
                state.resumed_source_rows = await state.checkpoint_store.resume_batch(
                    requested_root_run_id,
                    state.control_run_id,
                    state.retry_parent_run_id,
                )
                if state.resumed_source_rows is None:
                    state.checkpoint_root_run_id = state.control_run_id
        except BaseException as exc:  # pragma: no cover - re-raised after cleanup.
            await discovery_override("_record_discovery_command_failure", _record_discovery_command_failure)(state, exc)
            raise
    state.run_params_dict["mrf_discovery_root_run_id"] = state.checkpoint_root_run_id
    state.needs_source_load = bool(state.dry_run or state.check_urls or state.crawl or not state.probe_files)


async def _load_discovery_candidates(
    state: _DiscoveryCommandState,
) -> list[SourceCandidate]:
    candidates: list[SourceCandidate] = []
    if not state.needs_source_load or state.resumed_source_rows is not None:
        return candidates
    provider_load_limit = (
        None if state.parsed_source_entity_types or state.parsed_source_payer_query else state.bounded_limit
    )
    load_candidates = discovery_override("_load_candidates", _load_candidates)
    emit_progress = discovery_override("enqueue_live_progress", enqueue_live_progress)
    for index, provider_name in enumerate(state.providers):
        try:
            candidates.extend(
                await load_candidates(
                    provider_name,
                    test_mode=state.test_mode,
                    limit=provider_load_limit,
                )
            )
        except Exception as exc:
            state.result.errors.append({"provider": provider_name, "message": str(exc)})
        if state.control_run_id and not state.dry_run:
            emit_progress(
                run_id=state.control_run_id,
                importer="mrf-source-discovery",
                status="running",
                phase="loading source providers",
                unit="providers",
                done=index + 1,
                total=len(state.providers),
                message=f"loaded {index + 1}/{len(state.providers)} providers",
            )
    return candidates


def _filter_discovery_candidates(
    state: _DiscoveryCommandState, candidates: list[SourceCandidate]
) -> list[SourceCandidate]:
    candidates = _dedupe_candidates(candidates)
    if state.parsed_source_entity_types or state.parsed_source_payer_query:
        filtered_candidates: list[SourceCandidate] = []
        expansion_candidates: list[SourceCandidate] = []
        query_can_expand = bool(
            state.parsed_source_payer_query
            and sum(len(token) for token in _query_tokens(state.parsed_source_payer_query)) >= 3
        )
        for candidate in candidates:
            if _is_candidate_text_filter_match(
                candidate,
                entity_types=state.parsed_source_entity_types,
                payer_query=state.parsed_source_payer_query,
            ):
                filtered_candidates.append(candidate)
            elif query_can_expand and _is_candidate_query_expansion_supported(candidate):
                expansion_candidates.append(
                    _candidate_with_target_payer_query(candidate, state.parsed_source_payer_query or "")
                )
        candidates = _dedupe_candidates(filtered_candidates + _rank_query_expansion_candidates(expansion_candidates))
    candidates = [candidate for candidate in candidates if _has_candidate_catalog_source(candidate)]
    return candidates[: state.bounded_limit] if state.bounded_limit else candidates


async def _store_discovery_sources(
    state: _DiscoveryCommandState, candidates: list[SourceCandidate]
) -> list[dict[str, Any]]:
    ambiguous_code = discovery_override("SOURCE_IDENTITY_AMBIGUOUS", "mrf_discovery_source_identity_ambiguous")
    record_failure = discovery_override("_record_discovery_command_failure", _record_discovery_command_failure)
    if state.resumed_source_rows is None and any(error.get("code") != ambiguous_code for error in state.result.errors):
        provider_error = RuntimeError("MRF discovery provider loading failed; source set was not frozen")
        await record_failure(state, provider_error)
        raise provider_error
    if state.resumed_source_rows is None:
        current_identity_errors: list[dict[str, Any]] = []
        try:
            payer_rows, source_rows = await discovery_attr("_store_candidates")(
                candidates,
                discovery_run_id=state.control_run_id,
                identity_errors=current_identity_errors,
            )
        except BaseException as exc:  # pragma: no cover - re-raised after cleanup.
            await record_failure(state, exc)
            raise
        state.result.errors = current_identity_errors
        state.result.payers = len(payer_rows)
        if not source_rows and state.result.pending_identity_count:
            identity_error = ValueError(ambiguous_code)
            await record_failure(state, identity_error)
            raise identity_error
        return source_rows
    source_rows = state.resumed_source_rows
    state.result.candidates = len(source_rows) + state.result.pending_identity_count
    state.result.payers = len(
        {
            str(source_row.get("payer_id") or "").strip()
            for source_row in source_rows
            if str(source_row.get("payer_id") or "").strip()
        }
    )
    try:
        await discovery_override("_retag_sources_for_discovery_run", _retag_sources_for_discovery_run)(
            source_rows, state.control_run_id
        )
    except BaseException as exc:
        await record_failure(state, exc)
        raise
    return source_rows


async def _execute_discovery_source_work(state: _DiscoveryCommandState, source_rows: list[dict[str, Any]]) -> None:
    if not state.needs_source_load:
        return
    record_failure = discovery_override("_record_discovery_command_failure", _record_discovery_command_failure)
    try:
        await discovery_attr("_persist_running_identity_errors")(state.run_context_dict, state.result)
        source_batch_summary = await discovery_override(
            "_execute_discovery_source_batch", _execute_discovery_source_batch
        )(
            DiscoverySourceBatchContext(
                root_run_id=state.checkpoint_root_run_id,
                owner_run_id=state.control_run_id,
                source_records=source_rows,
                concurrency=state.concurrency,
                process_workers=state.process_workers,
                processing_options=DiscoverySourceProcessingOptions(
                    test_mode=state.test_mode,
                    check_urls=state.check_urls,
                    crawl=state.crawl,
                    observation_run_id=state.control_run_id,
                    max_toc_bytes=state.max_toc_bytes,
                    crawl_target_limit=state.crawl_target_limit,
                    target_concurrency=state.target_concurrency,
                    http_connection_limit=state.source_http_connection_limit,
                    http_per_host_limit=state.source_http_per_host_limit,
                ),
            ),
            state.checkpoint_store,
        )
    except BaseException as exc:
        source_batch_summary, source_rows = await discovery_override("finished_partial_batch", finished_partial_batch)(
            exc, state, source_rows, record_failure
        )
    state.result.source_batch_summary = source_batch_summary
    state.result.urls_checked = source_batch_summary.urls_checked
    state.result.plans = source_batch_summary.plans_discovered
    state.result.files = source_batch_summary.files_discovered
    if state.crawl and not state.test_mode:
        await discovery_override("refresh_catalog_paging_manifests", refresh_catalog_paging_manifests)(
            source_rows,
            source_discovery_run_id=state.control_run_id,
        )


async def _probe_discovery_files(
    state: _DiscoveryCommandState,
) -> list[dict[str, Any]]:
    if not state.probe_files:
        return []
    try:
        probe_observations, ok_count = await discovery_override("_probe_mrf_file_heads", _probe_mrf_file_heads)(
            file_types=state.parsed_file_probe_types,
            limit=state.file_probe_limit,
            entity_types=state.parsed_file_probe_entity_types,
            payer_query=state.parsed_file_probe_payer_query,
            run_id=state.control_run_id,
            progress_run_id=state.control_run_id,
            concurrency=state.concurrency,
        )
    except BaseException as exc:
        await discovery_override("_record_discovery_command_failure", _record_discovery_command_failure)(state, exc)
        raise
    state.result.files_probed = len(probe_observations)
    state.result.file_probe_ok = ok_count
    state.result.urls_checked += len(probe_observations)
    return probe_observations


async def _persist_discovery_success(
    state: _DiscoveryCommandState, observations: list[dict[str, Any]]
) -> tuple[str, dt.datetime, int]:
    crawl_status = "succeeded" if not state.result.errors else "succeeded_with_errors"
    finished_at = discovery_override("_utc_now", _utc_now)()
    bytes_streamed = sum(int(observation.get("content_length") or 0) for observation in observations)
    if state.result.source_batch_summary is not None:
        bytes_streamed += state.result.source_batch_summary.bytes_streamed
    try:
        await discovery_override("push_objects", push_objects)(
            [
                _discovery_crawl_run_row(
                    state.run_context_dict,
                    status=crawl_status,
                    result=state.result,
                    finished_at=finished_at,
                    bytes_streamed=bytes_streamed,
                    error_dicts=state.result.errors,
                )
            ],
            MRFCrawlRun,
            rewrite=True,
            use_copy=False,
        )
    except BaseException as exc:  # pragma: no cover - re-raised after cleanup.
        await discovery_override("_record_discovery_command_failure", _record_discovery_command_failure)(state, exc)
        raise
    return crawl_status, finished_at, bytes_streamed


async def _publish_discovery_success(
    state: _DiscoveryCommandState,
    crawl_status: str,
    finished_at: dt.datetime,
    bytes_streamed: int,
) -> None:
    if not state.control_run_id:
        return
    discovery_override("enqueue_live_progress", enqueue_live_progress)(
        run_id=state.control_run_id,
        importer="mrf-source-discovery",
        status="succeeded",
        phase="mrf source discovery complete",
        unit="sources",
        done=state.result.sources,
        total=state.result.sources,
        pct=100,
        message="mrf source discovery complete",
    )
    if state.emit_standalone_control_events:
        discovery_override("_emit_discovery_control_event", _emit_discovery_control_event)(
            state.run_context_dict,
            status=_control_status_from_crawl_status(crawl_status),
            phase_detail="mrf source discovery complete",
            progress={
                "unit": "sources",
                "done": state.result.sources,
                "total": state.result.sources,
                "pct": 100,
                "message": "mrf source discovery complete",
                "phase": "mrf source discovery complete",
            },
            metrics=discovery_attr("_discovery_control_metrics")(
                state.result,
                crawl_status=crawl_status,
                crawl_run_id=state.crawl_run_id,
                run_mode=state.run_mode,
                bytes_streamed=bytes_streamed,
            ),
            finished_at=finished_at,
        )
        await discovery_override("_flush_discovery_control_events", _flush_discovery_control_events)(
            state.control_run_id
        )


async def _execute_discovery_command(state: _DiscoveryCommandState) -> dict[str, Any]:
    discovery_override("_normalize_discovery_command_state", _normalize_discovery_command_state)(state)
    discovery_override("_initialize_discovery_command_context", _initialize_discovery_command_context)(state)
    discovery_override("_announce_discovery_run", _announce_discovery_run)(state)
    await discovery_override("_initialize_discovery_persistence", _initialize_discovery_persistence)(state)
    loaded_candidates = await discovery_override("_load_discovery_candidates", _load_discovery_candidates)(state)
    candidates = discovery_override("_filter_discovery_candidates", _filter_discovery_candidates)(
        state, loaded_candidates
    )
    state.result.candidates = len(candidates)
    if state.dry_run:
        state.result.payers = len({_clean_text(candidate.payer_name).lower() for candidate in candidates})
        state.result.sources = len(
            [candidate for candidate in candidates if candidate.index_url or candidate.human_url]
        )
        return state.result.as_dict()
    source_rows = await discovery_override("_store_discovery_sources", _store_discovery_sources)(state, candidates)
    if (
        state.needs_source_load
        and not source_rows
        and state.bounded_limit is None
        and not state.parsed_source_entity_types
        and not state.parsed_source_payer_query
    ):
        empty_source_error = RuntimeError("unbounded MRF discovery resolved an empty source set")
        await discovery_override("_record_discovery_command_failure", _record_discovery_command_failure)(
            state, empty_source_error
        )
        raise empty_source_error
    state.result.sources = len(source_rows)
    await discovery_override("_execute_discovery_source_work", _execute_discovery_source_work)(state, source_rows)
    observations = await discovery_override("_probe_discovery_files", _probe_discovery_files)(state)
    crawl_status, finished_at, bytes_streamed = await discovery_override(
        "_persist_discovery_success", _persist_discovery_success
    )(state, observations)
    await discovery_override("_publish_discovery_success", _publish_discovery_success)(
        state, crawl_status, finished_at, bytes_streamed
    )
    return state.result.as_dict()
