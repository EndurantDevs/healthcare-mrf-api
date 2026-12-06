# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Per-collection predecessor carry-forward (Step 2) and _lastUpdated delta acquisition (Step 3)."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from db.plan_release_storage import storage_relation
from process.provider_directory_bulk_prepare import persist_prepared_rows
from process.provider_directory_fetch_types import ResourceFetchResult
from process.provider_directory_incremental_baseline import (
    MAX_DELTA_ROWS,
    normalize_utc_timestamp,
)
from process.provider_directory_incremental_probe import (
    CollectionIncrementalPlan,
    IncumbentEditionState,
    SourceGroupIncrementalPlan,
    build_count_probe_url,
    build_delta_start_url,
)
from process.provider_directory_time_partition_primitives import (
    format_utc_instant,
    parse_utc_instant,
)

CARRY_FORWARD_BATCH_SIZE = 2_000
EXISTENCE_CHECK_CHUNK_SIZE = 5_000


def _decoded_payload_dict(raw_payload: Any) -> dict[str, Any]:
    if isinstance(raw_payload, str):
        parsed_map = json.loads(raw_payload)
        if not isinstance(parsed_map, dict):
            raise RuntimeError("provider_directory_incremental_payload_invalid")
        return parsed_map
    if isinstance(raw_payload, Mapping):
        return dict(raw_payload)
    raise RuntimeError("provider_directory_incremental_payload_invalid")


@dataclass(frozen=True)
class _CarryForwardTarget:
    dataset_id: str
    resource_hash_contract: str
    target_projection_as_of: str | None
    incumbent_projection_as_of: str | None
    excluded_ids: set[str] | None = None


def _prepare_carried_forward_batch(
    directory: Any,
    model: type,
    resource_type: str,
    source_rows: list[Mapping[str, Any]],
    carry_target: _CarryForwardTarget,
) -> list[dict[str, Any]]:
    """Adapt immutable predecessor rows to the target dataset_id."""
    _ = model
    needs_practitioner_reprojection = bool(
        resource_type == "Practitioner"
        and directory.is_semantic_resource_hash_contract(carry_target.resource_hash_contract)
        and carry_target.target_projection_as_of is not None
        and carry_target.target_projection_as_of != carry_target.incumbent_projection_as_of
    )
    if needs_practitioner_reprojection:
        raise RuntimeError("provider_directory_practitioner_reprojection_requires_full_scan")
    prepared_items: list[dict[str, Any]] = []
    for raw_entry in source_rows:
        resource_id = str(raw_entry["resource_id"])
        if carry_target.excluded_ids is not None and resource_id in carry_target.excluded_ids:
            continue
        payload_by_field = _decoded_payload_dict(raw_entry["payload_json"])
        prepared_items.append(
            {
                "dataset_id": carry_target.dataset_id,
                "resource_type": resource_type,
                "resource_id": resource_id,
                "payload_hash": str(raw_entry["payload_hash"]),
                "payload_json": payload_by_field,
                "acquired_resource_sha256": raw_entry.get("acquired_resource_sha256"),
            }
        )
    return prepared_items


async def _fetch_incumbent_keyset_page(
    directory: Any,
    incumbent: IncumbentEditionState,
    resource_type: str,
    after_resource_id: str,
) -> list[dict[str, Any]]:
    """Read one ordered page of immutable predecessor resources outside source_transaction."""
    from process.provider_directory_compact_edition import compact_edition_page, compact_edition_tables
    from process.provider_directory_generic_candidate import COPY_MAX_BYTES
    from process.provider_directory_projection_stage import _copy_driver

    async with directory.db.transaction() as session:
        connection = await _copy_driver(session)
        compact_tables = (
            await compact_edition_tables(connection, incumbent.schema_name) if incumbent.is_named_edition else None
        )
        if compact_tables is not None:
            compact_rows = await compact_edition_page(
                connection,
                compact_tables,
                incumbent.dataset_id,
                resource_types=(resource_type,),
                after=(resource_type, after_resource_id),
                page_rows=CARRY_FORWARD_BATCH_SIZE,
                page_bytes=COPY_MAX_BYTES // 2,
            )
            return [dict(entry) for entry in compact_rows if entry["resource_type"] == resource_type]
        relation_sql = storage_relation(incumbent.schema_name, "provider_directory_dataset_resource")
        raw_rows = await connection.fetch(
            f"SELECT resource_id, payload_hash, payload_json, acquired_resource_sha256 "
            f"FROM {relation_sql} "
            'WHERE dataset_id = $1 AND resource_type = $2 AND resource_id COLLATE "C" > $3 '
            'ORDER BY resource_id COLLATE "C" ASC LIMIT $4',
            incumbent.dataset_id,
            resource_type,
            after_resource_id,
            CARRY_FORWARD_BATCH_SIZE,
        )
        return [dict(entry) for entry in raw_rows]


async def _count_existing_incumbent_ids(
    directory: Any,
    incumbent: IncumbentEditionState,
    resource_type: str,
    candidate_ids: set[str],
) -> int:
    """Count how many delta resource_ids already existed in the serving predecessor edition."""
    from process.provider_directory_compact_edition import compact_edition_tables
    from process.provider_directory_projection_stage import _copy_driver

    if not candidate_ids:
        return 0
    ordered_ids = sorted(candidate_ids)
    matched_total = 0
    async with directory.db.transaction() as session:
        connection = await _copy_driver(session)
        compact_tables = (
            await compact_edition_tables(connection, incumbent.schema_name) if incumbent.is_named_edition else None
        )
        relation_sql = (
            compact_tables.relation("aliases")
            if compact_tables is not None
            else storage_relation(incumbent.schema_name, "provider_directory_dataset_resource")
        )
        for offset in range(0, len(ordered_ids), EXISTENCE_CHECK_CHUNK_SIZE):
            chunk_ids = ordered_ids[offset : offset + EXISTENCE_CHECK_CHUNK_SIZE]
            chunk_count = await connection.fetchval(
                f"SELECT count(*)::bigint FROM {relation_sql} "
                "WHERE dataset_id = $1 AND resource_type = $2 AND resource_id = ANY($3::varchar[])",
                incumbent.dataset_id,
                resource_type,
                chunk_ids,
            )
            matched_total += int(chunk_count or 0)
    return matched_total


async def _stream_predecessor_slice_into_candidate(
    directory: Any,
    runner: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    incumbent: IncumbentEditionState,
    *,
    excluded_ids: set[str] | None = None,
) -> int:
    """Copy predecessor rows for one collection into candidate staging via persist_prepared_rows."""
    model = directory.RESOURCE_MODELS_BY_TYPE[resource_type]
    target_dataset_id = str(source_by_field.get("_endpoint_dataset_id") or "")
    if not target_dataset_id:
        raise RuntimeError("provider_directory_incremental_dataset_id_required")
    resource_hash_contract = str(source_by_field.get("_resource_hash_contract") or incumbent.resource_hash_contract)
    target_as_of = source_by_field.get("_semantic_projection_as_of")
    carry_target = _CarryForwardTarget(
        dataset_id=target_dataset_id,
        resource_hash_contract=resource_hash_contract,
        target_projection_as_of=target_as_of if isinstance(target_as_of, str) else None,
        incumbent_projection_as_of=incumbent.semantic_projection_as_of,
        excluded_ids=excluded_ids,
    )
    cursor_id = ""
    carried_count = 0
    while True:
        await directory._raise_if_resource_import_cancelled(runner.options.cancel_ctx, runner.options.cancel_task)
        page_entries = await _fetch_incumbent_keyset_page(directory, incumbent, resource_type, cursor_id)
        if not page_entries:
            break
        cursor_id = str(page_entries[-1]["resource_id"])
        prepared_rows = _prepare_carried_forward_batch(directory, model, resource_type, page_entries, carry_target)
        if prepared_rows:
            await persist_prepared_rows(
                directory,
                prepared_rows,
                dataset_id=target_dataset_id,
                resource_hash_contract=resource_hash_contract,
                semantic_projection_as_of=target_as_of if isinstance(target_as_of, str) else None,
            )
            carried_count += len(prepared_rows)
    return carried_count


async def _prepare_bound_checkpoint_before_staging(
    directory: Any,
    runner: Any,
    source_by_field: Mapping[str, Any],
    resource_type: str,
) -> str:
    """Inspect or initialize a bound pagination checkpoint; return 'complete', 'fallback', or 'ready'."""
    checkpoint_ctx = source_by_field.get("_pagination_checkpoint_context")
    if checkpoint_ctx is None or not directory._has_bound_resource_scan_checkpoint(source_by_field, checkpoint_ctx):
        return "ready"
    existing_cp = await directory._fetch_pagination_checkpoint(checkpoint_ctx, resource_type)
    if existing_cp and existing_cp.get("state") == "active":
        if int(existing_cp.get("pages_processed") or 0) > 0 or int(existing_cp.get("rows_processed") or 0) > 0:
            return "fallback"
    page_count = directory._source_full_refresh_page_count(dict(source_by_field), runner.options.page_count, 0, 0)
    start_url = (
        directory._resource_start_url(dict(source_by_field), resource_type, page_count=page_count) or resource_type
    )
    resume_state = await directory._load_or_initialize_pagination_checkpoint(checkpoint_ctx, resource_type, start_url)
    if getattr(resume_state, "already_complete", False):
        return "complete"
    if (
        int(getattr(resume_state, "pages_processed", 0) or 0) > 0
        or int(getattr(resume_state, "rows_processed", 0) or 0) > 0
    ):
        return "fallback"
    return "ready"


async def _mark_checkpoint_complete_if_bound(
    directory: Any,
    source_by_field: Mapping[str, Any],
    resource_type: str,
    *,
    pages_processed: int,
    rows_processed: int,
) -> None:
    checkpoint_ctx = source_by_field.get("_pagination_checkpoint_context")
    if checkpoint_ctx is None or not directory._has_bound_resource_scan_checkpoint(source_by_field, checkpoint_ctx):
        return
    await directory._save_pagination_checkpoint(
        checkpoint_ctx,
        resource_type,
        next_url=None,
        pages_processed=pages_processed,
        rows_processed=rows_processed,
        recent_url_hashes=[],
        completeness={},
    )


def _reused_collection_result(
    model: type,
    rows_fetched: int,
    rows_written: int,
    plan_entry: CollectionIncrementalPlan,
    incumbent: IncumbentEditionState,
) -> ResourceFetchResult:
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=rows_fetched,
        rows_written=rows_written,
        pages_fetched=0,
        complete=True,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=False,
        error=None,
        fetch_mode="reused_predecessor",
        fetch_diagnostic={
            "incremental_baseline_entry": dict(plan_entry.prior_baseline_by_field),
            "prior_full_scan_completed_at": incumbent.baseline_by_key.get("full_scan_completed_at"),
        },
    )


async def execute_reused_collection(
    directory: Any,
    runner: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    plan_entry: CollectionIncrementalPlan,
    incumbent: IncumbentEditionState,
) -> ResourceFetchResult | None:
    """Carry forward an unchanged collection from the serving predecessor without HTTP downloads."""
    model = directory.RESOURCE_MODELS_BY_TYPE[resource_type]
    expected_count = int(incumbent.resource_counts_by_type.get(resource_type, 0))
    cp_status = await _prepare_bound_checkpoint_before_staging(directory, runner, source_by_field, resource_type)
    if cp_status == "complete":
        return _reused_collection_result(model, expected_count, 0, plan_entry, incumbent)
    if cp_status == "fallback":
        return None
    carried_count = 0
    if expected_count > 0:
        carried_count = await _stream_predecessor_slice_into_candidate(
            directory, runner, source_by_field, resource_type, incumbent
        )
    if carried_count != expected_count:
        raise RuntimeError(
            f"provider_directory_incremental_reuse_count_mismatch:{resource_type}:{carried_count}:{expected_count}"
        )
    await _mark_checkpoint_complete_if_bound(
        directory,
        source_by_field,
        resource_type,
        pages_processed=0,
        rows_processed=carried_count,
    )
    return _reused_collection_result(model, carried_count, carried_count, plan_entry, incumbent)


def _summarize_delta_rows(
    delta_entries: list[dict[str, Any]],
    prior_max_lu: str | None,
    *,
    delta_since: str | None = None,
) -> tuple[dict[str, dict[str, Any]], int, str | None, int | None]:
    deduped_by_id: dict[str, dict[str, Any]] = {}
    parsed_lu_by_id: dict[str, dt.datetime] = {}
    missing_lu_count = 0
    max_dt = parse_utc_instant(prior_max_lu) if prior_max_lu else None
    has_advanced_max = False
    for row_by_field in delta_entries:
        resource_id = str(row_by_field.get("resource_id") or "").strip()
        if not resource_id:
            continue
        fhir_meta = row_by_field.get("fhir_meta")
        raw_lu = fhir_meta.get("lastUpdated") if isinstance(fhir_meta, Mapping) else None
        norm_lu = normalize_utc_timestamp(raw_lu)
        if norm_lu is None:
            missing_lu_count += 1
            if resource_id not in deduped_by_id:
                deduped_by_id[resource_id] = row_by_field
            continue
        parsed_dt = parse_utc_instant(norm_lu)
        prev_row_dt = parsed_lu_by_id.get(resource_id)
        if prev_row_dt is None or parsed_dt >= prev_row_dt:
            deduped_by_id[resource_id] = row_by_field
            parsed_lu_by_id[resource_id] = parsed_dt
        if max_dt is None or parsed_dt > max_dt:
            max_dt = parsed_dt
            has_advanced_max = True
    covers_merged_max = max_dt is not None and (
        has_advanced_max or (delta_since is not None and parse_utc_instant(delta_since) <= max_dt)
    )
    at_max_raw = sum(1 for dt_val in parsed_lu_by_id.values() if dt_val == max_dt) if covers_merged_max else 0
    at_max_count = at_max_raw if covers_merged_max and at_max_raw > 0 else None
    return deduped_by_id, missing_lu_count, (format_utc_instant(max_dt) if max_dt is not None else None), at_max_count


async def _fetch_verified_delta_window(
    directory: Any,
    runner: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    plan_entry: CollectionIncrementalPlan,
) -> tuple[ResourceFetchResult, str] | None:
    if not plan_entry.delta_since or plan_entry.expected_bundle_total is None:
        return None
    checkpoint_ctx = source_by_field.get("_pagination_checkpoint_context")
    if checkpoint_ctx is not None and directory._has_bound_resource_scan_checkpoint(source_by_field, checkpoint_ctx):
        if await directory._fetch_pagination_checkpoint(checkpoint_ctx, resource_type):
            return None
    page_count = directory._source_full_refresh_page_count(source_by_field, runner.options.page_count, 0, 0)
    base_start_url = directory._resource_start_url(source_by_field, resource_type, page_count=page_count)
    endpoint_field = directory.RESOURCE_ENDPOINT_FIELDS.get(resource_type)
    if not base_start_url or not endpoint_field:
        return None
    delta_url = build_delta_start_url(base_start_url, ge_last_updated=plan_entry.delta_since)
    delta_source_by_field = {**source_by_field, endpoint_field: delta_url, "_pagination_checkpoint_context": None}
    delta_fetch = await directory._fetch_resource_rows(
        delta_source_by_field,
        resource_type,
        per_resource_limit=MAX_DELTA_ROWS,
        page_limit=0,
        page_count=page_count,
        timeout=runner.options.timeout,
        run_id=runner.options.run_id,
        row_batch_handler=None,
        retain_rows=True,
        cancel_ctx=runner.options.cancel_ctx,
        cancel_task=runner.options.cancel_task,
        bulk_export=False,
        pagination_checkpoint=None,
        deferred_materialization=runner.options.deferred_materialization,
    )
    if (
        delta_fetch is None
        or not delta_fetch.complete
        or delta_fetch.error
        or delta_fetch.is_bounded
        or delta_fetch.row_limit_reached
    ):
        return None
    return delta_fetch, base_start_url


@dataclass(frozen=True)
class _DeltaMergeStats:
    post_total: int
    written_delta: int
    carried_count: int
    delta_count: int
    delta_new_ids: int
    merged_max_lu: str
    at_max_count: int | None = None


def _build_delta_result(
    model: type,
    delta_fetch: ResourceFetchResult,
    merge_stats: _DeltaMergeStats,
    prior_full_scan_at: Any = None,
) -> ResourceFetchResult:
    updated_baseline_by_field: dict[str, Any] = {
        "mode": "rest_last_updated",
        "raw_count": merge_stats.post_total,
        "bundle_total": merge_stats.post_total,
        "max_last_updated": merge_stats.merged_max_lu,
        "missing_last_updated_count": 0,
        "id_is_raw_fhir_id": True,
    }
    if merge_stats.at_max_count is not None and merge_stats.at_max_count > 0:
        updated_baseline_by_field["at_max_last_updated_count"] = merge_stats.at_max_count
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=merge_stats.post_total,
        rows_written=merge_stats.written_delta + merge_stats.carried_count,
        pages_fetched=delta_fetch.pages_fetched,
        complete=True,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=False,
        error=None,
        fetch_mode="incremental_delta",
        source_fetch_elapsed_ms=delta_fetch.source_fetch_elapsed_ms,
        stream_write_elapsed_seconds=delta_fetch.stream_write_elapsed_seconds,
        fetch_diagnostic={
            "incremental_baseline_entry": updated_baseline_by_field,
            "prior_full_scan_completed_at": prior_full_scan_at,
            "delta_rows_fetched": merge_stats.delta_count,
            "delta_new_ids": merge_stats.delta_new_ids,
            "carried_forward_rows": merge_stats.carried_count,
        },
    )


def _resolved_at_max_count(
    prior_by_field: Mapping[str, Any],
    prior_max_lu: str | None,
    merged_max_lu: str,
    new_at_max: int | None,
) -> int | None:
    if new_at_max is not None:
        return new_at_max
    prior_at_max = prior_by_field.get("at_max_last_updated_count")
    return prior_at_max if merged_max_lu == prior_max_lu and type(prior_at_max) is int else None


@dataclass(frozen=True)
class _PostDeltaFenceContext:
    base_start_url: str
    merged_max_lu: str
    delta_count: int
    timeout: int


async def _verify_post_delta_source_fence(
    directory: Any,
    source_by_field: dict[str, Any],
    plan_entry: CollectionIncrementalPlan,
    fence_ctx: _PostDeltaFenceContext,
) -> int | None:
    from process.provider_directory_incremental_probe import _fetch_bundle_count

    post_total = await _fetch_bundle_count(
        directory, source_by_field, build_count_probe_url(fence_ctx.base_start_url), fence_ctx.timeout
    )
    if post_total is None or post_total != plan_entry.expected_bundle_total:
        return None
    post_gt = await _fetch_bundle_count(
        directory,
        source_by_field,
        build_count_probe_url(fence_ctx.base_start_url, gt_last_updated=fence_ctx.merged_max_lu),
        fence_ctx.timeout,
    )
    if post_gt != 0 or not plan_entry.delta_since:
        return None
    post_ge = await _fetch_bundle_count(
        directory,
        source_by_field,
        build_count_probe_url(fence_ctx.base_start_url, ge_last_updated=plan_entry.delta_since),
        fence_ctx.timeout,
    )
    return post_total if post_ge == fence_ctx.delta_count else None


async def _verified_delta_new_ids(
    directory: Any,
    incumbent: IncumbentEditionState,
    resource_type: str,
    delta_ids: set[str],
    post_total: int,
) -> int | None:
    existing_count = await _count_existing_incumbent_ids(directory, incumbent, resource_type, delta_ids)
    delta_new_ids = len(delta_ids) - existing_count
    prev_raw_count = int(incumbent.resource_counts_by_type.get(resource_type, 0))
    return delta_new_ids if prev_raw_count + delta_new_ids == post_total else None


@dataclass(frozen=True)
class _DeltaPersistSpec:
    resource_type: str
    deduped_by_id: dict[str, dict[str, Any]]
    post_total: int
    pages_fetched: int


async def _persist_delta_and_predecessor_rows(
    directory: Any,
    runner: Any,
    source_by_field: dict[str, Any],
    incumbent: IncumbentEditionState,
    spec: _DeltaPersistSpec,
) -> tuple[int, int]:
    """Write delta rows, carry forward remaining predecessor rows, and finalize any bound checkpoint."""
    model = directory.RESOURCE_MODELS_BY_TYPE[spec.resource_type]
    ordered_delta_entries = [spec.deduped_by_id[rid] for rid in sorted(spec.deduped_by_id)]
    written_delta = await runner.persist_rows(model, ordered_delta_entries) if ordered_delta_entries else 0
    delta_ids = set(spec.deduped_by_id)
    carried_count = await _stream_predecessor_slice_into_candidate(
        directory, runner, source_by_field, spec.resource_type, incumbent, excluded_ids=delta_ids
    )
    if carried_count + len(delta_ids) != spec.post_total:
        raise RuntimeError(
            f"provider_directory_incremental_delta_total_mismatch:{spec.resource_type}:"
            f"{carried_count + len(delta_ids)}:{spec.post_total}"
        )
    await _mark_checkpoint_complete_if_bound(
        directory,
        source_by_field,
        spec.resource_type,
        pages_processed=spec.pages_fetched,
        rows_processed=spec.post_total,
    )
    return written_delta, carried_count


async def try_execute_delta_collection(
    directory: Any,
    runner: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
    plan_entry: CollectionIncrementalPlan,
    incumbent: IncumbentEditionState,
) -> ResourceFetchResult | None:
    """Attempt bounded _lastUpdated delta acquisition; return None to fall back cleanly to full scan."""
    fetched_pair = await _fetch_verified_delta_window(directory, runner, source_by_field, resource_type, plan_entry)
    if fetched_pair is None:
        return None
    delta_fetch, base_start_url = fetched_pair
    prior_max_lu = normalize_utc_timestamp(plan_entry.prior_baseline_by_field.get("max_last_updated"))
    deduped_by_id, missing_lu, merged_max_lu, new_at_max = _summarize_delta_rows(
        delta_fetch.rows, prior_max_lu, delta_since=plan_entry.delta_since
    )
    if missing_lu > 0 or merged_max_lu is None:
        return None
    delta_ids = set(deduped_by_id)
    post_total = await _verify_post_delta_source_fence(
        directory,
        source_by_field,
        plan_entry,
        _PostDeltaFenceContext(base_start_url, merged_max_lu, len(delta_ids), runner.options.timeout),
    )
    if post_total is None:
        return None
    delta_new_ids = await _verified_delta_new_ids(directory, incumbent, resource_type, delta_ids, post_total)
    if delta_new_ids is None:
        return None
    if await _prepare_bound_checkpoint_before_staging(directory, runner, source_by_field, resource_type) != "ready":
        return None
    written_delta, carried_count = await _persist_delta_and_predecessor_rows(
        directory,
        runner,
        source_by_field,
        incumbent,
        _DeltaPersistSpec(resource_type, deduped_by_id, post_total, delta_fetch.pages_fetched),
    )
    at_max_count = _resolved_at_max_count(plan_entry.prior_baseline_by_field, prior_max_lu, merged_max_lu, new_at_max)
    return _build_delta_result(
        directory.RESOURCE_MODELS_BY_TYPE[resource_type],
        delta_fetch,
        _DeltaMergeStats(
            post_total, written_delta, carried_count, len(delta_ids), delta_new_ids, merged_max_lu, at_max_count
        ),
        prior_full_scan_at=incumbent.baseline_by_key.get("full_scan_completed_at"),
    )


async def maybe_execute_incremental_collection(
    directory: Any,
    runner: Any,
    source_by_field: dict[str, Any],
    resource_type: str,
) -> ResourceFetchResult | None:
    """Dispatch Step 2 reuse or Step 3 delta when an incremental group plan is attached."""
    group_plan = source_by_field.get("_incremental_group_plan")
    if not isinstance(group_plan, SourceGroupIncrementalPlan):
        return None
    plan_entry = group_plan.plans_by_resource.get(resource_type)
    if plan_entry is None or plan_entry.mode == "full":
        return None
    if plan_entry.mode == "reuse":
        return await execute_reused_collection(
            directory, runner, source_by_field, resource_type, plan_entry, group_plan.incumbent
        )
    if plan_entry.mode == "delta":
        return await try_execute_delta_collection(
            directory, runner, source_by_field, resource_type, plan_entry, group_plan.incumbent
        )
    return None
