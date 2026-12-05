# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Network discovery, national BlueCard cover selection, partition planning, and compact-v2 pre-prep for BCBSM."""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import time
from dataclasses import dataclass
from typing import Any

from process import provider_directory_bcbs_mi as bcbs_mi

_LOGGER = logging.getLogger(__name__)
_ORG_MAX_CEILING_MULTIPLIER = 160
_OA_MAX_CEILING_MULTIPLIER = 320
_ROLE_MAX_CEILING_MULTIPLIER = 640
_BINARY_PROBE_STEPS = 4
_COMPACT_V2_CHUNK_ROWS = 4_096
_PREWARM_CURSOR_PREFETCH = 16_384
_PREWARM_MAX_SECONDS = 30.0
_HEALTHSPARQ_NETWORK_PREFIX = f"{bcbs_mi.HEALTHSPARQ_PREFIX}network-"
_HEALTHSPARQ_INSURER_PREFIX = f"{bcbs_mi.HEALTHSPARQ_PREFIX}insurer-"
_HEALTHSPARQ_BCBSA_NETWORK_PREFIX = f"{bcbs_mi.HEALTHSPARQ_PREFIX}network-BCBSA"
_UNSUPPORTED_DISCOVERY_STATUSES = frozenset({400, 404, 422})
_MI_CLUSTER_RANK_BY_ID: dict[str, int] = {
    network_id: idx for idx, network_id in enumerate(bcbs_mi.BCBSMI_REMAINDER_CLUSTER_ORDER)
}


def resource_key_digest(resource_type: str, resource_id: str) -> int:
    """Return a compact 96-bit digest key so dedup scales to 25M+ rows without memory overflow."""
    raw_bytes = hashlib.blake2b(f"{resource_type}\0{resource_id}".encode(), digest_size=12).digest()
    return int.from_bytes(raw_bytes, "little")


async def _load_persisted_digests(
    runner: Any,
    dataset_id: str,
    committed_ids: set[int],
    *,
    max_cache: int,
) -> int:
    """Stream active candidate resource keys under a short non-blocking KEY SHARE read."""
    from process.provider_directory_generic_source_policy import source_owner_transaction, source_transaction
    from process.provider_directory_generic_source_storage import (
        _locked,
        _transition_observation_relation,
        _verify_tables,
        resolve_existing_source_candidate,
    )

    if len(committed_ids) >= max_cache or runner.stop_event.is_set():
        return 0
    before_count = len(committed_ids)
    scanned_count = 0
    directory = runner.directory
    async with source_transaction(directory.db):
        candidate = await resolve_existing_source_candidate(directory.db, directory, dataset_id)
        async with source_owner_transaction(directory.db) as publisher:
            connection, policy = publisher.connection, publisher.policy
            binding_by_field = await _locked(
                connection, policy, candidate.identity, phases=("loading", "prepared"), lock="KEY SHARE"
            )
            ordinal = int(binding_by_field.get("ordinal") or 0)
            if ordinal <= 0:
                return 0
            await _verify_tables(connection, policy, binding_by_field)
            observation_table = _transition_observation_relation(policy, binding_by_field)
            resets_by_type = binding_by_field.get("resets") or {}
            query = (
                f"SELECT resource_type, resource_id FROM {observation_table} "
                "WHERE dataset_id=$1 AND batch_ordinal<=$2 "
                "AND batch_ordinal>greatest($3::bigint,coalesce(($4::jsonb->>resource_type)::bigint,0)) "
                "AND resource_type=ANY($5::text[])"
            )
            async for entry in connection.cursor(
                query,
                dataset_id,
                ordinal,
                int(resets_by_type.get("*", 0) or 0),
                json.dumps(resets_by_type),
                list(bcbs_mi.RESOURCES),
                prefetch=_PREWARM_CURSOR_PREFETCH,
            ):
                if len(committed_ids) >= max_cache or runner.stop_event.is_set():
                    break
                committed_ids.add(resource_key_digest(entry["resource_type"], entry["resource_id"]))
                scanned_count += 1
                if runner.request.cancel_ctx is not None and scanned_count % _PREWARM_CURSOR_PREFETCH == 0:
                    await directory._raise_if_resource_import_cancelled(
                        runner.request.cancel_ctx, runner.request.cancel_task
                    )
    return len(committed_ids) - before_count


def _prewarm_timeout_seconds(runner: Any) -> float | None:
    """Return bounded prewarm timeout capped by the remaining scan deadline budget."""
    if runner.request.deadline_at is None:
        return _PREWARM_MAX_SECONDS
    remaining = runner.request.deadline_at - time.monotonic()
    return min(_PREWARM_MAX_SECONDS, remaining) if remaining > 0 else None


def _prewarm_cancel_errors(directory: Any) -> tuple[type[BaseException], ...]:
    return tuple(
        err_type
        for err_type in (
            getattr(directory, "ImportCancelledError", None),
            getattr(directory, "ResourceImportControlPlaneFailure", None),
        )
        if isinstance(err_type, type) and issubclass(err_type, BaseException)
    )


async def prewarm_committed_ids(runner: Any, *, max_cache: int) -> int:
    """Pre-load already-persisted candidate digests once per process within the remaining scan budget."""
    if runner.runtime.is_committed_ids_prewarmed or runner.stop_event.is_set():
        return 0
    if runner.fast_path is None or not runner.directory.is_source_storage_required():
        runner.runtime.is_committed_ids_prewarmed = True
        return 0
    timeout_seconds = _prewarm_timeout_seconds(runner)
    if timeout_seconds is None:
        return 0
    if runner.request.cancel_ctx is not None:
        await runner.directory._raise_if_resource_import_cancelled(
            runner.request.cancel_ctx, runner.request.cancel_task
        )
    runner.runtime.is_committed_ids_prewarmed = True
    started_at = time.monotonic()
    before_count = len(runner.runtime.committed_ids)
    cancel_errors = _prewarm_cancel_errors(runner.directory)
    try:
        async with asyncio.timeout(timeout_seconds):
            await _load_persisted_digests(
                runner, runner.fast_path.dataset_id, runner.runtime.committed_ids, max_cache=max_cache
            )
    except TimeoutError:
        _LOGGER.warning(
            "BCBSM resume dedup prewarm timed out after %.2fs (retained %s digests): dataset=%s",
            max(0.0, time.monotonic() - started_at),
            len(runner.runtime.committed_ids) - before_count,
            runner.fast_path.dataset_id,
        )
    except Exception as exc:
        if cancel_errors and isinstance(exc, cancel_errors):
            raise
        _LOGGER.warning(
            "BCBSM resume dedup prewarm skipped: dataset=%s error=%s",
            runner.fast_path.dataset_id,
            type(exc).__name__,
        )
        return 0
    loaded_count = len(runner.runtime.committed_ids) - before_count
    if loaded_count > 0:
        _LOGGER.info(
            "BCBSM resume dedup prewarm loaded %s digests for dataset=%s in %.2fs",
            loaded_count,
            runner.fast_path.dataset_id,
            max(0.0, time.monotonic() - started_at),
        )
    return loaded_count


@dataclass(frozen=True)
class NetworkCatalog:
    """Discovered MI, national BCBSA, and host-plan network Organizations keyed strictly by raw ID."""

    all_entries: list[tuple[dict[str, Any], str]]
    all_raw_ids: list[str]
    mi_raw_ids: list[str]
    bcbsa_raw_ids: list[str]
    insurer_raw_ids: list[str]
    extra_insurer_network_ids: list[str] = ()

    def summary(self) -> dict[str, int]:
        """Return compact nonsecret counts for diagnostics and logs."""
        return {
            "total_networks": len(self.all_raw_ids),
            "mi_networks": len(self.mi_raw_ids),
            "bcbsa_networks": len(self.bcbsa_raw_ids),
            "extra_insurer_networks": len(self.extra_insurer_network_ids),
            "insurers": len(self.insurer_raw_ids),
        }


@dataclass(frozen=True)
class CompactV2FastPath:
    """Validated parameters allowing off-lock compact-v2 and proof-shard pre-preparation."""

    source_id: str
    dataset_id: str
    endpoint_id: str
    acquisition_root_run_id: str
    source_ids: tuple[str, ...]
    resource_hash_contract: str
    semantic_projection_as_of: str | None
    partial_progress: Any
    group_key: Any


@dataclass(frozen=True)
class PreparedCompactChunk:
    """One single-family pre-prepared compact-v2 batch and its content-addressed proof shard."""

    model: type
    rows: list[dict[str, Any]]
    prepared_v2: Any
    built_proof: tuple[dict[str, Any], bytes]


def detect_compact_v2_fast_path(directory: Any, request: Any) -> CompactV2FastPath | None:
    """Enable off-lock compact-v2 pre-preparation only on live deferred source-storage runs."""
    handler = request.row_batch_handler
    if (
        request.retain_rows
        or handler is None
        or not directory.is_source_storage_required()
        or not isinstance(handler, functools.partial)
        or getattr(handler.func, "__name__", None) != "persist_batch"
    ):
        return None
    scan_runner = getattr(handler.func, "__self__", None)
    options = getattr(scan_runner, "options", None)
    if (
        scan_runner is None
        or options is None
        or not getattr(options, "deferred_materialization", False)
        or getattr(options, "stale_cleanup", True)
        or getattr(options, "linked_resource_limit", 0) > 0
        or getattr(options, "scan_role_reverse_lookup_planned", False)
        or not callable(getattr(scan_runner, "partial_progress", None))
    ):
        return None
    dataset_scope = directory._endpoint_dataset_write_scope(request.source_record)
    ctx = request.checkpoint_context
    if (
        dataset_scope is None
        or not dataset_scope.dataset_id
        or not dataset_scope.resource_hash_contract
        or ctx is None
        or getattr(ctx, "dataset_id", None) != dataset_scope.dataset_id
        or not getattr(ctx, "endpoint_id", None)
        or not getattr(ctx, "acquisition_root_run_id", None)
        or not getattr(ctx, "source_ids", None)
    ):
        return None
    return CompactV2FastPath(
        source_id=str(request.source_record["source_id"]),
        dataset_id=str(dataset_scope.dataset_id),
        endpoint_id=str(ctx.endpoint_id),
        acquisition_root_run_id=str(ctx.acquisition_root_run_id),
        source_ids=tuple(ctx.source_ids),
        resource_hash_contract=str(dataset_scope.resource_hash_contract),
        semantic_projection_as_of=dataset_scope.semantic_projection_as_of,
        partial_progress=scan_runner.partial_progress,
        group_key=scan_runner.group_key,
    )


def prepare_compact_v2_chunks(
    directory: Any,
    fast_path: CompactV2FastPath,
    deduped_by_model: dict[type, list[dict[str, Any]]],
) -> list[PreparedCompactChunk]:
    """Build single-family compact-v2 segments and proof shards off the event loop and write lock."""
    from process.provider_directory_compact_v2 import prepare_v2_batch_rows
    from process.provider_directory_proof_store import build_dataset_proof_shard

    chunks: list[PreparedCompactChunk] = []
    source_ids_list = list(fast_path.source_ids)
    for model, model_rows in deduped_by_model.items():
        if not model_rows:
            continue
        compat_rows = directory._rows_for_compatibility_source(model_rows, fast_path.source_id)
        compat_rows = directory._resource_rows_with_location_contacts(model, compat_rows)
        retained_rows = directory._endpoint_dataset_resource_rows(
            model,
            compat_rows,
            dataset_id=fast_path.dataset_id,
            resource_hash_contract=fast_path.resource_hash_contract,
        )
        retained_rows = directory.merged_role_rows(retained_rows, compat_rows, fast_path.resource_hash_contract)
        if not retained_rows:
            continue
        directory._assert_practitioner_semantic_projection_as_of(
            model,
            compat_rows,
            fast_path.resource_hash_contract,
            fast_path.semantic_projection_as_of,
        )
        for offset in range(0, len(retained_rows), _COMPACT_V2_CHUNK_ROWS):
            slice_rows = retained_rows[offset : offset + _COMPACT_V2_CHUNK_ROWS]
            built_proof = build_dataset_proof_shard(
                slice_rows,
                dataset_id=fast_path.dataset_id,
                endpoint_id=fast_path.endpoint_id,
                acquisition_root_run_id=fast_path.acquisition_root_run_id,
                source_ids=source_ids_list,
                resource_hash_contract=fast_path.resource_hash_contract,
            )
            prepared_v2 = prepare_v2_batch_rows(fast_path.dataset_id, slice_rows)
            chunks.append(
                PreparedCompactChunk(
                    model=model,
                    rows=slice_rows,
                    prepared_v2=prepared_v2,
                    built_proof=built_proof,
                )
            )
    return chunks


def _part_of_raw_org_id(resource: dict[str, Any]) -> str | None:
    part_of_ref = (resource.get("partOf") or {}).get("reference")
    if isinstance(part_of_ref, str) and part_of_ref.startswith("Organization/"):
        raw_parent = part_of_ref.split("/", 1)[1]
        if bcbs_mi.is_healthsparq_id(raw_parent):
            return raw_parent
    return None


def _is_partof_network_entry(entry: dict[str, Any], insurer_raw_id: str) -> bool:
    resource = entry.get("resource")
    if not isinstance(resource, dict) or resource.get("resourceType") != "Organization":
        return False
    raw_id = resource.get("id")
    if not isinstance(raw_id, str) or not bcbs_mi.is_healthsparq_id(raw_id):
        return False
    return raw_id.startswith(_HEALTHSPARQ_NETWORK_PREFIX) or _part_of_raw_org_id(resource) == insurer_raw_id


def _is_healthsparq_insurer_entry(entry: dict[str, Any]) -> bool:
    resource = entry.get("resource")
    if not isinstance(resource, dict) or resource.get("resourceType") != "Organization":
        return False
    raw_id = resource.get("id")
    return isinstance(raw_id, str) and raw_id.startswith(_HEALTHSPARQ_INSURER_PREFIX)


async def fetch_network_discovery_page(
    runner: Any,
    url: str,
    page_index: int,
    *,
    cursor_prefix: str = "ntwk-discovery",
    allow_fast_empty: bool = False,
) -> tuple[list[dict[str, Any]] | None, str | None, Any]:
    """Fetch one Organization discovery page, retrying slow or unexpected empty continuations."""
    from process import provider_directory_bcbs_mi_partition as bcbs_mi_partition

    confirmed_fast_empties = 0
    required_empties = 1 if allow_fast_empty and page_index == 0 else 2
    for attempt in range(3):
        outcome = await runner._fetch_url(
            url, cursor_key=f"{cursor_prefix}:{page_index}:a{attempt}", is_data_page=False
        )
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, None, outcome
        raw_entries = runner.directory._bundle_entries(outcome.bundle)
        hs_orgs = [
            entry
            for entry in raw_entries
            if bcbs_mi.is_healthsparq_entry(entry) and entry["resource"].get("resourceType") == "Organization"
        ]
        try:
            resolved_next = bcbs_mi.next_link(runner.directory, runner.request.source_record, url, outcome.bundle)
        except ValueError as exc:
            return None, None, bcbs_mi_partition._PageFetchOutcome(None, None, str(exc), 0)
        if hs_orgs or (raw_entries and resolved_next is not None):
            return hs_orgs, resolved_next, None
        confirmed_fast_empties = (
            confirmed_fast_empties + 1 if outcome.elapsed_ms < bcbs_mi_partition._SUSPECT_TIMEOUT_MS else 0
        )
        if confirmed_fast_empties >= required_empties:
            return [], None, None
        if attempt < 2 and await bcbs_mi_partition._is_stopped_during_sleep(
            runner.stop_event, bcbs_mi_partition._FALSE_EMPTY_RETRY_DELAYS[attempt]
        ):
            return None, None, bcbs_mi_partition._PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", 0)
    return None, None, bcbs_mi_partition._PageFetchOutcome(None, None, "bcbs_mi_network_discovery_incomplete", 0)


async def _collect_paginated_orgs(
    runner: Any,
    start_url: str,
    *,
    cursor_prefix: str,
    allow_fast_empty: bool = False,
) -> tuple[list[tuple[dict[str, Any], str]] | None, Any]:
    from process import provider_directory_bcbs_mi_partition as bcbs_mi_partition

    url: str | None = start_url
    seen_urls: set[str] = set()
    collected_entries: list[tuple[dict[str, Any], str]] = []
    page_index = 0
    while url:
        if url in seen_urls:
            return None, bcbs_mi_partition._PageFetchOutcome(None, None, "bcbs_mi_network_discovery_loop", 0)
        seen_urls.add(url)
        hs_orgs, resolved_next, failure = await fetch_network_discovery_page(
            runner, url, page_index, cursor_prefix=cursor_prefix, allow_fast_empty=allow_fast_empty
        )
        if failure is not None or hs_orgs is None:
            return None, failure
        for entry in hs_orgs:
            collected_entries.append((entry, url))
        url = resolved_next
        page_index += 1
    return collected_entries, None


def _is_unsupported_discovery_status(failure: Any) -> bool:
    """Treat only explicit client unsupported-query statuses as optional discovery skips."""
    return (
        failure is not None
        and not failure.is_deadline
        and failure.error != "bcbs_mi_scan_stopped"
        and failure.status_code in _UNSUPPORTED_DISCOVERY_STATUSES
    )


async def _discover_payer_insurer_ids(runner: Any) -> tuple[list[str], Any]:
    """Query Organization?type=payer to discover any additional HealthSparq insurer parent orgs."""
    payer_url = bcbs_mi.build_payer_list_url(runner.effective_page_count)
    payer_entries, failure = await _collect_paginated_orgs(
        runner, payer_url, cursor_prefix="payer-discovery", allow_fast_empty=True
    )
    if failure is not None:
        if _is_unsupported_discovery_status(failure):
            return [], None
        return [], failure
    return [
        entry["resource"]["id"] for entry, _url in payer_entries or [] if _is_healthsparq_insurer_entry(entry)
    ], None


def _add_unique_network(
    entry: dict[str, Any],
    source_url: str,
    *,
    seen_raw_ids: set[str],
    all_entries: list[tuple[dict[str, Any], str]],
    all_raw_ids: list[str],
    bucket_raw_ids: list[str],
    insurer_ids: set[str],
) -> None:
    """Append one network keyed strictly by raw ID so identically named national networks stay distinct."""
    resource = entry["resource"]
    raw_id = resource["id"]
    parent_id = _part_of_raw_org_id(resource)
    if parent_id is not None:
        insurer_ids.add(parent_id)
    if raw_id in seen_raw_ids:
        return
    seen_raw_ids.add(raw_id)
    all_entries.append((entry, source_url))
    all_raw_ids.append(raw_id)
    bucket_raw_ids.append(raw_id)


async def _collect_partof_networks(
    runner: Any,
    insurer_targets: list[str],
    *,
    seen_raw_ids: set[str],
    all_entries: list[tuple[dict[str, Any], str]],
    all_raw_ids: list[str],
    bcbsa_raw_ids: list[str],
    extra_insurer_network_ids: list[str],
    insurer_ids: set[str],
) -> Any:
    """Paginate partof=<bare_insurer_id> for national and host-plan parent Organizations."""
    for insurer_raw_id in insurer_targets:
        partof_url = bcbs_mi.build_partof_network_list_url(insurer_raw_id, runner.effective_page_count)
        suffix = insurer_raw_id.split("insurer-", 1)[-1]
        partof_entries, partof_failure = await _collect_paginated_orgs(
            runner, partof_url, cursor_prefix=f"partof-{suffix}", allow_fast_empty=True
        )
        if partof_failure is not None:
            if _is_unsupported_discovery_status(partof_failure):
                continue
            return partof_failure
        bucket = bcbsa_raw_ids if insurer_raw_id == bcbs_mi.BCBSA_INSURER_RAW_ID else extra_insurer_network_ids
        for entry, page_url in partof_entries or []:
            if not _is_partof_network_entry(entry, insurer_raw_id):
                continue
            _add_unique_network(
                entry,
                page_url,
                seen_raw_ids=seen_raw_ids,
                all_entries=all_entries,
                all_raw_ids=all_raw_ids,
                bucket_raw_ids=bucket,
                insurer_ids=insurer_ids,
            )
    return None


async def discover_all_networks(runner: Any) -> tuple[NetworkCatalog | None, Any]:
    """Discover all MI (type=ntwk) plus national/host (partof=<insurer>) network Organizations."""
    from process import provider_directory_bcbs_mi_partition as bcbs_mi_partition

    ntwk_url = bcbs_mi.build_network_list_url(runner.effective_page_count)
    mi_entries, failure = await _collect_paginated_orgs(runner, ntwk_url, cursor_prefix="ntwk-discovery")
    if failure is not None or mi_entries is None:
        return None, failure
    seen_raw_ids: set[str] = set()
    all_entries: list[tuple[dict[str, Any], str]] = []
    all_raw_ids: list[str] = []
    mi_raw_ids: list[str] = []
    bcbsa_raw_ids: list[str] = []
    extra_insurer_network_ids: list[str] = []
    insurer_ids: set[str] = set(bcbs_mi.INSURER_RAW_IDS)
    for entry, page_url in mi_entries:
        _add_unique_network(
            entry,
            page_url,
            seen_raw_ids=seen_raw_ids,
            all_entries=all_entries,
            all_raw_ids=all_raw_ids,
            bucket_raw_ids=mi_raw_ids,
            insurer_ids=insurer_ids,
        )
    if not mi_raw_ids:
        return None, bcbs_mi_partition._PageFetchOutcome(None, None, "bcbs_mi_network_discovery_empty", 0)
    extra_insurers, payer_failure = await _discover_payer_insurer_ids(runner)
    if payer_failure is not None:
        return None, payer_failure
    insurer_ids.update(extra_insurers)
    partof_targets = sorted(iid for iid in insurer_ids if iid != bcbs_mi.BCBSMI_INSURER_RAW_ID)
    partof_failure = await _collect_partof_networks(
        runner,
        partof_targets,
        seen_raw_ids=seen_raw_ids,
        all_entries=all_entries,
        all_raw_ids=all_raw_ids,
        bcbsa_raw_ids=bcbsa_raw_ids,
        extra_insurer_network_ids=extra_insurer_network_ids,
        insurer_ids=insurer_ids,
    )
    if partof_failure is not None:
        return None, partof_failure
    catalog = NetworkCatalog(
        all_entries=all_entries,
        all_raw_ids=all_raw_ids,
        mi_raw_ids=mi_raw_ids,
        bcbsa_raw_ids=bcbsa_raw_ids,
        insurer_raw_ids=sorted(insurer_ids),
        extra_insurer_network_ids=extra_insurer_network_ids,
    )
    _LOGGER.info("BCBSM network catalog discovered: %s", catalog.summary())
    return catalog, None


async def get_network_catalog(runner: Any) -> tuple[NetworkCatalog | None, Any]:
    """Return cached run-scoped network catalog, running discovery once per run."""
    async with runner.runtime.network_ids_lock:
        if runner.runtime.network_catalog is not None:
            return runner.runtime.network_catalog, None
        catalog, failure = await discover_all_networks(runner)
        if failure is not None or catalog is None:
            return None, failure
        runner.runtime.network_catalog = catalog
        runner.runtime.discovered_network_raw_ids = list(catalog.all_raw_ids)
        return catalog, None


async def fetch_organization_seeds(runner: Any, catalog: NetworkCatalog) -> tuple[list[dict[str, Any]] | None, Any]:
    """Parse all discovered network Organizations (MI + BCBSA national/host) plus insurer parents."""
    source_id = runner.request.source_record["source_id"]
    parsed_rows: list[dict[str, Any]] = []
    for entry, discovery_url in catalog.all_entries:
        parsed = runner.directory.parse_fhir_resource(
            source_id,
            entry["resource"],
            resource_url=runner.directory._clean_text(entry.get("fullUrl")),
            acquisition=runner.directory._rest_bundle_acquisition(entry, discovery_url, runner.request.source_record),
            run_id=runner.request.run_id,
            normalize_location_contacts=False,
        )
        if parsed is not None and parsed[0] is runner.request.model:
            parsed_rows.append(parsed[1])
    for raw_insurer_id in catalog.insurer_raw_ids:
        read_url = bcbs_mi.build_direct_read_url("Organization", raw_insurer_id)
        outcome = await runner._fetch_url(read_url, cursor_key=f"org-seed:{raw_insurer_id}", is_data_page=False)
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline:
            return None, outcome
        if (
            outcome.status_code == 200
            and not outcome.error
            and isinstance(outcome.bundle, dict)
            and outcome.bundle.get("resourceType") == "Organization"
        ):
            parsed = runner.directory.parse_fhir_resource(
                source_id,
                outcome.bundle,
                resource_url=read_url,
                acquisition=runner.directory._rest_bundle_acquisition(
                    {"resource": outcome.bundle}, read_url, runner.request.source_record
                ),
                run_id=runner.request.run_id,
                normalize_location_contacts=False,
            )
            if parsed is not None and parsed[0] is runner.request.model:
                parsed_rows.append(parsed[1])
    return parsed_rows, None


async def estimate_ceiling(
    runner: Any,
    *,
    network_raw_id: str | None,
    initial_step: int,
    max_ceiling: int,
    cursor_prefix: str,
) -> tuple[int | None, Any]:
    """Exponential + bounded binary probe for offset partition ceiling."""
    populated, failure = await runner._probe_offset_populated(
        offset=initial_step, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix
    )
    if failure is not None:
        return None, failure
    if not populated:
        return initial_step, None
    low, high = initial_step, initial_step * 2
    while high <= max_ceiling:
        populated, failure = await runner._probe_offset_populated(
            offset=high, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix
        )
        if failure is not None:
            return None, failure
        if not populated:
            break
        low = high
        high *= 2
    for _ in range(_BINARY_PROBE_STEPS):
        if high - low <= bcbs_mi.WINDOW_SIZE:
            break
        mid = ((low + high) // 2 // bcbs_mi.PAGE_COUNT) * bcbs_mi.PAGE_COUNT
        if mid <= low:
            break
        populated, failure = await runner._probe_offset_populated(
            offset=mid, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix
        )
        if failure is not None:
            return None, failure
        if populated:
            low = mid
        else:
            high = mid
    return high, None


def has_oversized_network_union(raw_plan: Any) -> bool:
    """Return True when a saved plan contains a legacy HealthSparq comma-OR union exceeding the current bound."""
    if not isinstance(raw_plan, dict):
        return False
    partitions = raw_plan.get("partitions")
    if not isinstance(partitions, list):
        return False
    for part in partitions:
        raw_net = part.get("n") if isinstance(part, dict) else None
        if not isinstance(raw_net, str) or not raw_net:
            continue
        tokens = raw_net.split(",")
        if len(tokens) > bcbs_mi.NETWORK_UNION_CHUNK_SIZE and all(bcbs_mi.is_healthsparq_id(token) for token in tokens):
            return True
    return False


def _chunk_network_groups(prefix_base: str, raw_ids: list[str]) -> list[tuple[str, str]]:
    """Group HealthSparq network IDs into server-side FHIR comma-OR union queries within safe relay width."""
    unique_raw_ids = list(dict.fromkeys(raw_ids))
    chunk_size = bcbs_mi.NETWORK_UNION_CHUNK_SIZE
    groups: list[tuple[str, str]] = []
    for chunk_index, start in enumerate(range(0, len(unique_raw_ids), chunk_size)):
        chunk_raw_ids = unique_raw_ids[start : start + chunk_size]
        if len(chunk_raw_ids) == 1:
            code = chunk_raw_ids[0].split("network-", 1)[-1]
            groups.append((f"net-{code}", chunk_raw_ids[0]))
        else:
            groups.append((f"{prefix_base}-u{chunk_index}", ",".join(chunk_raw_ids)))
    return groups


def _partition_national_bcbsa_ids(catalog: NetworkCatalog) -> tuple[list[str], list[str]]:
    """Split discovered BCBSA* networks into the minimal primary cover and candidate remainder networks."""
    bcbsa_set = set(catalog.bcbsa_raw_ids)
    cover_ids = list(
        dict.fromkeys(
            nid
            for nid in (*bcbs_mi.BCBSA_PRIMARY_COVER_NETWORKS, *bcbs_mi.BCBSA_SECONDARY_COVER_NETWORKS)
            if nid in bcbsa_set
        )
    )
    cover_set = set(cover_ids)
    candidate_remainder_ids = sorted(
        nid
        for nid in catalog.bcbsa_raw_ids
        if nid.startswith(_HEALTHSPARQ_BCBSA_NETWORK_PREFIX) and nid not in cover_set
    )
    return cover_ids, candidate_remainder_ids


def _partition_mi_ids(catalog: NetworkCatalog) -> tuple[list[str], list[str]]:
    """Split discovered MI networks into the primary cover anchor and ordered candidate remainders."""
    mi_set = set(catalog.mi_raw_ids)
    cover_ids = list(dict.fromkeys(nid for nid in bcbs_mi.BCBSMI_COVER_NETWORKS if nid in mi_set))
    cover_set = set(cover_ids)
    non_cover_ids = [nid for nid in dict.fromkeys(catalog.mi_raw_ids) if nid not in cover_set]
    expected_subset_ids = sorted(nid for nid in non_cover_ids if nid not in _MI_CLUSTER_RANK_BY_ID)
    expected_remainder_ids = _order_mi_remainders([nid for nid in non_cover_ids if nid in _MI_CLUSTER_RANK_BY_ID])
    return cover_ids, [*expected_subset_ids, *expected_remainder_ids]


def _order_mi_remainders(remainder_ids: list[str]) -> list[str]:
    """Order uncovered MI networks by overlap cluster preference while preserving unknown networks."""
    unique_ids = list(dict.fromkeys(remainder_ids))
    fallback_rank = len(_MI_CLUSTER_RANK_BY_ID)
    return sorted(unique_ids, key=lambda nid: (_MI_CLUSTER_RANK_BY_ID.get(nid, fallback_rank), nid))


_INCONCLUSIVE_EMPTY_ERROR = "bcbs_mi_probe_empty_inconclusive"


async def _find_exact_row_count(
    runner: Any,
    *,
    network_raw_id: str,
    max_ceiling: int,
    cursor_prefix: str,
) -> tuple[int | None, Any]:
    """Binary-search exact 1-row cardinality N so offset N-1 is populated and offset N is confirmed empty."""
    populated_zero, zero_failure = await runner._probe_offset_populated(
        offset=0, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix, strict_empty=True
    )
    if zero_failure is not None:
        return (None, None) if zero_failure.error == _INCONCLUSIVE_EMPTY_ERROR else (None, zero_failure)
    if not populated_zero:
        return 0, None
    low, high = 0, bcbs_mi.WINDOW_SIZE
    while high <= max_ceiling:
        populated, probe_failure = await runner._probe_offset_populated(
            offset=high, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix, strict_empty=True
        )
        if probe_failure is not None:
            return (None, None) if probe_failure.error == _INCONCLUSIVE_EMPTY_ERROR else (None, probe_failure)
        if not populated:
            break
        low = high
        high *= 2
    if high > max_ceiling:
        return None, None
    while high - low > 1:
        mid = (low + high) // 2
        populated, mid_failure = await runner._probe_offset_populated(
            offset=mid, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix, strict_empty=True
        )
        if mid_failure is not None:
            return (None, None) if mid_failure.error == _INCONCLUSIVE_EMPTY_ERROR else (None, mid_failure)
        if populated:
            low = mid
        else:
            high = mid
    return high, None


async def _is_batch_exact_subset(
    runner: Any,
    *,
    cover_ids: list[str],
    batch_ids: list[str],
    cover_count: int,
    proof_prefix: str = "nat-proof",
) -> tuple[bool, Any]:
    """Prove B subset A via |A union B| == |A|: strictly empty at N and populated at N-1 (anti-truncation)."""
    union_filter = ",".join([*cover_ids, *batch_ids])
    suffix = "-".join(nid.split("network-", 1)[-1] for nid in batch_ids)
    end_populated, end_err = await runner._probe_offset_populated(
        offset=cover_count,
        network_raw_id=union_filter,
        cursor_prefix=f"{proof_prefix}-end:{suffix}",
        strict_empty=True,
    )
    if end_err is not None:
        if end_err.is_deadline or runner.stop_event.is_set():
            return False, end_err
        return False, None
    if end_populated:
        return False, None
    prev_ok, prev_err = await runner._probe_offset_populated(
        offset=cover_count - 1,
        network_raw_id=union_filter,
        cursor_prefix=f"{proof_prefix}-prev:{suffix}",
        strict_empty=True,
    )
    if prev_err is not None:
        if prev_err.is_deadline or runner.stop_event.is_set():
            return False, prev_err
        return False, None
    return bool(prev_ok), None


async def _resolve_uncovered_in_batch(
    runner: Any,
    *,
    cover_ids: list[str],
    batch_ids: list[str],
    cover_count: int,
    proof_prefix: str = "nat-proof",
) -> tuple[list[str], Any]:
    """Return any candidate IDs in batch_ids not exhaustively proved to be subsets of cover_ids."""
    is_subset, fatal_err = await _is_batch_exact_subset(
        runner, cover_ids=cover_ids, batch_ids=batch_ids, cover_count=cover_count, proof_prefix=proof_prefix
    )
    if fatal_err is not None:
        return [], fatal_err
    if is_subset:
        return [], None
    if len(batch_ids) == 1:
        return list(batch_ids), None
    single_outcomes = await asyncio.gather(
        *(
            _is_batch_exact_subset(
                runner,
                cover_ids=cover_ids,
                batch_ids=[candidate_id],
                cover_count=cover_count,
                proof_prefix=proof_prefix,
            )
            for candidate_id in batch_ids
        )
    )
    uncovered_ids: list[str] = []
    for candidate_id, (is_single_subset, single_err) in zip(batch_ids, single_outcomes, strict=True):
        if single_err is not None:
            return [], single_err
        if not is_single_subset:
            uncovered_ids.append(candidate_id)
    return uncovered_ids, None


async def _find_uncovered_networks(
    runner: Any,
    cover_ids: list[str],
    candidate_ids: list[str],
    *,
    count_prefix: str,
    proof_prefix: str,
) -> tuple[list[str] | None, int | None, Any]:
    """Exhaustively prove which candidate networks are exact subsets of cover_ids via union cardinality."""
    if not cover_ids or not candidate_ids:
        return list(candidate_ids), None, None
    batch_width = bcbs_mi.NETWORK_UNION_CHUNK_SIZE - len(cover_ids)
    if batch_width <= 0:
        return list(candidate_ids), None, None
    cover_count, count_failure = await _find_exact_row_count(
        runner,
        network_raw_id=",".join(cover_ids),
        max_ceiling=bcbs_mi.WINDOW_SIZE * _ROLE_MAX_CEILING_MULTIPLIER,
        cursor_prefix=count_prefix,
    )
    if count_failure is not None:
        if count_failure.is_deadline or runner.stop_event.is_set() or count_failure.error == "bcbs_mi_scan_stopped":
            return None, None, count_failure
        return list(candidate_ids), None, None
    if cover_count is None or cover_count <= 0:
        return list(candidate_ids), cover_count, None
    batches = [candidate_ids[idx : idx + batch_width] for idx in range(0, len(candidate_ids), batch_width)]
    batch_outcomes = await asyncio.gather(
        *(
            _resolve_uncovered_in_batch(
                runner,
                cover_ids=cover_ids,
                batch_ids=batch_ids,
                cover_count=cover_count,
                proof_prefix=proof_prefix,
            )
            for batch_ids in batches
        )
    )
    uncovered_ids: list[str] = []
    for batch_uncovered, fatal_err in batch_outcomes:
        if fatal_err is not None:
            return None, None, fatal_err
        uncovered_ids.extend(batch_uncovered)
    return uncovered_ids, cover_count, None


async def _find_uncovered_national_networks(
    runner: Any,
    cover_ids: list[str],
    candidate_ids: list[str],
) -> tuple[list[str] | None, int | None, Any]:
    """Exhaustively prove which non-cover BCBSA* networks are exact subsets of cover_ids."""
    return await _find_uncovered_networks(
        runner, cover_ids, candidate_ids, count_prefix="nat-cover-count", proof_prefix="nat-proof"
    )


async def _find_uncovered_mi_networks(
    runner: Any,
    cover_ids: list[str],
    candidate_ids: list[str],
) -> tuple[list[str] | None, int | None, Any]:
    """Exhaustively prove which non-cover MI networks are exact subsets of cover_ids."""
    return await _find_uncovered_networks(
        runner, cover_ids, candidate_ids, count_prefix="mi-cover-count", proof_prefix="mi-proof"
    )


def _select_practitioner_role_groups(
    catalog: NetworkCatalog,
    *,
    uncovered_national_ids: list[str] | None = None,
    uncovered_mi_ids: list[str] | None = None,
) -> tuple[list[tuple[str, str]], dict[str, Any]]:
    """Batch verified national BCBSA* cover, MI cover, clustered remainders, and extra networks into safe unions."""
    cover_ids, candidate_remainder_ids = _partition_national_bcbsa_ids(catalog)
    remainder_ids = (
        list(dict.fromkeys(uncovered_national_ids))
        if uncovered_national_ids is not None
        else list(candidate_remainder_ids)
    )
    mi_cover_ids, mi_candidate_ids = _partition_mi_ids(catalog)
    mi_remainder_ids = (
        _order_mi_remainders(uncovered_mi_ids)
        if uncovered_mi_ids is not None
        else _order_mi_remainders(mi_candidate_ids)
    )
    mi_groups = (
        [*_chunk_network_groups("mi", mi_cover_ids), *_chunk_network_groups("mirem", mi_remainder_ids)]
        if mi_cover_ids
        else _chunk_network_groups("mi", mi_remainder_ids)
    )
    extra_ids = list(dict.fromkeys(catalog.extra_insurer_network_ids))
    groups = [
        *_chunk_network_groups("nat", cover_ids),
        *_chunk_network_groups("natrem", remainder_ids),
        *mi_groups,
        *_chunk_network_groups("ext", extra_ids),
    ]
    coverage_by_field = {
        "catalog": catalog.summary(),
        "scan_strategy": "comma_or_network_unions",
        "union_chunk_size": bcbs_mi.NETWORK_UNION_CHUNK_SIZE,
        "union_group_count": len(groups),
        "national_cover_network_count": len(cover_ids),
        "national_remainder_network_count": len(remainder_ids),
        "national_verified_covered_count": max(0, len(candidate_remainder_ids) - len(remainder_ids)),
        "mi_network_count": len(mi_cover_ids) + len(mi_candidate_ids),
        "mi_cover_network_count": len(mi_cover_ids),
        "mi_remainder_network_count": len(mi_remainder_ids),
        "mi_verified_covered_count": max(0, len(mi_candidate_ids) - len(mi_remainder_ids)),
        "extra_insurer_network_count": len(extra_ids),
    }
    return groups, coverage_by_field


async def _probe_group_ceilings(
    runner: Any,
    groups: list[tuple[str, str]],
    *,
    known_ceilings_by_prefix: dict[str, int] | None = None,
) -> tuple[dict[str, int] | None, Any]:
    """Probe PractitionerRole offset ceilings in parallel for groups without a known exact row count."""
    ceilings_by_prefix: dict[str, int] = dict(known_ceilings_by_prefix or {})
    failures: list[Any] = []

    async def _probe_one(prefix: str, network_filter: str) -> None:
        if prefix in ceilings_by_prefix or failures or runner.stop_event.is_set():
            return
        ceiling, err = await estimate_ceiling(
            runner,
            network_raw_id=network_filter,
            initial_step=bcbs_mi.WINDOW_SIZE,
            max_ceiling=bcbs_mi.WINDOW_SIZE * _ROLE_MAX_CEILING_MULTIPLIER,
            cursor_prefix=f"PractitionerRole:{prefix}",
        )
        if err is not None or ceiling is None:
            if err is not None:
                failures.append(err)
            return
        ceilings_by_prefix[prefix] = ceiling

    await asyncio.gather(*(_probe_one(prefix, net_filter) for prefix, net_filter in groups))
    if failures:
        return None, failures[0]
    return ceilings_by_prefix, None


async def initialize_organization_plan(
    runner: Any,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], Any]:
    """Discover all MI + BCBSA networks once, seed their Organization rows, and build offset windows."""
    catalog, failure = await get_network_catalog(runner)
    if failure is not None or catalog is None:
        return None, [], failure
    seed_rows, seed_failure = await fetch_organization_seeds(runner, catalog)
    if seed_failure is not None or seed_rows is None:
        return None, [], seed_failure
    ceiling, probe_failure = await estimate_ceiling(
        runner,
        network_raw_id=None,
        initial_step=bcbs_mi.WINDOW_SIZE * 4,
        max_ceiling=bcbs_mi.WINDOW_SIZE * _ORG_MAX_CEILING_MULTIPLIER,
        cursor_prefix="org-ceiling",
    )
    if probe_failure is not None or ceiling is None:
        return None, [], probe_failure
    partitions = bcbs_mi.build_offset_partitions(
        prefix="org",
        network_raw_id=None,
        ceiling=ceiling,
        window_size=bcbs_mi.window_size_for_ceiling(ceiling),
    )
    plan_by_field = {
        "version": 2,
        "resource_type": "Organization",
        "page_count": runner.effective_page_count,
        "seeded_networks": True,
        "network_catalog": catalog.summary(),
        "partitions": partitions,
    }
    _LOGGER.info(
        "BCBSM Organization plan ready: catalog=%s seed_rows=%s ceiling=%s partitions=%s",
        catalog.summary(),
        len(seed_rows),
        ceiling,
        len(partitions),
    )
    return plan_by_field, seed_rows, None


async def initialize_affiliation_plan(runner: Any) -> tuple[dict[str, Any] | None, Any]:
    """Build one zero-overlap unfiltered OrganizationAffiliation offset plan covering MI + BCBSA."""
    catalog, failure = await get_network_catalog(runner)
    if failure is not None or catalog is None:
        return None, failure
    ceiling, probe_failure = await estimate_ceiling(
        runner,
        network_raw_id=None,
        initial_step=bcbs_mi.WINDOW_SIZE * 8,
        max_ceiling=bcbs_mi.WINDOW_SIZE * _OA_MAX_CEILING_MULTIPLIER,
        cursor_prefix="oa-ceiling",
    )
    if probe_failure is not None or ceiling is None:
        return None, probe_failure
    window_size = bcbs_mi.window_size_for_ceiling(ceiling)
    partitions = bcbs_mi.build_offset_partitions(
        prefix="oa", network_raw_id=None, ceiling=ceiling, window_size=window_size
    )
    plan_by_field = {
        "version": 2,
        "resource_type": "OrganizationAffiliation",
        "page_count": runner.effective_page_count,
        "scan_strategy": "unfiltered_single_pass",
        "network_catalog": catalog.summary(),
        "partitions": partitions,
    }
    _LOGGER.info(
        "BCBSM OrganizationAffiliation single-pass plan ready: ceiling=%s window=%s partitions=%s",
        ceiling,
        window_size,
        len(partitions),
    )
    return plan_by_field, None


async def initialize_practitioner_role_plan(runner: Any) -> tuple[dict[str, Any] | None, Any]:
    """Build bounded comma-OR union PractitionerRole plan across exhaustively verified national and MI covers."""
    catalog, failure = await get_network_catalog(runner)
    if failure is not None or catalog is None:
        return None, failure
    nat_cover_ids, nat_candidate_ids = _partition_national_bcbsa_ids(catalog)
    mi_cover_ids, mi_candidate_ids = _partition_mi_ids(catalog)
    (
        (uncovered_national_ids, nat_cover_count, nat_failure),
        (uncovered_mi_ids, mi_cover_count, mi_failure),
    ) = await asyncio.gather(
        _find_uncovered_national_networks(runner, nat_cover_ids, nat_candidate_ids),
        _find_uncovered_mi_networks(runner, mi_cover_ids, mi_candidate_ids),
    )
    if nat_failure is not None or uncovered_national_ids is None:
        return None, nat_failure
    if mi_failure is not None or uncovered_mi_ids is None:
        return None, mi_failure
    groups, coverage_by_field = _select_practitioner_role_groups(
        catalog, uncovered_national_ids=uncovered_national_ids, uncovered_mi_ids=uncovered_mi_ids
    )
    known_ceilings_by_prefix = _known_cover_ceilings(
        groups,
        coverage_by_field,
        nat_cover_filter=",".join(nat_cover_ids),
        nat_cover_count=nat_cover_count,
        mi_cover_filter=",".join(mi_cover_ids),
        mi_cover_count=mi_cover_count,
    )
    ceilings_by_prefix, probe_failure = await _probe_group_ceilings(
        runner, groups, known_ceilings_by_prefix=known_ceilings_by_prefix
    )
    if probe_failure is not None or ceilings_by_prefix is None:
        return None, probe_failure
    partitions = _build_role_group_partitions(groups, ceilings_by_prefix)
    plan_by_field = {
        "version": 2,
        "resource_type": "PractitionerRole",
        "page_count": runner.effective_page_count,
        "coverage": coverage_by_field,
        "partitions": partitions,
    }
    _LOGGER.info(
        "BCBSM PractitionerRole union plan ready: groups=%s partitions=%s ceilings=%s coverage=%s",
        len(groups),
        len(partitions),
        ceilings_by_prefix,
        coverage_by_field,
    )
    return plan_by_field, None


def _build_role_group_partitions(
    groups: list[tuple[str, str]], ceilings_by_prefix: dict[str, int]
) -> list[dict[str, Any]]:
    """Expand bounded network union groups into offset partition windows."""
    partitions: list[dict[str, Any]] = []
    for prefix, network_filter in groups:
        ceiling = ceilings_by_prefix.get(prefix, bcbs_mi.WINDOW_SIZE)
        partitions.extend(
            bcbs_mi.build_offset_partitions(
                prefix=prefix,
                network_raw_id=network_filter,
                ceiling=ceiling,
                window_size=bcbs_mi.window_size_for_ceiling(ceiling),
                include_related=True,
            )
        )
    return partitions


def _known_cover_ceilings(
    groups: list[tuple[str, str]],
    coverage_by_field: dict[str, Any],
    *,
    nat_cover_filter: str,
    nat_cover_count: int | None,
    mi_cover_filter: str,
    mi_cover_count: int | None,
) -> dict[str, int]:
    """Reuse exact cover cardinality counts as partition ceilings to avoid duplicate ceiling probes."""
    known_ceilings_by_prefix: dict[str, int] = {}
    for prefix, network_filter in groups:
        if nat_cover_count is not None and nat_cover_count > 0 and network_filter == nat_cover_filter:
            known_ceilings_by_prefix[prefix] = max(bcbs_mi.WINDOW_SIZE, nat_cover_count)
            coverage_by_field["national_cover_exact_rows"] = nat_cover_count
        elif mi_cover_count is not None and mi_cover_count > 0 and network_filter == mi_cover_filter:
            known_ceilings_by_prefix[prefix] = max(bcbs_mi.WINDOW_SIZE, mi_cover_count)
            coverage_by_field["mi_cover_exact_rows"] = mi_cover_count
    return known_ceilings_by_prefix
