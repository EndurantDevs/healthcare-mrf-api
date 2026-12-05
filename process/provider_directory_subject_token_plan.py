# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Organization seeding, offset partition planning, and compact-v2 pre-prep for Subject-Token FHIR."""

from __future__ import annotations

import functools
import logging
from dataclasses import dataclass
from typing import Any

from process import provider_directory_subject_token_fhir as subject_token_fhir

_LOGGER = logging.getLogger(__name__)
_COMPACT_V2_CHUNK_ROWS = 4_096
_MAX_ORG_CEILING = subject_token_fhir.WINDOW_SIZE * 80
_MAX_AFFILIATION_CEILING = subject_token_fhir.WINDOW_SIZE * 200
_MAX_ROLE_CEILING = subject_token_fhir.WINDOW_SIZE * 400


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
    checkpoint_ctx = request.checkpoint_context
    if (
        dataset_scope is None
        or not dataset_scope.dataset_id
        or not dataset_scope.resource_hash_contract
        or checkpoint_ctx is None
        or getattr(checkpoint_ctx, "dataset_id", None) != dataset_scope.dataset_id
        or not getattr(checkpoint_ctx, "endpoint_id", None)
        or not getattr(checkpoint_ctx, "acquisition_root_run_id", None)
        or not getattr(checkpoint_ctx, "source_ids", None)
    ):
        return None
    return CompactV2FastPath(
        source_id=str(request.source_record["source_id"]),
        dataset_id=str(dataset_scope.dataset_id),
        endpoint_id=str(checkpoint_ctx.endpoint_id),
        acquisition_root_run_id=str(checkpoint_ctx.acquisition_root_run_id),
        source_ids=tuple(checkpoint_ctx.source_ids),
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


def rebuild_compact_v2_chunk(
    fast_path: CompactV2FastPath,
    model: type,
    retained_rows: list[dict[str, Any]],
) -> PreparedCompactChunk:
    """Rebuild proof shard and compact-v2 payload directly from already-converted retained rows."""
    from process.provider_directory_compact_v2 import prepare_v2_batch_rows
    from process.provider_directory_proof_store import build_dataset_proof_shard

    built_proof = build_dataset_proof_shard(
        retained_rows,
        dataset_id=fast_path.dataset_id,
        endpoint_id=fast_path.endpoint_id,
        acquisition_root_run_id=fast_path.acquisition_root_run_id,
        source_ids=list(fast_path.source_ids),
        resource_hash_contract=fast_path.resource_hash_contract,
    )
    prepared_v2 = prepare_v2_batch_rows(fast_path.dataset_id, retained_rows)
    return PreparedCompactChunk(model=model, rows=retained_rows, prepared_v2=prepared_v2, built_proof=built_proof)


def is_searchset_bundle(bundle: Any) -> bool:
    """Return True when the decoded payload is a FHIR searchset Bundle."""
    return isinstance(bundle, dict) and bundle.get("resourceType") == "Bundle" and bundle.get("type") == "searchset"


def _extract_bundle_organizations(directory: Any, bundle: dict[str, Any]) -> list[dict[str, Any]]:
    entries = directory._bundle_entries(bundle)
    return [
        entry
        for entry in entries
        if isinstance(entry.get("resource"), dict) and entry["resource"].get("resourceType") == "Organization"
    ]


async def _fetch_organization_list_page(
    runner: Any,
    url: str,
    page_index: int,
    *,
    cursor_prefix: str,
    allow_fast_empty: bool = False,
    known_total: int = 0,
) -> tuple[list[dict[str, Any]] | None, str | None, Any, int]:
    """Fetch one Organization discovery page, retrying slow or unexpected empty continuations.

    known_total is the largest total reported so far minus the Organizations already collected; while it is
    positive an empty page is never trusted as the end of the list.
    """
    from process import provider_directory_subject_token_partition as subject_token_partition

    confirmed_fast_empties = 0
    for attempt in range(3):
        cursor_key = f"{cursor_prefix}:{page_index}" + (f":r{attempt}" if attempt else "")
        outcome = await runner._fetch_url(url, cursor_key=cursor_key, is_data_page=True)
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, None, outcome, 0
        if not is_searchset_bundle(outcome.bundle):
            invalid = subject_token_partition._PageFetchOutcome(None, None, "subject_token_invalid_searchset", 0)
            return None, None, invalid, 0
        raw_total = outcome.bundle.get("total")
        page_total = (
            raw_total if isinstance(raw_total, int) and not isinstance(raw_total, bool) and raw_total > 0 else 0
        )
        org_entries = _extract_bundle_organizations(runner.directory, outcome.bundle)
        try:
            resolved_next = subject_token_fhir.next_link(
                runner.directory, runner.request.source_record, url, outcome.bundle
            )
        except ValueError as exc:
            return None, None, subject_token_partition._PageFetchOutcome(None, None, str(exc), 0), 0
        if org_entries or resolved_next is not None:
            return org_entries, resolved_next, None, page_total
        is_fast_empty = (
            not page_total and known_total <= 0 and outcome.elapsed_ms < subject_token_partition._SUSPECT_TIMEOUT_MS
        )
        if allow_fast_empty and is_fast_empty:
            return [], None, None, 0
        confirmed_fast_empties = confirmed_fast_empties + 1 if is_fast_empty else 0
        if confirmed_fast_empties >= 2:
            return [], None, None, 0
        if attempt < 2 and await subject_token_partition._is_stopped_during_sleep(
            runner.stop_event, subject_token_partition._FALSE_EMPTY_RETRY_DELAYS[attempt]
        ):
            stopped = subject_token_partition._PageFetchOutcome(None, None, "subject_token_scan_stopped", 0)
            return None, None, stopped, 0
    incomplete = subject_token_partition._PageFetchOutcome(None, None, "subject_token_org_discovery_incomplete", 0)
    return None, None, incomplete, 0


async def _discover_typed_organizations(
    runner: Any,
    start_url: str,
    *,
    cursor_prefix: str,
) -> tuple[list[dict[str, Any]] | None, Any]:
    """Paginate a filtered Organization?type=... seed list, allowing legitimately empty results."""
    from process import provider_directory_subject_token_partition as subject_token_partition

    url: str | None = start_url
    seen_urls: set[str] = set()
    collected_entries: list[dict[str, Any]] = []
    seen_raw_ids: set[str] = set()
    page_index = 0
    max_total = 0
    while url:
        if url in seen_urls:
            return None, subject_token_partition._PageFetchOutcome(None, None, "subject_token_org_discovery_loop", 0)
        seen_urls.add(url)
        org_entries, resolved_next, failure, page_total = await _fetch_organization_list_page(
            runner,
            url,
            page_index,
            cursor_prefix=cursor_prefix,
            allow_fast_empty=(page_index == 0),
            known_total=max_total - len(seen_raw_ids),
        )
        if failure is not None or org_entries is None:
            return None, failure
        max_total = max(max_total, page_total)
        for entry in org_entries:
            raw_id = entry["resource"].get("id")
            if isinstance(raw_id, str) and raw_id and raw_id not in seen_raw_ids:
                seen_raw_ids.add(raw_id)
                collected_entries.append(entry)
        url = resolved_next
        page_index += 1
    if max_total > len(seen_raw_ids):
        return None, subject_token_partition._PageFetchOutcome(None, None, "subject_token_org_discovery_incomplete", 0)
    return collected_entries, None


def _collect_insurer_ids(
    insurer: subject_token_fhir.InsurerDirectoryEndpoint,
    network_entries: list[dict[str, Any]],
) -> set[str]:
    insurer_raw_ids: set[str] = {insurer.insurer_raw_id}
    for entry in network_entries:
        part_of_ref = (entry["resource"].get("partOf") or {}).get("reference")
        if isinstance(part_of_ref, str) and part_of_ref.startswith("Organization/"):
            raw_parent = part_of_ref.split("/", 1)[1].strip()
            if raw_parent:
                insurer_raw_ids.add(raw_parent)
    return insurer_raw_ids


def _parse_org_entry(runner: Any, entry: dict[str, Any], source_url: str) -> dict[str, Any] | None:
    parsed = runner.directory.parse_fhir_resource(
        runner.request.source_record["source_id"],
        entry["resource"],
        resource_url=runner.directory._clean_text(entry.get("fullUrl")),
        acquisition=runner.directory._rest_bundle_acquisition(entry, source_url, runner.request.source_record),
        run_id=runner.request.run_id,
        normalize_location_contacts=False,
    )
    if parsed is not None and parsed[0] is runner.request.model:
        return parsed[1]
    return None


async def fetch_organization_seeds(runner: Any) -> tuple[list[dict[str, Any]] | None, int, Any]:
    """Fetch Plan-Net network and payer Organizations plus missing insurer parents."""
    insurer = runner.insurer
    network_list_url = subject_token_fhir.build_network_list_url(insurer, runner.effective_page_count)
    payer_list_url = subject_token_fhir.build_payer_list_url(insurer, runner.effective_page_count)
    network_entries, network_failure = await _discover_typed_organizations(
        runner, network_list_url, cursor_prefix="ntwk-discovery"
    )
    if network_failure is not None or network_entries is None:
        return None, 0, network_failure
    payer_entries, payer_failure = await _discover_typed_organizations(
        runner, payer_list_url, cursor_prefix="payer-discovery"
    )
    if payer_failure is not None or payer_entries is None:
        return None, 0, payer_failure
    parsed_rows: list[dict[str, Any]] = []
    seen_insurer_ids: set[str] = set()
    for entry in network_entries:
        org_record = _parse_org_entry(runner, entry, network_list_url)
        if org_record is not None:
            parsed_rows.append(org_record)
    for entry in payer_entries:
        raw_id = entry["resource"].get("id")
        if isinstance(raw_id, str) and raw_id:
            seen_insurer_ids.add(raw_id)
        org_record = _parse_org_entry(runner, entry, payer_list_url)
        if org_record is not None:
            parsed_rows.append(org_record)
    from urllib.parse import quote

    for raw_insurer_id in sorted(_collect_insurer_ids(insurer, network_entries) - seen_insurer_ids):
        read_url = f"{insurer.api_base}/Organization/{quote(raw_insurer_id, safe='')}"
        outcome = await runner._fetch_url(read_url, cursor_key=f"org-seed:{raw_insurer_id}", is_data_page=False)
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline:
            return None, 0, outcome
        if (
            outcome.status_code == 200
            and not outcome.error
            and isinstance(outcome.bundle, dict)
            and outcome.bundle.get("resourceType") == "Organization"
            and outcome.bundle.get("id") == raw_insurer_id
        ):
            org_record = _parse_org_entry(runner, {"resource": outcome.bundle, "fullUrl": read_url}, read_url)
            if org_record is not None:
                parsed_rows.append(org_record)
    return parsed_rows, len(network_entries), None


async def probe_collection_total(
    runner: Any,
    *,
    resource_type: str,
    cursor_key: str,
) -> tuple[int | None, Any]:
    """Read Bundle.total for a collection, verifying empty searchsets and continuations."""
    from process import provider_directory_subject_token_partition as subject_token_partition

    probe_url = subject_token_fhir.build_partition_url(
        runner.insurer,
        resource_type,
        offset=0,
        page_count=1,
        include_related=False,
    )
    fast_absent_total_empties = 0
    for attempt in range(3):
        outcome = await runner._fetch_url(
            probe_url,
            cursor_key=f"{cursor_key}:t{attempt}" if attempt else cursor_key,
            is_data_page=True,
        )
        runner.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, outcome
        if not is_searchset_bundle(outcome.bundle):
            return None, subject_token_partition._PageFetchOutcome(None, None, "subject_token_invalid_searchset", 0)
        raw_total = outcome.bundle.get("total")
        entries = runner.directory._bundle_entries(outcome.bundle)
        try:
            resolved_next = subject_token_fhir.next_link(
                runner.directory, runner.request.source_record, probe_url, outcome.bundle
            )
        except ValueError as exc:
            return None, subject_token_partition._PageFetchOutcome(None, None, str(exc), 0)
        if isinstance(raw_total, int) and raw_total > 0:
            return raw_total, None
        if entries:
            return None, None
        is_fast_terminal_empty = (
            resolved_next is None and outcome.elapsed_ms < subject_token_partition._SUSPECT_TIMEOUT_MS
        )
        if is_fast_terminal_empty and raw_total == 0:
            return 0, None
        if is_fast_terminal_empty and raw_total is None:
            fast_absent_total_empties += 1
            if fast_absent_total_empties >= 2:
                return 0, None
        else:
            fast_absent_total_empties = 0
        if attempt < 2 and await subject_token_partition._is_stopped_during_sleep(
            runner.stop_event, subject_token_partition._FALSE_EMPTY_RETRY_DELAYS[attempt]
        ):
            return None, subject_token_partition._PageFetchOutcome(None, None, "subject_token_scan_stopped", 0)
    return None, subject_token_partition._PageFetchOutcome(None, None, "subject_token_total_probe_incomplete", 0)


async def _resolve_ceiling(
    runner: Any,
    *,
    resource_type: str,
    max_ceiling: int,
    cursor_prefix: str,
) -> tuple[int | None, Any]:
    total, failure = await probe_collection_total(
        runner,
        resource_type=resource_type,
        cursor_key=f"{cursor_prefix}:total",
    )
    if failure is not None:
        return None, failure
    if total is not None:
        if total > 0:
            runner._record_observed_total(total)
        return min(total, max_ceiling), None
    return await runner._estimate_ceiling(
        initial_step=subject_token_fhir.WINDOW_SIZE,
        max_ceiling=max_ceiling,
        cursor_prefix=cursor_prefix,
    )


def _empty_plan(resource_type: str, page_count: int, *, seeded_networks: bool = False) -> dict[str, Any]:
    plan_by_field: dict[str, Any] = {
        "version": 1,
        "resource_type": resource_type,
        "page_count": page_count,
        "is_empty": True,
        "partitions": [],
    }
    if seeded_networks:
        plan_by_field["seeded_networks"] = True
    return plan_by_field


async def initialize_organization_plan(
    runner: Any,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], Any]:
    """Seed network/payer Organizations and build unfiltered Organization offset windows."""
    seed_rows, network_count, seed_failure = await fetch_organization_seeds(runner)
    if seed_failure is not None or seed_rows is None:
        return None, [], seed_failure
    ceiling, probe_failure = await _resolve_ceiling(
        runner,
        resource_type="Organization",
        max_ceiling=_MAX_ORG_CEILING,
        cursor_prefix="org",
    )
    if probe_failure is not None or ceiling is None:
        return None, [], probe_failure
    if ceiling == 0 and not seed_rows:
        plan_by_field = _empty_plan("Organization", runner.effective_page_count, seeded_networks=True)
    else:
        effective_ceiling = ceiling if ceiling > 0 else max(len(seed_rows), 1)
        partitions = subject_token_fhir.build_offset_partitions(
            prefix="org",
            ceiling=effective_ceiling,
            window_size=subject_token_fhir.WINDOW_SIZE,
        )
        plan_by_field = {
            "version": 1,
            "resource_type": "Organization",
            "page_count": runner.effective_page_count,
            "seeded_networks": True,
            "partitions": partitions,
        }
        if runner.observed_total:
            plan_by_field["observed_total"] = runner.observed_total
    _LOGGER.info(
        "Insurer %s Organization plan ready: seed_networks=%s total=%s partitions=%s",
        runner.insurer.entry_id,
        network_count,
        ceiling,
        len(plan_by_field["partitions"]),
    )
    return plan_by_field, seed_rows, None


async def initialize_collection_plan(
    runner: Any,
    *,
    resource_type: str,
) -> tuple[dict[str, Any] | None, Any]:
    """Build unfiltered offset-partitioned scan windows for OrganizationAffiliation or PractitionerRole."""
    prefix = "oa" if resource_type == "OrganizationAffiliation" else "pr"
    max_ceiling = _MAX_AFFILIATION_CEILING if resource_type == "OrganizationAffiliation" else _MAX_ROLE_CEILING
    ceiling, failure = await _resolve_ceiling(
        runner,
        resource_type=resource_type,
        max_ceiling=max_ceiling,
        cursor_prefix=prefix,
    )
    if failure is not None or ceiling is None:
        return None, failure
    if ceiling == 0:
        plan_by_field = _empty_plan(resource_type, runner.effective_page_count)
    else:
        partitions = subject_token_fhir.build_offset_partitions(
            prefix=prefix,
            ceiling=ceiling,
            window_size=subject_token_fhir.WINDOW_SIZE,
        )
        plan_by_field = {
            "version": 1,
            "resource_type": resource_type,
            "page_count": runner.effective_page_count,
            "partitions": partitions,
        }
        if runner.observed_total:
            plan_by_field["observed_total"] = runner.observed_total
    _LOGGER.info(
        "Insurer %s %s plan ready: total=%s partitions=%s",
        runner.insurer.entry_id,
        resource_type,
        ceiling,
        len(plan_by_field["partitions"]),
    )
    return plan_by_field, None
