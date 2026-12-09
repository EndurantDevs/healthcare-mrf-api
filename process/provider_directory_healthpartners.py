# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HealthPartners Provider Directory FHIR R4 acquisition helpers."""

from __future__ import annotations

import hashlib
import json
import urllib.parse
from typing import Any

ENTRY_ID = "healthpartners"
SOURCE_ID = "pdfhir_fb919d6a095fc5c3fd278328"
API_BASE = "https://api-developerportal.healthpartners.com/interop/external/provider-directory/fhir"
TOKEN_URL = "https://auth.healthpartners.com/am/oauth2/realms/root/realms/alpha/access_token"
DOC_URL = "https://developerportal.healthpartners.com/provider-directory/"

CRAWLED_RESOURCES = (
    "InsurancePlan",
    "OrganizationAffiliation",
    "PractitionerRole",
)
NODE_RESOURCES = (
    "Practitioner",
    "Organization",
    "Location",
)
ALL_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
RESOURCES = ALL_RESOURCES
NODE_REFERENCE_FIELDS = {
    "Location": {"Organization": ("managing_organization_ref",)},
    "Organization": {"Organization": ("part_of_ref",)},
}

PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 90
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 1
COOLDOWN_RETRY_CAP = 75
COOLDOWN_429_FALLBACK_SECONDS = 60.0
REPAIR_BATCH_SIZE = 50
REPAIR_BATCH_PAGE_COUNT = 100
REPAIR_ROUNDS = 3

REFERENCE_CLOSURE_ERROR = "healthpartners_reference_closure_failed"
REQUIRED_NETWORK_MISSING_ERROR = "healthpartners_required_network_missing"
_INCLUDE_CACHE_KEY = "_healthpartners_include_digests"


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical HealthPartners Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def start_url(directory: Any, url: str) -> str:
    """Attach _include=* so crawled link collections carry referenced nodes in each page."""
    return directory._url_with_replaced_query_item(url, "_include", "*")


def cooldown_retry_cap(directory: Any, source_record: dict[str, Any], default_cap: int) -> int:
    """Allow an hourly-throttled run to wait out a full 60-minute window reset on HTTP 429."""
    return COOLDOWN_RETRY_CAP if is_source(directory, source_record) else default_cap


def cooldown_429_fallback_seconds(directory: Any, source_record: dict[str, Any], default_seconds: float) -> float:
    """Wait 10 minutes between fallback 429 probes when no Retry-After header is returned."""
    return COOLDOWN_429_FALLBACK_SECONDS if is_source(directory, source_record) else default_seconds


def _include_cache_owner(source_record: dict[str, Any]) -> dict[str, Any]:
    """Attach include deduplication state to the acquisition-scoped pacing container."""
    pacing_state = source_record.get("_provider_directory_request_pacing_state")
    return pacing_state if isinstance(pacing_state, dict) else source_record


def _resource_observation_digest(resource: dict[str, Any]) -> bytes:
    """Hash one included FHIR resource payload so changed observations bypass deduplication."""
    encoded = json.dumps(resource, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).digest()


async def page_entries(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    response_payload: dict[str, Any],
    page_url: str,
    persist: Any,
    run_id: str | None,
) -> list[dict[str, Any]]:
    """Persist changed included A6 nodes once per observation and return only primary matches."""
    entries = directory._bundle_entries(response_payload)
    if not is_source(directory, source_record):
        return entries
    digest_by_key = _include_cache_owner(source_record).setdefault(_INCLUDE_CACHE_KEY, {})
    matches: list[dict[str, Any]] = []
    included_by_model: dict[Any, dict[str, dict[str, Any]]] = {}
    for entry in entries:
        resource = entry.get("resource")
        if not isinstance(resource, dict):
            continue
        entry_type = resource.get("resourceType")
        if entry_type == "OperationOutcome":
            continue
        if entry_type == resource_type:
            matches.append(entry)
            continue
        if entry_type not in NODE_RESOURCES or persist is None:
            continue
        resource_id = directory._clean_text(resource.get("id"))
        if not resource_id:
            continue
        key = f"{entry_type}/{resource_id}"
        observation_digest = _resource_observation_digest(resource)
        if digest_by_key.get(key) == observation_digest:
            continue
        parsed = directory.parse_fhir_resource(
            source_record["source_id"],
            resource,
            resource_url=directory._clean_text(entry.get("fullUrl")),
            acquisition=directory._rest_bundle_acquisition(entry, page_url, source_record),
            run_id=run_id,
            normalize_location_contacts=False,
        )
        if parsed:
            digest_by_key[key] = observation_digest
            included_by_model.setdefault(parsed[0], {})[resource_id] = parsed[1]
    for model, rows_by_id in included_by_model.items():
        await persist(model, list(rows_by_id.values()))
    return matches


async def _missing_required_networks(directory: Any, dataset_id: str) -> set[str]:
    """Return InsurancePlan network Organization IDs absent from stored Organization rows."""
    from process import provider_directory_uhc_scan as uhc_scan

    required_ids: set[str] = set()
    async for plan_row in uhc_scan._stored_rows(directory, dataset_id, "InsurancePlan"):
        for _target_type, reference, _field in directory._row_linked_reference_candidates(
            plan_row, {"Organization": ("network_refs",)}
        ):
            key = directory._reference_resource_key(reference, "Organization")
            if key:
                required_ids.add(key[1])
    if not required_ids:
        return set()
    stored_org_ids = {
        directory._clean_text(org_row.get("resource_id"))
        async for org_row in uhc_scan._stored_rows(directory, dataset_id, "Organization")
    }
    return required_ids - stored_org_ids


def _batch_id_url(target_type: str, resource_ids: list[str]) -> str:
    encoded_ids = urllib.parse.quote(",".join(resource_ids), safe=",")
    return f"{API_BASE}/{target_type}?_id={encoded_ids}&_count={REPAIR_BATCH_PAGE_COUNT}"


def _parse_batch_searchset(
    directory: Any,
    source_record: dict[str, Any],
    target_type: str,
    expected_ids: set[str],
    searchset_bundle: dict[str, Any],
    batch_url: str,
    run_id: str | None,
) -> tuple[list[tuple[Any, dict[str, Any]]], set[str], bool]:
    """Parse matching target resources from one non-paginated _id batch searchset."""
    fetched_ids: set[str] = set()
    parsed_entries: list[tuple[Any, dict[str, Any]]] = []
    for entry in directory._bundle_entries(searchset_bundle):
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != target_type:
            continue
        resource_id = directory._clean_text(resource.get("id"))
        if not resource_id or resource_id not in expected_ids or resource_id in fetched_ids:
            continue
        parsed = directory.parse_fhir_resource(
            source_record["source_id"],
            resource,
            resource_url=directory._clean_text(entry.get("fullUrl"))
            or f"{API_BASE}/{target_type}/{urllib.parse.quote(resource_id, safe='')}",
            acquisition=directory._rest_bundle_acquisition(entry, batch_url, source_record),
            run_id=run_id,
            normalize_location_contacts=False,
        )
        if parsed is None:
            return [], set(), True
        fetched_ids.add(resource_id)
        parsed_entries.append(parsed)
    return parsed_entries, fetched_ids, False


async def _fetch_missing_batch(
    directory: Any,
    source_record: dict[str, Any],
    target_type: str,
    resource_ids: list[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[list[tuple[Any, dict[str, Any]]], set[str], set[str], bool]:
    """Batch-read missing IDs; absent IDs in a complete HTTP 200 bundle are confirmed dangling."""
    batch_url = _batch_id_url(target_type, resource_ids)
    effective_timeout = directory._source_resource_timeout(source_record, target_type, timeout)
    fetch_result = await directory._fetch_source_json(source_record, batch_url, timeout=effective_timeout)
    status_code, searchset_bundle, fetch_error, _elapsed = fetch_result
    cooldown_retry = getattr(directory, "_retry_rest_pagination_after_cooldown", None)
    if (status_code != 200 or fetch_error is not None) and callable(cooldown_retry):
        cooldown = await cooldown_retry(
            source_record, batch_url, fetch_result, timeout=effective_timeout, deadline_at=None
        )
        status_code, searchset_bundle, fetch_error, _elapsed = cooldown.fetch_result
    if (
        status_code != 200
        or fetch_error is not None
        or not isinstance(searchset_bundle, dict)
        or searchset_bundle.get("resourceType") != "Bundle"
        or searchset_bundle.get("type") != "searchset"
        or directory._next_link(searchset_bundle) is not None
    ):
        return [], set(), set(), True

    expected_ids = set(resource_ids)
    parsed_entries, fetched_ids, has_parse_error = _parse_batch_searchset(
        directory, source_record, target_type, expected_ids, searchset_bundle, batch_url, run_id
    )
    if has_parse_error:
        return [], set(), set(), True
    return parsed_entries, fetched_ids, expected_ids - fetched_ids, False


def _reference_fields_by_source(directory: Any) -> dict[str, dict[str, tuple[str, ...]]]:
    """Combine crawled-resource and second-hop node reference field descriptors."""
    from process import provider_directory_uhc_scan as uhc_scan

    fields_by_source = uhc_scan.reference_fields(directory, set(ALL_RESOURCES), CRAWLED_RESOURCES, NODE_RESOURCES)
    for source_type, target_map in NODE_REFERENCE_FIELDS.items():
        merged_by_target = dict(fields_by_source.get(source_type, {}))
        for target_type, fields in target_map.items():
            merged_by_target[target_type] = tuple(dict.fromkeys((*merged_by_target.get(target_type, ()), *fields)))
        fields_by_source[source_type] = merged_by_target
    return fields_by_source


async def _persist_parsed_entries(persist: Any, parsed_entries: list[tuple[Any, dict[str, Any]]]) -> None:
    """Group parsed reference-closure entries by model and persist each batch."""
    rows_by_model: dict[Any, list[dict[str, Any]]] = {}
    for model, parsed_row in parsed_entries:
        rows_by_model.setdefault(model, []).append(parsed_row)
    for model, model_rows in rows_by_model.items():
        await persist(model, model_rows)


async def _repair_round_batches(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    missing_keys: list[tuple[str, str]],
    counts_by_type: dict[str, dict[str, int]],
    *,
    timeout: int,
    run_id: str | None,
) -> list[tuple[str, str]]:
    """Fetch one round's missing node references in bounded _id batches."""
    ids_by_type: dict[str, list[str]] = {}
    for target_type, resource_id in sorted(missing_keys):
        ids_by_type.setdefault(target_type, []).append(resource_id)
    failed_keys: list[tuple[str, str]] = []
    for target_type, resource_ids in ids_by_type.items():
        for offset in range(0, len(resource_ids), REPAIR_BATCH_SIZE):
            chunk = resource_ids[offset : offset + REPAIR_BATCH_SIZE]
            parsed_entries, fetched_ids, dangling_ids, batch_failed = await _fetch_missing_batch(
                directory, source_record, target_type, chunk, timeout=timeout, run_id=run_id
            )
            if batch_failed:
                counts_by_type[target_type]["failed"] += len(chunk)
                failed_keys.extend((target_type, rid) for rid in chunk)
                continue
            if parsed_entries:
                await _persist_parsed_entries(persist, parsed_entries)
            counts_by_type[target_type]["fetched"] += len(fetched_ids)
            counts_by_type[target_type]["dangling"] += len(dangling_ids)
    return failed_keys


async def _repair_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    dataset_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, dict[str, int]], list[tuple[str, str]]]:
    """Close missing node references in bounded _id batches without per-ID fallback."""
    from process import provider_directory_uhc_scan as uhc_scan
    from process.provider_directory_stage2_progress import emit_stage2_progress

    fields_by_source = _reference_fields_by_source(directory)
    counts_by_type = {rt: {"fetched": 0, "dangling": 0, "failed": 0} for rt in NODE_RESOURCES}
    attempted_keys: set[tuple[str, str]] = set()
    failed_keys: list[tuple[str, str]] = []
    watermark = None

    for repair_round in range(REPAIR_ROUNDS + 1):
        round_number = repair_round + 1
        await emit_stage2_progress(
            f"reference_closure:round={round_number}",
            is_forced=True,
            counters_by_name={"reference_closure_round": round_number},
        )
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key[0] in NODE_RESOURCES and key not in attempted_keys]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            if missing_keys and repair_round == REPAIR_ROUNDS:
                failed_keys.extend(missing_keys)
            break
        attempted_keys.update(missing_keys)
        await emit_stage2_progress(
            f"reference_closure:round={round_number}:fetch={len(missing_keys)}",
            is_forced=True,
            counters_by_name={
                "reference_closure_round": round_number,
                "reference_closure_attempted": len(attempted_keys),
            },
        )
        failed_keys = await _repair_round_batches(
            directory, source_record, persist, missing_keys, counts_by_type, timeout=timeout, run_id=run_id
        )
        if failed_keys:
            break
    return counts_by_type, failed_keys


def _record_node_completion(
    directory: Any,
    stored_by_type: dict[str, int],
    completion_context: dict[str, Any] | None,
) -> None:
    """Record A6 node completion stats once _include=* extraction and reference closure succeed."""
    if not isinstance(completion_context, dict):
        return
    stats_by_type = completion_context.get("stats_by_type")
    completion_by_type = completion_context.get("completion_by_type")
    source_ids = completion_context.get("source_ids")
    for node_type in NODE_RESOURCES:
        node_count = stored_by_type.get(node_type, 0)
        node_result = directory.ResourceFetchResult(
            model=directory.RESOURCE_MODELS_BY_TYPE[node_type],
            rows=[],
            rows_fetched=node_count,
            rows_written=node_count,
            pages_fetched=0,
            complete=True,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
            error=None,
            fetch_mode="reference_closure",
        )
        if isinstance(stats_by_type, dict):
            directory._record_resource_fetch_stats(stats_by_type, node_type, node_result)
        if completion_by_type is not None and source_ids:
            directory._record_resource_completion(completion_by_type, node_type, list(source_ids), node_result)


async def close_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
    completion_context: dict[str, Any] | None = None,
) -> None:
    """Close missing node references after the three _include=* collection scans complete."""
    if not is_source(directory, source_record):
        return
    from process import provider_directory_uhc_scan as uhc_scan

    try:
        crawled_diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in CRAWLED_RESOURCES]
        if not all(
            diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in crawled_diagnostics
        ):
            return
        dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
        if not dataset_id or not directory.is_source_storage_required():
            for diagnostic in crawled_diagnostics:
                assert diagnostic is not None
                diagnostic["error"] = REFERENCE_CLOSURE_ERROR
            return

        counts_by_type, failed_keys = await _repair_references(
            directory, source_record, persist, dataset_id, timeout=timeout, run_id=run_id
        )
        missing_required_nets = await _missing_required_networks(directory, dataset_id)
        stored_by_type = await uhc_scan.stored_resource_counts(directory, dataset_id, ALL_RESOURCES)
        count_by_type.update({node_type: stored_by_type.get(node_type, 0) for node_type in NODE_RESOURCES})
        for resource_type, diagnostic in zip(CRAWLED_RESOURCES, crawled_diagnostics):
            assert diagnostic is not None
            diagnostic["healthpartners_acquisition"] = {
                "rows_stored": stored_by_type.get(resource_type, 0),
                "node_rows_stored": {node_type: stored_by_type.get(node_type, 0) for node_type in NODE_RESOURCES},
                "reference_closure": counts_by_type,
                "failed_references": len(failed_keys),
                "missing_required_networks": sorted(missing_required_nets),
            }
            if failed_keys:
                diagnostic["error"] = REFERENCE_CLOSURE_ERROR
            elif missing_required_nets:
                diagnostic["error"] = REQUIRED_NETWORK_MISSING_ERROR
        if not failed_keys and not missing_required_nets:
            _record_node_completion(directory, stored_by_type, completion_context)
    finally:
        _include_cache_owner(source_record).pop(_INCLUDE_CACHE_KEY, None)
