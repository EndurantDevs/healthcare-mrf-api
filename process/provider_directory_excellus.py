# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Lifetime Healthcare (Excellus / Univera) public FHIR transport, seed retirement, and reference closure."""

from __future__ import annotations

import asyncio
import logging
import os
import re
from collections import Counter
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

from sqlalchemy import Text, and_, case, literal
from sqlalchemy.dialects.postgresql import JSONB, array

from process.provider_directory_fhir_response import is_access_denied_outcome

_LOGGER = logging.getLogger(__name__)

API_BASE = "https://fhir.excellusbcbs.com/fhir/api"
SOURCE_ID = "pdfhir_16514e416a13c8b817e820bf"
ENTRY_ID = "excellus-provider-directory"
DOC_URL = "https://news.excellusbcbs.com/developer-info/interoperability-apis"

RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
FETCH_ORDER = (
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
    "Location",
    "InsurancePlan",
)

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
CONCURRENCY_ENV = "HLTHPRT_EXCELLUS_CONCURRENCY"
DEFAULT_CONCURRENCY = 24
MAX_CONCURRENCY = 48
PARTITION_PLAN_KEY = "excellus_partition_plan"

PAYER_ORG_IDS = ("10-40-0001", "10-40-0002")
PRIMARY_PAYER_ORG_ID = "10-40-0001"
PAYER_ID_PREFIX = "10-40-"
NETWORK_ID_PREFIX = "10-50-"
NETWORK_ID_RANGE_END = 10_000
NETWORK_BATCH_SIZE = 20
AFFILIATION_BATCH_SIZE = 50
ROLE_BATCH_SIZE = 100
LOCATION_BATCH_SIZE = 100
ORGANIZATION_BATCH_SIZE = 25

REPAIR_CONCURRENCY = 12
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0)
REPAIR_FLUSH_ROWS = 500
REFERENCE_REPAIR_ERROR = "excellus_reference_repair_incomplete"


@dataclass(frozen=True)
class LifetimeEndpointProfile:
    """Brand-scoped configuration for a Lifetime Healthcare public Plan-Net FHIR endpoint."""

    api_base: str
    source_id: str
    entry_id: str
    label: str
    concurrency_env: str
    partition_plan_key: str
    payer_org_ids: tuple[str, ...]
    primary_payer_org_id: str
    diagnostic_key: str
    error_prefix: str
    reference_repair_error: str
    exclude_legacy_network_snapshot: bool = False


EXCELLUS_PROFILE = LifetimeEndpointProfile(
    api_base=API_BASE,
    source_id=SOURCE_ID,
    entry_id=ENTRY_ID,
    label="Excellus",
    concurrency_env=CONCURRENCY_ENV,
    partition_plan_key=PARTITION_PLAN_KEY,
    payer_org_ids=PAYER_ORG_IDS,
    primary_payer_org_id=PRIMARY_PAYER_ORG_ID,
    diagnostic_key="excellus_acquisition",
    error_prefix="excellus",
    reference_repair_error=REFERENCE_REPAIR_ERROR,
    exclude_legacy_network_snapshot=True,
)

RETIRED_SNAPSHOT_KEYS = (
    "provider_directory_network_snapshot",
    "provider_directory_pagination_same_collection",
)
NODE_REFERENCE_FIELDS: dict[str, dict[str, tuple[str, ...]]] = {
    "Location": {"Organization": ("managing_organization_ref",)},
    "Organization": {"Organization": ("part_of_ref",)},
}

_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_NETWORK_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"


def is_valid_id(candidate: Any) -> bool:
    """Accept native FHIR logical IDs that are safe as path segments."""
    return isinstance(candidate, str) and candidate not in {".", ".."} and _FHIR_ID_RE.fullmatch(candidate) is not None


def is_subsetted_resource(resource: dict[str, Any]) -> bool:
    """Return True when the resource meta carries a SUBSETTED tag."""
    meta = resource.get("meta")
    if not isinstance(meta, dict):
        return False
    tags = meta.get("tag")
    if not isinstance(tags, list):
        return False
    return any(isinstance(tag, dict) and tag.get("code") == "SUBSETTED" for tag in tags)


def is_network_organization(directory: Any, resource: dict[str, Any]) -> bool:
    """Identify Plan-Net network Organizations by canonical OrgTypeCS ntwk coding."""
    return any(
        coding.get("code") == "ntwk" and coding.get("system") == _NETWORK_TYPE_SYSTEM
        for coding in directory._codings(resource.get("type"))
    )


def is_source(
    directory: Any,
    source_record: dict[str, Any],
    *,
    profile: LifetimeEndpointProfile = EXCELLUS_PROFILE,
) -> bool:
    """Match a Lifetime Healthcare public FHIR endpoint configured for full A6 acquisition."""
    canonical = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if canonical != profile.api_base:
        return False
    if profile.exclude_legacy_network_snapshot:
        metadata = directory._source_metadata(source_record)
        return "provider_directory_network_snapshot" not in metadata
    return True


def partition_concurrency(profile: LifetimeEndpointProfile = EXCELLUS_PROFILE) -> int:
    """Return bounded worker concurrency for Lifetime Healthcare partitioned scans."""
    raw = os.getenv(profile.concurrency_env, "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = DEFAULT_CONCURRENCY
    else:
        parsed = DEFAULT_CONCURRENCY
    return max(1, min(MAX_CONCURRENCY, parsed))


def request_concurrency(
    directory: Any,
    source_records: list[dict[str, Any]],
    *,
    profile: LifetimeEndpointProfile = EXCELLUS_PROFILE,
) -> int:
    """Size the verified HTTP connector pool when a Lifetime Healthcare source is active."""
    if not any(is_source(directory, entry, profile=profile) for entry in source_records):
        return 0
    return min(100, max(partition_concurrency(profile) * 2, 32))


def is_partition_or_continuation_url(directory: Any, url: str, *, api_base: str = API_BASE) -> bool:
    """Recognize partition, _id batch, or direct-read URLs eligible for proxy rotation on HTTP 403."""
    if directory._has_fhir_continuation_query(url):
        return True
    parsed = urlsplit(url)
    query_names = {name.lower() for name, _value in parse_qsl(parsed.query, keep_blank_values=True)}
    if query_names & {"_id", "_searchmeta", "_page", "family", "name", "network"}:
        return True
    base_path = urlsplit(api_base).path.rstrip("/")
    rel_parts = [part for part in parsed.path.removeprefix(base_path).strip("/").split("/") if part]
    return len(rel_parts) == 2 and rel_parts[0] in RESOURCES and is_valid_id(rel_parts[1])


def is_confirmed_not_found(status_code: int | None, response_body: Any) -> bool:
    """Recognize genuine upstream 404/410 absence while rejecting unreadable or access-denied responses."""
    if status_code not in {404, 410}:
        return False
    if not isinstance(response_body, dict):
        return False
    if is_access_denied_outcome(response_body):
        return False
    return True


def build_direct_read_url(resource_type: str, resource_id: str, *, api_base: str = API_BASE) -> str:
    """Build an exact same-origin FHIR read URL for one logical ID."""
    return f"{api_base}/{resource_type}/{resource_id}"


def build_id_batch_url(
    resource_type: str,
    resource_ids: list[str],
    *,
    count: int = PAGE_COUNT,
    api_base: str = API_BASE,
) -> str:
    """Build a bounded same-origin _id batch search URL."""
    query = urlencode({"_id": ",".join(resource_ids), "_count": count})
    return f"{api_base}/{resource_type}?{query}"


async def fetch_gzip_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous Excellus FHIR JSON with gzip compression over the active source session."""
    del source_record
    pinned_session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    active_session = (
        pinned_session
        if pinned_session is not None and not pinned_session.closed
        else directory._SOURCE_HTTP_SESSION.get()
    )
    if active_session is not None and not active_session.closed:
        return await directory._fetch_json_with_source_session(
            active_session,
            url,
            timeout=timeout,
            allow_redirects=True,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        allow_gzip=True,
    )


def retired_snapshot_condition_sql(target_metadata: str, incoming_metadata: str) -> str:
    """Match an existing legacy A2 institutional snapshot row upgrading to full A6."""
    return (
        f"(({target_metadata} ? 'provider_directory_network_snapshot') "
        f"AND {incoming_metadata} ->> 'provider_directory_coverage_mode' = 'full')"
    )


def retired_snapshot_condition_expression(target_metadata: Any, incoming_metadata: Any) -> Any:
    """Expression twin of retired_snapshot_condition_sql for VALUES upserts."""
    return and_(
        target_metadata.has_key("provider_directory_network_snapshot"),
        incoming_metadata.op("->>")(literal("provider_directory_coverage_mode")) == literal("full"),
    )


def retired_metadata_value_sql(target_metadata: str, incoming_metadata: str) -> str:
    """Return the JSONB expression that strips retired snapshot keys before merging incoming seed metadata."""
    keys = ", ".join(f"'{key}'" for key in RETIRED_SNAPSHOT_KEYS)
    return f"({target_metadata} - ARRAY[{keys}]::text[]) || {incoming_metadata}"


def retired_metadata_value_expression(target_metadata: Any, incoming_metadata: Any) -> Any:
    """Expression twin of retired_metadata_value_sql for VALUES upserts."""
    return target_metadata.op("-")(array(RETIRED_SNAPSHOT_KEYS, type_=Text)).op("||")(incoming_metadata)


def retired_metadata_sql(target_metadata: str, incoming_metadata: str, otherwise: str) -> str:
    """Drop legacy institutional-snapshot keys when a seed upgrades to full acquisition."""
    retired = retired_metadata_value_sql(target_metadata, incoming_metadata)
    return (
        f"CASE WHEN {retired_snapshot_condition_sql(target_metadata, incoming_metadata)} "
        f"THEN {retired} ELSE {otherwise} END"
    )


def retired_metadata_expression(target_metadata: Any, incoming_metadata: Any, otherwise: Any) -> Any:
    """Expression twin of retired_metadata_sql for VALUES upserts."""
    retired = retired_metadata_value_expression(target_metadata, incoming_metadata)
    return case((retired_snapshot_condition_expression(target_metadata, incoming_metadata), retired), else_=otherwise)


def retired_endpoint_sql(target_prefix: str, incoming_prefix: str, otherwise: str) -> str:
    """Move an upgraded legacy snapshot row to the new full-acquisition endpoint ID."""
    condition = retired_snapshot_condition_sql(
        f'{target_prefix}."metadata_json"::jsonb',
        f'{incoming_prefix}."metadata_json"::jsonb',
    )
    incoming = f'{incoming_prefix}."endpoint_id"'
    return f"CASE WHEN {condition} THEN {incoming} ELSE {otherwise} END"


def retired_endpoint_expression(table: Any, excluded: Any, otherwise: Any) -> Any:
    """Expression twin of retired_endpoint_sql for VALUES upserts."""
    condition = retired_snapshot_condition_expression(
        table.c.metadata_json.cast(JSONB), excluded.metadata_json.cast(JSONB)
    )
    return case((condition, excluded.endpoint_id), else_=otherwise)


def _parse_single_resource(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    resource_body: dict[str, Any],
    resource_url: str,
    *,
    run_id: str | None,
) -> tuple[type, dict[str, Any]] | None:
    del resource_type
    return directory.parse_fhir_resource(
        source_record["source_id"],
        resource_body,
        resource_url=resource_url,
        acquisition=directory._rest_bundle_acquisition(
            {"resource": resource_body, "fullUrl": resource_url}, resource_url, source_record
        ),
        run_id=run_id,
        normalize_location_contacts=False,
    )


async def _fetch_single_repair_node(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    resource_id: str,
    *,
    timeout: int,
    run_id: str | None,
    api_base: str = API_BASE,
) -> tuple[str, tuple[type, dict[str, Any]] | None]:
    """Read one missing referenced node by direct GET with bounded transient retry."""
    from process import provider_directory_source_proxy as source_proxy

    url = build_direct_read_url(resource_type, resource_id, api_base=api_base)
    effective_timeout = max(timeout, REQUEST_TIMEOUT_SECONDS)
    cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(f"repair:{resource_type}:{resource_id}")
    try:
        for attempt in range(len(REPAIR_RETRY_DELAYS) + 1):
            status, resource_body, error, _elapsed = await directory._fetch_source_json(
                source_record, url, timeout=effective_timeout
            )
            if (
                status == 200
                and not error
                and isinstance(resource_body, dict)
                and resource_body.get("resourceType") == resource_type
                and resource_body.get("id") == resource_id
                and not is_subsetted_resource(resource_body)
            ):
                parsed = _parse_single_resource(
                    directory, source_record, resource_type, resource_body, url, run_id=run_id
                )
                return ("found", parsed) if parsed is not None else ("failed", None)
            if is_confirmed_not_found(status, resource_body):
                return "not_found", None
            is_transient = status in {408, 429, 500, 502, 503, 504} or directory._is_transient_source_fetch_failure(
                status, error
            )
            if not is_transient or attempt >= len(REPAIR_RETRY_DELAYS):
                return "failed", None
            await asyncio.sleep(REPAIR_RETRY_DELAYS[attempt])
    finally:
        source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)
    return "failed", None


def _has_next_bundle_link(bundle_body: dict[str, Any]) -> bool:
    return any(
        isinstance(link, dict)
        and link.get("relation") == "next"
        and isinstance(link.get("url"), str)
        and link["url"].strip()
        for link in (bundle_body.get("link") or [])
    )


async def _gather_canceling(coroutines: list[Any]) -> None:
    tasks = [asyncio.create_task(coro) for coro in coroutines]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _parse_batch_repair_entries(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    resource_ids: list[str],
    bundle_body: dict[str, Any],
    *,
    run_id: str | None,
    api_base: str,
) -> dict[str, tuple[type, dict[str, Any]]] | None:
    entries = directory._bundle_entries(bundle_body)
    requested_id_set = set(resource_ids)
    total = bundle_body.get("total")
    if isinstance(total, int) and total > len(resource_ids):
        return None
    parsed_by_id: dict[str, tuple[type, dict[str, Any]]] = {}
    for entry in entries:
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            return None
        rid = resource.get("id")
        if (
            not is_valid_id(rid)
            or rid not in requested_id_set
            or rid in parsed_by_id
            or is_subsetted_resource(resource)
        ):
            return None
        entry_url = directory._clean_text(entry.get("fullUrl")) or build_direct_read_url(
            resource_type, rid, api_base=api_base
        )
        parsed = _parse_single_resource(directory, source_record, resource_type, resource, entry_url, run_id=run_id)
        if parsed is None:
            return None
        parsed_by_id[rid] = parsed
    return None if isinstance(total, int) and total != len(parsed_by_id) else parsed_by_id


async def _fetch_batch_repair_nodes(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    resource_ids: list[str],
    *,
    timeout: int,
    run_id: str | None,
    api_base: str = API_BASE,
) -> dict[str, tuple[type, dict[str, Any]]] | None:
    """Attempt one _id batch lookup; return None when direct-GET fallback is required."""
    from process import provider_directory_source_proxy as source_proxy

    url = build_id_batch_url(resource_type, resource_ids, count=max(PAGE_COUNT, len(resource_ids)), api_base=api_base)
    cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(f"repair:batch:{resource_type}:{resource_ids[0]}")
    try:
        status, bundle_body, error, _elapsed = await directory._fetch_source_json(
            source_record, url, timeout=max(timeout, REQUEST_TIMEOUT_SECONDS)
        )
    finally:
        source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)
    if (
        status != 200
        or error
        or not isinstance(bundle_body, dict)
        or bundle_body.get("resourceType") != "Bundle"
        or _has_next_bundle_link(bundle_body)
    ):
        return None
    return _parse_batch_repair_entries(
        directory, source_record, resource_type, resource_ids, bundle_body, run_id=run_id, api_base=api_base
    )


def _partition_repair_batches(missing_keys: list[tuple[str, str]]) -> list[tuple[str, list[str], bool]]:
    """Group repair keys into batchable groups and direct-GET-only payer IDs."""
    direct_keys: list[tuple[str, list[str], bool]] = []
    ids_by_type: dict[str, list[str]] = {}
    for resource_type, resource_id in missing_keys:
        if resource_type == "Organization" and resource_id.startswith(PAYER_ID_PREFIX):
            direct_keys.append((resource_type, [resource_id], False))
        else:
            ids_by_type.setdefault(resource_type, []).append(resource_id)
    batches: list[tuple[str, list[str], bool]] = list(direct_keys)
    for resource_type, ids in ids_by_type.items():
        step = ORGANIZATION_BATCH_SIZE if resource_type == "Organization" else LOCATION_BATCH_SIZE
        for offset in range(0, len(ids), step):
            chunk = ids[offset : offset + step]
            batches.append((resource_type, chunk, len(chunk) > 1))
    return batches


@dataclass(frozen=True)
class _RepairOptions:
    """Shared execution options for one post-scan reference closure run."""

    semaphore: asyncio.Semaphore
    timeout: int
    run_id: str | None
    api_base: str


async def _fetch_repair_batch_outcomes(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    ids: list[str],
    use_batch: bool,
    options: _RepairOptions,
) -> tuple[dict[str, tuple[type, dict[str, Any]]], list[tuple[str, str, tuple[type, dict[str, Any]] | None]]]:
    found_by_id: dict[str, tuple[type, dict[str, Any]]] = {}
    remaining_ids = list(ids)
    if use_batch:
        async with options.semaphore:
            batch_by_id = await _fetch_batch_repair_nodes(
                directory,
                source_record,
                resource_type,
                ids,
                timeout=options.timeout,
                run_id=options.run_id,
                api_base=options.api_base,
            )
        if batch_by_id is not None:
            found_by_id = batch_by_id
            remaining_ids = [rid for rid in ids if rid not in found_by_id]
    direct_outcomes: list[tuple[str, str, tuple[type, dict[str, Any]] | None]] = []
    for rid in remaining_ids:
        async with options.semaphore:
            outcome, parsed = await _fetch_single_repair_node(
                directory,
                source_record,
                resource_type,
                rid,
                timeout=options.timeout,
                run_id=options.run_id,
                api_base=options.api_base,
            )
        direct_outcomes.append((rid, outcome, parsed))
    return found_by_id, direct_outcomes


async def _run_repair_round(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    missing_keys: list[tuple[str, str]],
    counts_by_type: dict[str, Counter[str]],
    *,
    options: _RepairOptions,
) -> list[tuple[str, str]]:
    """Resolve missing references via batched _id lookups with direct-GET confirmation fallback."""
    failed_keys: list[tuple[str, str]] = []
    pending_by_model: dict[type, list[dict[str, Any]]] = {}
    flush_lock = asyncio.Lock()

    async def _flush_pending(*, is_forced: bool) -> None:
        for model, pending_rows in list(pending_by_model.items()):
            if pending_rows and (is_forced or len(pending_rows) >= REPAIR_FLUSH_ROWS):
                batch_rows = list(pending_rows)
                pending_rows.clear()
                await persist(model, batch_rows)

    async def _process_batch(resource_type: str, ids: list[str], use_batch: bool) -> None:
        found_by_id, direct_outcomes = await _fetch_repair_batch_outcomes(
            directory, source_record, resource_type, ids, use_batch, options
        )
        async with flush_lock:
            for parsed in found_by_id.values():
                counts_by_type[resource_type]["found"] += 1
                pending_by_model.setdefault(parsed[0], []).append(parsed[1])
            for rid, outcome, parsed in direct_outcomes:
                counts_by_type[resource_type][outcome] += 1
                if outcome == "found" and parsed is not None:
                    pending_by_model.setdefault(parsed[0], []).append(parsed[1])
                elif outcome == "failed":
                    failed_keys.append((resource_type, rid))
            await _flush_pending(is_forced=False)

    batches = _partition_repair_batches(missing_keys)
    await _gather_canceling([_process_batch(rt, ids, use_batch) for rt, ids, use_batch in batches])
    async with flush_lock:
        await _flush_pending(is_forced=True)
    return failed_keys


async def _repair_missing_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    dataset_id: str,
    *,
    timeout: int,
    run_id: str | None,
    api_base: str = API_BASE,
) -> tuple[dict[str, dict[str, int]], list[tuple[str, str]]]:
    """Repair all missing Organization, Practitioner, and Location references."""
    from process import provider_directory_uhc_scan as uhc_scan

    target_types = ("Organization", "Practitioner", "Location")
    source_types = ("InsurancePlan", "PractitionerRole", "OrganizationAffiliation")
    fields_by_source = uhc_scan.reference_fields(directory, set(RESOURCES), source_types, target_types)
    fields_by_source |= NODE_REFERENCE_FIELDS
    counts_by_type: dict[str, Counter[str]] = {rt: Counter() for rt in target_types}
    attempted_keys: set[tuple[str, str]] = set()
    options = _RepairOptions(
        semaphore=asyncio.Semaphore(REPAIR_CONCURRENCY),
        timeout=timeout,
        run_id=run_id,
        api_base=api_base,
    )

    from process.provider_directory_stage2_progress import emit_closure_round_fetch, emit_closure_round_start

    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_closure_round_start(_LOGGER, "Excellus", dataset_id, repair_round + 1)
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key not in attempted_keys]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, missing_keys
        attempted_keys.update(missing_keys)
        await emit_closure_round_fetch(_LOGGER, "Excellus", repair_round + 1, len(missing_keys), len(attempted_keys))
        failed_keys = await _run_repair_round(
            directory,
            source_record,
            persist,
            missing_keys,
            counts_by_type,
            options=options,
        )
        if failed_keys:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, failed_keys
    return {rt: dict(counter) for rt, counter in counts_by_type.items()}, []


async def _stored_count(directory: Any, dataset_id: str, resource_type: str) -> int:
    from process import provider_directory_uhc_scan as uhc_scan

    return (await uhc_scan.stored_resource_counts(directory, dataset_id, (resource_type,))).get(resource_type, 0)


_DEFAULT_STORED_COUNT = _stored_count


async def _all_stored_counts_by_type(directory: Any, dataset_id: str) -> dict[str, int]:
    from process import provider_directory_uhc_scan as uhc_scan

    if _stored_count is _DEFAULT_STORED_COUNT:
        return await uhc_scan.stored_resource_counts(directory, dataset_id, RESOURCES)
    return {rt: await _stored_count(directory, dataset_id, rt) for rt in RESOURCES}


async def close_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
    profile: LifetimeEndpointProfile = EXCELLUS_PROFILE,
) -> None:
    """Verify referential closure across all six A6 collections and repair missing nodes."""
    from process import provider_directory_excellus_partition as excellus_partition
    from process import provider_directory_uhc_scan as uhc_scan

    crawled_diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in FETCH_ORDER]
    if not all(diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in crawled_diagnostics):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required():
        for diagnostic in crawled_diagnostics:
            assert diagnostic is not None
            diagnostic["error"] = profile.reference_repair_error
        return
    repair_counts, unresolved_keys = await _repair_missing_references(
        directory,
        source_record,
        persist,
        dataset_id,
        timeout=timeout,
        run_id=run_id,
        api_base=profile.api_base,
    )
    stored_by_type = await _all_stored_counts_by_type(directory, dataset_id)
    checkpoint_ctx = source_record.get("_pagination_checkpoint_context")
    root_run_id = getattr(checkpoint_ctx, "acquisition_root_run_id", None) or run_id
    excellus_partition.release_runtime(source_record["source_id"], root_run_id)
    confirmed_not_found = sum(counts.get("not_found", 0) for counts in repair_counts.values())
    for target_type in ("Organization", "Practitioner", "Location"):
        count_by_type[target_type] = stored_by_type[target_type]
    _LOGGER.info(
        "%s reference closure finished: stored=%s repair=%s not_found=%s unresolved=%s",
        profile.label,
        stored_by_type,
        repair_counts,
        confirmed_not_found,
        len(unresolved_keys),
    )
    for resource_type, diagnostic in zip(FETCH_ORDER, crawled_diagnostics, strict=True):
        assert diagnostic is not None
        diagnostic[profile.diagnostic_key] = {
            "rows_stored": stored_by_type[resource_type],
            "reference_repair": repair_counts,
            "confirmed_not_found": confirmed_not_found,
            "unresolved_references": len(unresolved_keys),
        }
        if unresolved_keys:
            diagnostic["error"] = profile.reference_repair_error
