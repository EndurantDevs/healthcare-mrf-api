# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross Blue Shield of Michigan public FHIR transport, ID normalization, and reference closure."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
from collections import Counter
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urlsplit

_LOGGER = logging.getLogger(__name__)

API_BASE = "https://api.interopstation.com/bcbsm/fhir"
SOURCE_ID = "pdfhir_2061c7c73aa5cc8c95a2fa1b"
ENDPOINT_ID = "206fba4b011d4d4b6a51c9253338ad58dd9cd0d9f82bafb428d3dec993624096"
DOC_URL = "https://www.bcbsm.com/providers/help/faqs/interoperability-and-patient-access.html"
HEALTHSPARQ_PREFIX = "bcbsm_healthsparq|"
DENTAQUEST_PREFIX = "bcbsm_dentaquest|"
BCBSMI_INSURER_RAW_ID = "bcbsm_healthsparq|insurer-BCBSMI_I"
BCBSA_INSURER_RAW_ID = "bcbsm_healthsparq|insurer-BCBSA_I"
INSURER_RAW_IDS = (
    BCBSMI_INSURER_RAW_ID,
    BCBSA_INSURER_RAW_ID,
)
BCBSA_PRIMARY_COVER_NETWORKS = ("bcbsm_healthsparq|network-BCBSA_DFLT",)
BCBSA_SECONDARY_COVER_NETWORKS = (
    "bcbsm_healthsparq|network-BCBSAHPN",
    "bcbsm_healthsparq|network-BCBSAMCAD",
    "bcbsm_healthsparq|network-BCBSAHMO",
    "bcbsm_healthsparq|network-BCBSAPOS",
    "bcbsm_healthsparq|network-BCBSAALT",
)
BCBSMI_COVER_NETWORKS = (
    "bcbsm_healthsparq|network-MIPPO",
    "bcbsm_healthsparq|network-TRAD",
    "bcbsm_healthsparq|network-UMPREMCARET2",
    "bcbsm_healthsparq|network-MAPPO",
    "bcbsm_healthsparq|network-BPP",
)
BCBSMI_REMAINDER_CLUSTER_ORDER = (
    "bcbsm_healthsparq|network-M002T1",
    "bcbsm_healthsparq|network-M064T1",
    "bcbsm_healthsparq|network-M069T1",
    "bcbsm_healthsparq|network-M511T1",
    "bcbsm_healthsparq|network-M520T1",
    "bcbsm_healthsparq|network-M525T1",
    "bcbsm_healthsparq|network-M526T1",
    "bcbsm_healthsparq|network-M529T1",
    "bcbsm_healthsparq|network-M074T1",
    "bcbsm_healthsparq|network-M075T1",
    "bcbsm_healthsparq|network-M086T1",
    "bcbsm_healthsparq|network-M474T1",
    "bcbsm_healthsparq|network-M513T1",
    "bcbsm_healthsparq|network-M521T1",
    "bcbsm_healthsparq|network-M523T1",
    "bcbsm_healthsparq|network-M527T1",
    "bcbsm_healthsparq|network-M044T1",
    "bcbsm_healthsparq|network-M053T1",
    "bcbsm_healthsparq|network-M063T1",
    "bcbsm_healthsparq|network-M065T1",
    "bcbsm_healthsparq|network-M073T1",
    "bcbsm_healthsparq|network-M522T1",
    "bcbsm_healthsparq|network-M524T1",
    "bcbsm_healthsparq|network-M528T1",
    "bcbsm_healthsparq|network-M087T1",
    "bcbsm_healthsparq|network-M056T1",
)

RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
CRAWLED_RESOURCES = (
    "Organization",
    "OrganizationAffiliation",
    "PractitionerRole",
)
NODE_RESOURCES = (
    "Practitioner",
    "Location",
)
INCLUDE_PARAMS_BY_RESOURCE: dict[str, tuple[str, ...]] = {
    "Organization": (),
    "OrganizationAffiliation": (
        "OrganizationAffiliation:location",
        "OrganizationAffiliation:primary-organization",
        "OrganizationAffiliation:participating-organization",
    ),
    "PractitionerRole": (
        "PractitionerRole:practitioner",
        "PractitionerRole:location",
    ),
}
NODE_REFERENCE_FIELDS: dict[str, dict[str, tuple[str, ...]]] = {
    "Location": {"Organization": ("managing_organization_ref",)},
    "Organization": {"Organization": ("part_of_ref",)},
}

PAGE_COUNT = 100
WINDOW_SIZE = 25_000
LARGE_WINDOW_SIZE = 50_000
LARGE_NETWORK_CEILING_THRESHOLD = 2_000_000
NETWORK_UNION_CHUNK_SIZE = 8
REQUEST_TIMEOUT_SECONDS = 60
CONCURRENCY_ENV = "HLTHPRT_BCBS_MI_CONCURRENCY"
DEFAULT_CONCURRENCY = 12
MAX_CONCURRENCY = 20
PARTITION_PLAN_KEY = "bcbs_mi_partition_plan"
REPAIR_CONCURRENCY = 12
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0)
REPAIR_FLUSH_ROWS = 1000
REFERENCE_REPAIR_ERROR = "bcbs_mi_reference_repair_incomplete"

_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_INVALID_ID_CHARS_RE = re.compile(r"[^A-Za-z0-9.-]+")
_REFERENCE_RESOURCE_TYPES = frozenset(
    {
        "Endpoint",
        "HealthcareService",
        "InsurancePlan",
        "Location",
        "Organization",
        "OrganizationAffiliation",
        "Practitioner",
        "PractitionerRole",
    }
)
_SINGLE_REF_FIELDS = (
    "practitioner",
    "organization",
    "participatingOrganization",
    "managingOrganization",
    "partOf",
    "providedBy",
    "ownedBy",
    "administeredBy",
)
_LIST_REF_FIELDS = (
    "location",
    "network",
    "healthcareService",
    "insurancePlan",
    "endpoint",
)
_MAX_RAW_ID_CACHE = 50_000
_KNOWN_NON_FHIR_RAW_IDS = (
    "bcbsm_healthsparq|insurer-BCBSMI_I",
    "bcbsm_healthsparq|insurer-BCBSA_I",
    "bcbsm_healthsparq|network-BCBSA_DFLT",
    "bcbsm_healthsparq|network-NDHF_DFLT",
)
_KNOWN_RAW_ID_BY_NORMALIZED: dict[str, str] = {}
_RAW_ID_BY_NORMALIZED: dict[str, str] = {}


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Cross Blue Shield of Michigan public FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def partition_concurrency() -> int:
    """Return bounded worker concurrency for BCBSM partitioned scans."""
    raw = os.getenv(CONCURRENCY_ENV, "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = DEFAULT_CONCURRENCY
    else:
        parsed = DEFAULT_CONCURRENCY
    return max(1, min(MAX_CONCURRENCY, parsed))


async def dispatch_partitioned(directory: Any, *, is_anthem_source: bool, **request_fields: Any) -> Any:
    """Route Anthem, BCBSM, or Molina checkpointed scans to their partitioned runner."""
    from process import provider_directory_bcbs_mi_partition as bcbs_mi_partition
    from process import provider_directory_molina as molina

    if molina.is_source(directory, request_fields["source_record"]):
        from process import provider_directory_molina_partition as molina_partition

        return await molina_partition.maybe_fetch_resource_rows(directory, **request_fields)
    return await bcbs_mi_partition.dispatch_partitioned(directory, is_anthem_source=is_anthem_source, **request_fields)


def request_concurrency(directory: Any, source_records: list[dict[str, Any]]) -> int:
    """Size the verified host pool for concurrent BCBSM or Molina partition workers."""
    from process import provider_directory_molina as molina

    has_bcbs_mi = any(is_source(directory, record) for record in source_records)
    bcbs_mi_slots = min(100, partition_concurrency() + 16) if has_bcbs_mi else 1
    return max(bcbs_mi_slots, molina.request_concurrency(directory, source_records))


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Recognize continuation or scoped partition URLs eligible for proxy rotation on HTTP 403."""
    if directory._has_fhir_continuation_query(url):
        return True
    query_names = {name.lower() for name, _value in parse_qsl(urlsplit(url).query, keep_blank_values=True)}
    return bool(query_names & {"network", "type", "partof", "_include"})


def is_healthsparq_id(raw_id: Any) -> bool:
    """Return whether a raw resource ID originates from the HealthSparq relay backend."""
    return isinstance(raw_id, str) and raw_id.startswith(HEALTHSPARQ_PREFIX)


def is_healthsparq_entry(entry: Any) -> bool:
    """Return whether a Bundle entry belongs to the HealthSparq relay backend."""
    if not isinstance(entry, dict):
        return False
    resource = entry.get("resource")
    return isinstance(resource, dict) and is_healthsparq_id(resource.get("id"))


def normalize_id(raw_id: str) -> str:
    """Convert relay-prefixed IDs deterministically into valid HL7 FHIR R4 IDs."""
    if raw_id.startswith(HEALTHSPARQ_PREFIX):
        candidate = raw_id[len(HEALTHSPARQ_PREFIX) :]
    elif raw_id.startswith(DENTAQUEST_PREFIX):
        candidate = f"dq-{raw_id[len(DENTAQUEST_PREFIX) :]}"
    else:
        candidate = raw_id
    if _FHIR_ID_RE.fullmatch(candidate):
        return candidate
    digest = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:10]
    cleaned = _INVALID_ID_CHARS_RE.sub("-", candidate).strip("-")
    prefix = cleaned[:53].rstrip("-")
    normalized = f"{prefix}-{digest}" if prefix else digest
    if len(_RAW_ID_BY_NORMALIZED) < _MAX_RAW_ID_CACHE:
        _RAW_ID_BY_NORMALIZED[normalized] = raw_id
    return normalized


def raw_id_for_fetch(normalized_id: str) -> str:
    """Recover the upstream relay ID required for direct GET reference repair."""
    cached = _KNOWN_RAW_ID_BY_NORMALIZED.get(normalized_id) or _RAW_ID_BY_NORMALIZED.get(normalized_id)
    if cached is not None:
        return cached
    if normalized_id.startswith((HEALTHSPARQ_PREFIX, DENTAQUEST_PREFIX)):
        return normalized_id
    if normalized_id.startswith("dq-"):
        return f"{DENTAQUEST_PREFIX}{normalized_id[3:]}"
    return f"{HEALTHSPARQ_PREFIX}{normalized_id}"


for _known_raw_id in _KNOWN_NON_FHIR_RAW_IDS:
    _KNOWN_RAW_ID_BY_NORMALIZED[normalize_id(_known_raw_id)] = _known_raw_id


def normalize_reference(raw_reference: Any) -> Any:
    """Normalize relative or absolute FHIR ResourceType/<id> references to standard IDs."""
    if not isinstance(raw_reference, str):
        return raw_reference
    stripped = raw_reference.strip()
    if not stripped:
        return raw_reference
    parsed_path = urlsplit(stripped).path
    segments = [unquote(segment) for segment in parsed_path.split("/") if segment]
    for index in range(len(segments) - 1):
        resource_type = segments[index]
        if resource_type not in _REFERENCE_RESOURCE_TYPES:
            continue
        raw_target_id = segments[index + 1]
        if not raw_target_id:
            continue
        normalized_target_id = normalize_id(raw_target_id)
        if normalized_target_id == raw_target_id and stripped == f"{resource_type}/{raw_target_id}":
            return raw_reference
        return f"{resource_type}/{normalized_target_id}"
    return raw_reference


def _normalize_ref_dict(value: Any) -> Any:
    if not isinstance(value, dict):
        return value
    raw_ref = value.get("reference")
    normalized_ref = normalize_reference(raw_ref)
    if normalized_ref == raw_ref:
        return value
    return {**value, "reference": normalized_ref}


def _normalize_ref_list(values: Any) -> Any:
    if not isinstance(values, list):
        return values
    has_changes = False
    normalized_items = []
    for item in values:
        updated = _normalize_ref_dict(item)
        if updated is not item:
            has_changes = True
        normalized_items.append(updated)
    return normalized_items if has_changes else values


def _normalize_extensions(extensions: Any) -> Any:
    if not isinstance(extensions, list):
        return extensions
    has_changes = False
    normalized_items = []
    for item in extensions:
        if not isinstance(item, dict):
            normalized_items.append(item)
            continue
        updated_by_field = item
        if "valueReference" in item:
            updated_ref = _normalize_ref_dict(item["valueReference"])
            if updated_ref is not item["valueReference"]:
                updated_by_field = {**updated_by_field, "valueReference": updated_ref}
        if "extension" in item:
            updated_nested = _normalize_extensions(item["extension"])
            if updated_nested is not item["extension"]:
                updated_by_field = {**updated_by_field, "extension": updated_nested}
        if updated_by_field is not item:
            has_changes = True
        normalized_items.append(updated_by_field)
    return normalized_items if has_changes else extensions


def normalize_resource(source_id: str, resource: dict[str, Any]) -> dict[str, Any]:
    """Normalize relay-prefixed BCBSM resource IDs and references without mutating input."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource
    normalized_by_field = resource
    raw_id = resource.get("id")
    if isinstance(raw_id, str) and raw_id:
        norm_id = normalize_id(raw_id)
        if norm_id != raw_id:
            normalized_by_field = {**normalized_by_field, "id": norm_id}
    for field_name in _SINGLE_REF_FIELDS:
        if field_name in resource:
            norm_value = _normalize_ref_dict(resource[field_name])
            if norm_value is not resource[field_name]:
                if normalized_by_field is resource:
                    normalized_by_field = dict(resource)
                normalized_by_field[field_name] = norm_value
    for field_name in _LIST_REF_FIELDS:
        if field_name in resource:
            norm_value = _normalize_ref_list(resource[field_name])
            if norm_value is not resource[field_name]:
                if normalized_by_field is resource:
                    normalized_by_field = dict(resource)
                normalized_by_field[field_name] = norm_value
    if "extension" in resource:
        norm_extensions = _normalize_extensions(resource["extension"])
        if norm_extensions is not resource["extension"]:
            if normalized_by_field is resource:
                normalized_by_field = dict(resource)
            normalized_by_field["extension"] = norm_extensions
    return normalized_by_field


def normalize_resource_url(
    resource_url: str | None, resource_type: str | None, normalized_id: str | None
) -> str | None:
    """Align fullUrl trailing IDs with normalized BCBSM IDs for lossless URL-prefix packing."""
    if not isinstance(resource_url, str) or not resource_url.strip() or not resource_type or not normalized_id:
        return resource_url
    parsed = urlsplit(resource_url.strip())
    segments = [segment for segment in parsed.path.split("/") if segment]
    if len(segments) >= 2 and segments[-2] == resource_type:
        segments[-1] = normalized_id
        rebuilt_path = "/" + "/".join(segments)
        return parsed._replace(path=rebuilt_path).geturl()
    return resource_url


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize both resource payload and fullUrl for BCBSM; pass other sources through."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    normalized = normalize_resource(source_id, resource)
    normalized_id = normalized.get("id") if isinstance(normalized.get("id"), str) else None
    resource_type = normalized.get("resourceType") if isinstance(normalized.get("resourceType"), str) else None
    return normalized, normalize_resource_url(resource_url, resource_type, normalized_id)


def build_network_list_url(page_count: int = PAGE_COUNT) -> str:
    """Build the Plan-Net network discovery URL for BCBSM."""
    return f"{API_BASE}/Organization?type=ntwk&_count={page_count}"


def build_partof_network_list_url(insurer_raw_id: str, page_count: int = PAGE_COUNT) -> str:
    """Build a bare-ID partof query for host/national networks (prefixing Organization/ returns 0 rows)."""
    return f"{API_BASE}/Organization?partof={quote(insurer_raw_id, safe='')}&_count={page_count}"


def build_payer_list_url(page_count: int = PAGE_COUNT) -> str:
    """Build the Plan-Net payer Organization discovery URL for BCBSM."""
    return f"{API_BASE}/Organization?type=payer&_count={page_count}"


def window_size_for_ceiling(ceiling: int) -> int:
    """Choose a balanced offset window size so large national networks split cleanly without tiny shards."""
    return LARGE_WINDOW_SIZE if ceiling > LARGE_NETWORK_CEILING_THRESHOLD else WINDOW_SIZE


def build_direct_read_url(resource_type: str, raw_or_normalized_id: str) -> str:
    """Build a direct FHIR instance GET URL using the encoded relay ID."""
    raw_id = raw_id_for_fetch(raw_or_normalized_id)
    return f"{API_BASE}/{resource_type}/{quote(raw_id, safe='')}"


def is_network_filter_value(raw_value: Any) -> bool:
    """Return True when raw_value is one HealthSparq ID or a bounded comma-OR union of them."""
    if not isinstance(raw_value, str) or not raw_value:
        return False
    tokens = raw_value.split(",")
    return 1 <= len(tokens) <= NETWORK_UNION_CHUNK_SIZE and all(is_healthsparq_id(token) for token in tokens)


def build_partition_url(
    resource_type: str,
    *,
    offset: int = 0,
    page_count: int = PAGE_COUNT,
    network_raw_id: str | None = None,
    include_related: bool = True,
) -> str:
    """Build a deterministic BCBSM search URL preserving required safe characters."""
    if resource_type not in CRAWLED_RESOURCES:
        raise ValueError("untrusted_bcbs_mi_resource_type")
    parts: list[str] = []
    if network_raw_id is not None:
        encoded_net = ",".join(quote(f"Organization/{token}", safe="/") for token in network_raw_id.split(","))
        parts.append(f"network={encoded_net}")
    parts.append(f"_count={page_count}")
    if offset > 0:
        parts.append(f"_getpagesoffset={offset}")
    if include_related:
        for include_param in INCLUDE_PARAMS_BY_RESOURCE.get(resource_type, ()):
            parts.append(f"_include={quote(include_param, safe=':')}")
    return f"{API_BASE}/{resource_type}?" + "&".join(parts)


def next_link(directory: Any, source_record: dict[str, Any], current_url: str, bundle: dict[str, Any]) -> str | None:
    """Extract and validate a same-origin server-issued continuation URL."""
    links = bundle.get("link")
    if not isinstance(links, list):
        return None
    for link in links:
        if isinstance(link, dict) and link.get("relation") == "next":
            raw_next = directory._clean_text(link.get("url"))
            if raw_next:
                return directory._resolved_fhir_next_url(source_record, current_url, raw_next)
    return None


async def fetch_gzip_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped anonymous JSON on direct (non-proxied) BCBSM calls."""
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
    return await directory._fetch_json(url, timeout=timeout)


async def _fetch_single_repair_node(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    normalized_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[str, tuple[type, dict[str, Any]] | None]:
    """Read one missing referenced node by direct GET with bounded transient retry."""
    from process import provider_directory_source_proxy as source_proxy

    url = build_direct_read_url(resource_type, normalized_id)
    cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(f"repair:{resource_type}:{normalized_id}")
    try:
        for attempt in range(len(REPAIR_RETRY_DELAYS) + 1):
            status, resource_payload, error, _elapsed = await directory._fetch_source_json(
                source_record, url, timeout=max(timeout, REQUEST_TIMEOUT_SECONDS)
            )
            if (
                status == 200
                and not error
                and isinstance(resource_payload, dict)
                and resource_payload.get("resourceType") == resource_type
            ):
                parsed = directory.parse_fhir_resource(
                    source_record["source_id"],
                    resource_payload,
                    resource_url=url,
                    acquisition=directory._rest_bundle_acquisition({"resource": resource_payload}, url, source_record),
                    run_id=run_id,
                    normalize_location_contacts=False,
                )
                return ("found", parsed) if parsed is not None else ("failed", None)
            if status in {404, 410} and not error:
                return "not_found", None
            is_transient = status in {403, 429, 500, 502, 503, 504} or directory._is_transient_source_fetch_failure(
                status, error
            )
            if not is_transient or attempt >= len(REPAIR_RETRY_DELAYS):
                return "failed", None
            await asyncio.sleep(REPAIR_RETRY_DELAYS[attempt])
    finally:
        source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)
    return "failed", None


async def _run_repair_round(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    missing_keys: list[tuple[str, str]],
    counts_by_type: dict[str, Counter[str]],
    *,
    semaphore: asyncio.Semaphore,
    timeout: int,
    run_id: str | None,
) -> list[tuple[str, str]]:
    failed_keys: list[tuple[str, str]] = []
    pending_by_model: dict[type, list[dict[str, Any]]] = {}
    flush_lock = asyncio.Lock()

    async def _flush_pending(is_forced: bool = False) -> None:
        for model, pending_rows in list(pending_by_model.items()):
            if pending_rows and (is_forced or len(pending_rows) >= REPAIR_FLUSH_ROWS):
                batch_rows = list(pending_rows)
                pending_rows.clear()
                await persist(model, batch_rows)

    async def _read_one(key: tuple[str, str]) -> None:
        resource_type, normalized_id = key
        async with semaphore:
            outcome, parsed = await _fetch_single_repair_node(
                directory, source_record, resource_type, normalized_id, timeout=timeout, run_id=run_id
            )
        async with flush_lock:
            counts_by_type[resource_type][outcome] += 1
            if outcome == "found" and parsed is not None:
                model, parsed_row = parsed
                pending_by_model.setdefault(model, []).append(parsed_row)
                await _flush_pending(is_forced=False)
            elif outcome == "failed":
                failed_keys.append(key)

    await asyncio.gather(*(_read_one(key) for key in missing_keys))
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
) -> tuple[dict[str, dict[str, int]], list[tuple[str, str]]]:
    """Repair any missing Practitioner, Organization, or Location nodes by direct GET."""
    from process import provider_directory_uhc_scan as uhc_scan

    target_types = ("Organization", "Practitioner", "Location")
    fields_by_source = uhc_scan.reference_fields(directory, set(RESOURCES), CRAWLED_RESOURCES, target_types)
    fields_by_source |= NODE_REFERENCE_FIELDS
    counts_by_type: dict[str, Counter[str]] = {rt: Counter() for rt in target_types}
    attempted_keys: set[tuple[str, str]] = set()
    semaphore = asyncio.Semaphore(REPAIR_CONCURRENCY)

    from process.provider_directory_stage2_progress import emit_closure_round_fetch, emit_closure_round_start

    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_closure_round_start(_LOGGER, "BCBSM", dataset_id, repair_round + 1)
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key not in attempted_keys]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, missing_keys
        attempted_keys.update(missing_keys)
        await emit_closure_round_fetch(_LOGGER, "BCBSM", repair_round + 1, len(missing_keys), len(attempted_keys))
        failed_keys = await _run_repair_round(
            directory,
            source_record,
            persist,
            missing_keys,
            counts_by_type,
            semaphore=semaphore,
            timeout=timeout,
            run_id=run_id,
        )
        if failed_keys:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, failed_keys
    return {rt: dict(counter) for rt, counter in counts_by_type.items()}, []


async def _stored_count(directory: Any, dataset_id: str, resource_type: str) -> int:
    from process import provider_directory_uhc_scan as uhc_scan

    return (await uhc_scan.stored_resource_counts(directory, dataset_id, (resource_type,))).get(resource_type, 0)


_DEFAULT_STORED_COUNT = _stored_count


async def close_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
) -> None:
    """Verify referential closure across all five M5 collections and repair any missing nodes."""
    from process import provider_directory_uhc_scan as uhc_scan

    crawled_diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in CRAWLED_RESOURCES]
    if not all(diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in crawled_diagnostics):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required():
        for diagnostic in crawled_diagnostics:
            assert diagnostic is not None
            diagnostic["error"] = REFERENCE_REPAIR_ERROR
        return
    repair_counts, unresolved_keys = await _repair_missing_references(
        directory, source_record, persist, dataset_id, timeout=timeout, run_id=run_id
    )
    stored_by_type = (
        await uhc_scan.stored_resource_counts(directory, dataset_id, RESOURCES)
        if _stored_count is _DEFAULT_STORED_COUNT
        else {rt: await _stored_count(directory, dataset_id, rt) for rt in RESOURCES}
    )
    from process import provider_directory_bcbs_mi_partition as bcbs_mi_partition

    checkpoint_ctx = source_record.get("_pagination_checkpoint_context")
    root_run_id = getattr(checkpoint_ctx, "acquisition_root_run_id", None) or run_id
    catalog_summary = bcbs_mi_partition.network_catalog_summary(source_record["source_id"], root_run_id)
    bcbs_mi_partition.release_runtime(source_record["source_id"], root_run_id)
    confirmed_not_found = sum(counts.get("not_found", 0) for counts in repair_counts.values())
    count_by_type.update({rt: stored_by_type[rt] for rt in NODE_RESOURCES})
    _LOGGER.info(
        "BCBSM reference closure finished: stored=%s repair=%s not_found=%s unresolved=%s catalog=%s",
        stored_by_type,
        repair_counts,
        confirmed_not_found,
        len(unresolved_keys),
        catalog_summary,
    )
    for resource_type, diagnostic in zip(CRAWLED_RESOURCES, crawled_diagnostics, strict=True):
        assert diagnostic is not None
        diagnostic["bcbs_mi_acquisition"] = {
            "rows_stored": stored_by_type[resource_type],
            "node_rows_stored": {node_type: stored_by_type[node_type] for node_type in NODE_RESOURCES},
            "reference_repair": repair_counts,
            "confirmed_not_found": confirmed_not_found,
            "unresolved_references": len(unresolved_keys),
            **({"network_catalog": catalog_summary} if catalog_summary is not None else {}),
        }
        if unresolved_keys:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR


def validate_partition_plan(plan: Any, resource_type: str, page_count_cap: int) -> dict[str, Any]:
    """Validate a persisted BCBSM partition checkpoint plan before resuming."""
    if (
        not isinstance(plan, dict)
        or plan.get("version") not in {1, 2}
        or plan.get("resource_type") != resource_type
        or type(plan.get("page_count")) is not int
        or not 1 <= plan["page_count"] <= page_count_cap
        or not isinstance(plan.get("partitions"), list)
        or not plan["partitions"]
    ):
        raise ValueError("bcbs_mi_partition_plan_invalid")
    seen_ids: set[str] = set()
    for part in plan["partitions"]:
        if (
            not isinstance(part, dict)
            or not isinstance(part.get("id"), str)
            or not part["id"]
            or part["id"] in seen_ids
            or part.get("s") not in {"a", "c"}
            or type(part.get("st")) is not int
            or part["st"] < 0
            or (part.get("en") is not None and (type(part.get("en")) is not int or part["en"] <= part["st"]))
            or type(part.get("o")) is not int
            or part["o"] < part["st"]
            or type(part.get("p")) is not int
            or part["p"] < 0
            or type(part.get("r")) is not int
            or part["r"] < 0
        ):
            raise ValueError("bcbs_mi_partition_plan_invalid")
        if part.get("n") is not None and not is_network_filter_value(part["n"]):
            raise ValueError("bcbs_mi_partition_plan_invalid")
        if "inc" in part and type(part["inc"]) is not bool:
            raise ValueError("bcbs_mi_partition_plan_invalid")
        seen_ids.add(part["id"])
    return plan


def build_offset_partitions(
    *,
    prefix: str,
    network_raw_id: str | None,
    ceiling: int,
    window_size: int | None = None,
    include_related: bool = True,
) -> list[dict[str, Any]]:
    """Split [0, ceiling] into bounded offset windows plus an open-ended tail window."""
    effective_window = WINDOW_SIZE if window_size is None else window_size
    extra_fields = {} if include_related else {"inc": False}
    if ceiling <= effective_window:
        return [
            {
                "id": f"{prefix}-off-0",
                "n": network_raw_id,
                "st": 0,
                "en": None,
                "o": 0,
                "p": 0,
                "r": 0,
                "s": "a",
                **extra_fields,
            }
        ]
    partitions: list[dict[str, Any]] = []
    start = 0
    while start + effective_window < ceiling:
        end = start + effective_window
        partitions.append(
            {
                "id": f"{prefix}-off-{start}",
                "n": network_raw_id,
                "st": start,
                "en": end,
                "o": start,
                "p": 0,
                "r": 0,
                "s": "a",
                **extra_fields,
            }
        )
        start = end
    partitions.append(
        {
            "id": f"{prefix}-off-{start}",
            "n": network_raw_id,
            "st": start,
            "en": None,
            "o": start,
            "p": 0,
            "r": 0,
            "s": "a",
            **extra_fields,
        }
    )
    return partitions
