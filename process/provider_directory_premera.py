# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Premera Blue Cross (Opala) public Plan-Net FHIR transport, normalization, and reference closure."""

from __future__ import annotations

import asyncio
import logging
import os
import re
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urljoin, urlsplit

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "premera"
SOURCE_ID = "pdfhir_dca7fc1b96109fe7c5709301"
API_BASE = "https://opala.tech/provdir/premera/v1/fhir-r4"
DOC_URL = "https://www.premera.com/visitor/developers"
VENDOR_DOC_URL = "https://docs.opala.com/provider-directory-api/"

PARTITIONED_RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "HealthcareService",
    "PractitionerRole",
)
RESOURCES = PARTITIONED_RESOURCES + (
    "InsurancePlan",
    "OrganizationAffiliation",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = PARTITIONED_RESOURCES

PAGE_COUNT = 50
DEFAULT_WINDOW_SIZE = 2_500
LOCATION_WINDOW_SIZE = 2_000
LOCATION_POSTAL_PREFIX_CEILING = 12_000
LOCATION_POSTAL_MAX_DEPTH = 3
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
CONCURRENCY_ENV = "HLTHPRT_PREMERA_CONCURRENCY"
DEFAULT_CONCURRENCY = 12
MAX_CONCURRENCY = 24
PARTITION_PLAN_KEY = "premera_partition_plan"

REPAIR_CONCURRENCY = 12
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0)
REPAIR_FLUSH_ROWS = 500
# Bounds how many fetch coroutines exist at once during reference closure.
REPAIR_BATCH_SIZE = REPAIR_CONCURRENCY * 16
REFERENCE_CLOSURE_STORAGE_ERROR = "premera_reference_closure_storage_required"
REFERENCE_CLOSURE_FAILED_ERROR = "premera_reference_closure_incomplete"

_BASE_PARTS = urlsplit(API_BASE)
_BASE_HOST = (_BASE_PARTS.hostname or "").lower()
_BASE_PATH = _BASE_PARTS.path.rstrip("/")
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_POSTAL_PREFIX_RE = re.compile(r"^[A-Za-z0-9]{1,5}$")
_RESOURCE_SET = frozenset(RESOURCES)

_SINGLE_REF_FIELDS = (
    "practitioner",
    "organization",
    "managingOrganization",
    "providedBy",
    "partOf",
    "participatingOrganization",
    "ownedBy",
    "administeredBy",
)
_LIST_REF_FIELDS = (
    "location",
    "healthcareService",
    "network",
    "insurancePlan",
    "endpoint",
    "coverageArea",
)
_REFERENCE_CLOSURE_SOURCES: dict[str, dict[str, tuple[str, ...]]] = {
    "PractitionerRole": {
        "Practitioner": ("practitioner_ref",),
        "Organization": ("organization_ref", "network_refs"),
        "Location": ("location_refs",),
        "HealthcareService": ("healthcare_service_refs",),
    },
    "HealthcareService": {
        "Organization": ("provided_by_ref",),
        "Location": ("location_refs",),
    },
    "Location": {
        "Organization": ("managing_organization_ref",),
    },
    "Organization": {
        "Organization": ("part_of_ref",),
    },
}
_CLOSURE_TARGET_ORDER = ("Organization", "Location", "Practitioner", "HealthcareService")


def is_api_base(api_base: str | None) -> bool:
    """Match only the canonical Premera Opala FHIR R4 base URL."""
    return isinstance(api_base, str) and api_base.strip().rstrip("/") == API_BASE


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Premera Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def partition_concurrency() -> int:
    """Return bounded worker concurrency for Premera Opala scans."""
    raw_setting = (os.environ.get(CONCURRENCY_ENV) or "").strip()
    if raw_setting.isdigit():
        return max(1, min(int(raw_setting), MAX_CONCURRENCY))
    return DEFAULT_CONCURRENCY


def request_concurrency(directory: Any, source_records: list[dict[str, Any]]) -> int:
    """Size the verified HTTP connection pool when Premera is among the selected sources."""
    if any(is_source(directory, source_entry) for source_entry in source_records):
        return max(partition_concurrency() + 4, REPAIR_CONCURRENCY + 4)
    return 0


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Identify Premera continuation and partition URLs for proxy retry classification."""
    if directory._has_fhir_continuation_query(url):
        return True
    parsed_url = urlsplit(url)
    query_names = {name.lower() for name, _query_val in parse_qsl(parsed_url.query, keep_blank_values=True)}
    return bool(query_names.intersection({"q", "_skip", "address-postalcode"}))


def _has_valid_https_origin(parsed_url: Any) -> bool:
    try:
        port = parsed_url.port
    except ValueError:
        return False
    return (
        parsed_url.scheme.lower() == "https"
        and (parsed_url.hostname or "").lower() == _BASE_HOST
        and port in {None, 443}
        and parsed_url.username is None
        and parsed_url.password is None
        and not parsed_url.fragment
    )


def _collection_from_path(path: str) -> str | None:
    prefix = f"{_BASE_PATH}/"
    stripped = path.rstrip("/")
    if not stripped.startswith(prefix):
        return None
    candidate = stripped[len(prefix) :]
    return candidate if candidate in _RESOURCE_SET else None


def _is_valid_opaque_cursor_query(query: str) -> bool:
    query_items = parse_qsl(query, keep_blank_values=True)
    if len(query_items) != 1:
        return False
    param_name, param_text = query_items[0]
    return param_name == "q" and bool(param_text.strip())


def _is_valid_collection_query(query: str) -> bool:
    query_items = parse_qsl(query, keep_blank_values=True)
    allowed_names = {"_count", "_skip", "_total", "_sort", "address-postalcode"}
    if not query_items or any(name not in allowed_names for name, _query_val in query_items):
        return False
    skip_vals = [query_val for name, query_val in query_items if name == "_skip"]
    return len(skip_vals) == 1 and skip_vals[0].isdigit()


def resolved_next_url(api_base: str | None, current_url: str, next_link_url: str) -> str:
    """Validate Opala server-issued root ?q=... or same-collection continuation URLs."""
    if not is_api_base(api_base) or not isinstance(next_link_url, str) or not next_link_url.strip():
        raise ValueError("untrusted_premera_pagination_link")
    joined_url = urljoin(current_url, next_link_url.strip())
    parsed_current = urlsplit(current_url)
    parsed_next = urlsplit(joined_url)
    if not (_has_valid_https_origin(parsed_current) and _has_valid_https_origin(parsed_next)):
        raise ValueError("untrusted_premera_pagination_link")
    next_path = parsed_next.path.rstrip("/")
    if next_path == _BASE_PATH and _is_valid_opaque_cursor_query(parsed_next.query):
        return joined_url
    current_collection = _collection_from_path(parsed_current.path)
    next_collection = _collection_from_path(parsed_next.path)
    if (
        next_collection is not None
        and (current_collection is None or next_collection == current_collection)
        and _is_valid_collection_query(parsed_next.query)
    ):
        return joined_url
    raise ValueError("untrusted_premera_pagination_link")


def next_link(directory: Any, source_record: dict[str, Any], current_url: str, bundle: dict[str, Any]) -> str | None:
    """Extract and strictly validate Bundle.link[relation=next] for Opala."""
    raw_next = directory._next_link(bundle)
    if not raw_next:
        return None
    return directory._resolved_fhir_next_url(source_record, current_url, raw_next)


def build_count_url(resource_type: str, *, postal_prefix: str | None = None) -> str:
    """Build a _summary=count probe URL; Opala rejects _total=accurate with an error OperationOutcome."""
    params = []
    if postal_prefix is not None:
        params.append(f"address-postalcode={quote(postal_prefix, safe='')}")
    params.append("_summary=count")
    return f"{API_BASE}/{resource_type}?{'&'.join(params)}"


def build_partition_url(
    resource_type: str,
    *,
    offset: int,
    page_count: int = PAGE_COUNT,
    postal_prefix: str | None = None,
) -> str:
    """Build a bounded offset-start search URL for one Premera partition."""
    bounded_count = max(1, min(int(page_count), PAGE_COUNT))
    bounded_offset = max(0, int(offset))
    params = []
    if postal_prefix is not None:
        params.append(f"address-postalcode={quote(postal_prefix, safe='')}")
    params.extend((f"_count={bounded_count}", f"_skip={bounded_offset}"))
    return f"{API_BASE}/{resource_type}?{'&'.join(params)}"


def build_direct_read_url(resource_type: str, resource_id: str) -> str:
    """Build a canonical direct FHIR GET URL for reference closure."""
    return f"{API_BASE}/{resource_type}/{quote(resource_id, safe='')}"


def build_offset_partitions(
    *,
    prefix: str,
    total: int,
    window_size: int,
    postal_prefix: str | None = None,
) -> list[dict[str, Any]]:
    """Split [0, total) into bounded offset windows; the final window runs to natural end."""
    effective_window = max(PAGE_COUNT, int(window_size))
    bounded_total = max(0, int(total))
    if bounded_total == 0:
        return []
    starts = list(range(0, bounded_total, effective_window))
    partitions: list[dict[str, Any]] = []
    last_index = len(starts) - 1
    for idx, start_offset in enumerate(starts):
        is_tail = idx == last_index
        part_by_field: dict[str, Any] = {
            "id": f"{prefix}:w{idx}",
            "st": start_offset,
            "en": None if is_tail else start_offset + effective_window,
            "o": start_offset,
            "p": 0,
            "r": 0,
            "s": "a",
        }
        if postal_prefix is not None:
            part_by_field["zp"] = postal_prefix
        partitions.append(part_by_field)
    return partitions


def _is_valid_part_entry(part_by_field: Any) -> bool:
    if not isinstance(part_by_field, dict):
        return False
    part_id = part_by_field.get("id")
    start_off = part_by_field.get("st")
    end_off = part_by_field.get("en")
    cur_off = part_by_field.get("o")
    pages = part_by_field.get("p")
    row_count = part_by_field.get("r")
    state = part_by_field.get("s")
    postal = part_by_field.get("zp")
    if (
        not isinstance(part_id, str)
        or not part_id
        or type(start_off) is not int
        or start_off < 0
        or (end_off is not None and (type(end_off) is not int or end_off <= start_off))
        or type(cur_off) is not int
        or cur_off < start_off
        or type(pages) is not int
        or pages < 0
        or type(row_count) is not int
        or row_count < 0
        or state not in {"a", "c"}
    ):
        return False
    return postal is None or (isinstance(postal, str) and bool(_POSTAL_PREFIX_RE.fullmatch(postal)))


def validate_partition_plan(plan_by_field: Any, resource_type: str, page_count_cap: int) -> dict[str, Any]:
    """Validate a checkpointed Premera partition plan before resuming."""
    if not isinstance(plan_by_field, dict):
        raise ValueError("premera_partition_plan_invalid")
    if (
        plan_by_field.get("version") != 1
        or plan_by_field.get("resource_type") != resource_type
        or type(plan_by_field.get("page_count")) is not int
        or not (1 <= plan_by_field["page_count"] <= min(page_count_cap, PAGE_COUNT))
        or type(plan_by_field.get("pre_total")) is not int
        or plan_by_field["pre_total"] < 0
        or plan_by_field.get("mode") not in {"offset_windows", "postal_prefix"}
    ):
        raise ValueError("premera_partition_plan_invalid")
    partitions = plan_by_field.get("partitions")
    if not isinstance(partitions, list) or not all(_is_valid_part_entry(part_entry) for part_entry in partitions):
        raise ValueError("premera_partition_plan_invalid")
    part_ids = [part_entry["id"] for part_entry in partitions]
    if len(set(part_ids)) != len(part_ids):
        raise ValueError("premera_partition_plan_duplicate_ids")
    return plan_by_field


def _relative_same_origin_reference(raw_reference: Any) -> str | None:
    if not isinstance(raw_reference, str):
        return None
    stripped = raw_reference.strip()
    if not stripped or not stripped.startswith("https://"):
        return None
    parsed = urlsplit(stripped)
    if not _has_valid_https_origin(parsed) or parsed.query:
        return None
    prefix = f"{_BASE_PATH}/"
    if not parsed.path.startswith(prefix):
        return None
    remainder = parsed.path[len(prefix) :].strip("/")
    segments = [unquote(seg) for seg in remainder.split("/") if seg]
    if len(segments) != 2:
        return None
    ref_type, ref_id = segments
    if ref_type not in _RESOURCE_SET or not _SAFE_RESOURCE_ID_RE.fullmatch(ref_id):
        return None
    return f"{ref_type}/{ref_id}"


def _normalize_reference_object(ref_by_field: Any) -> tuple[Any, bool]:
    if not isinstance(ref_by_field, dict):
        return ref_by_field, False
    relative_ref = _relative_same_origin_reference(ref_by_field.get("reference"))
    if relative_ref is None:
        return ref_by_field, False
    return {**ref_by_field, "reference": relative_ref}, True


def _normalize_extensions(raw_extensions: Any) -> tuple[Any, bool]:
    if not isinstance(raw_extensions, list):
        return raw_extensions, False
    has_changes = False
    updated_list: list[Any] = []
    for ext_by_field in raw_extensions:
        if not isinstance(ext_by_field, dict):
            updated_list.append(ext_by_field)
            continue
        updated_ext_by_field = ext_by_field
        is_ext_changed = False
        if "valueReference" in ext_by_field:
            norm_ref, is_ref_changed = _normalize_reference_object(ext_by_field.get("valueReference"))
            if is_ref_changed:
                updated_ext_by_field = {**updated_ext_by_field, "valueReference": norm_ref}
                is_ext_changed = True
        if "extension" in ext_by_field:
            norm_nested, is_nested_changed = _normalize_extensions(ext_by_field.get("extension"))
            if is_nested_changed:
                updated_ext_by_field = {**updated_ext_by_field, "extension": norm_nested}
                is_ext_changed = True
        if is_ext_changed:
            has_changes = True
        updated_list.append(updated_ext_by_field)
    return (updated_list, True) if has_changes else (raw_extensions, False)


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Rewrite same-origin absolute Opala FHIR references to canonical relative ResourceType/id form."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    updated_by_field: dict[str, Any] | None = None
    for field_name in _SINGLE_REF_FIELDS:
        if field_name not in resource:
            continue
        norm_ref, is_changed = _normalize_reference_object(resource[field_name])
        if is_changed:
            if updated_by_field is None:
                updated_by_field = dict(resource)
            updated_by_field[field_name] = norm_ref
    for field_name in _LIST_REF_FIELDS:
        raw_list = resource.get(field_name)
        if not isinstance(raw_list, list):
            continue
        is_list_changed = False
        normalized_refs: list[Any] = []
        for ref_entry in raw_list:
            norm_ref, is_changed = _normalize_reference_object(ref_entry)
            if is_changed:
                is_list_changed = True
            normalized_refs.append(norm_ref)
        if is_list_changed:
            if updated_by_field is None:
                updated_by_field = dict(resource)
            updated_by_field[field_name] = normalized_refs
    if "extension" in resource:
        norm_exts, is_exts_changed = _normalize_extensions(resource["extension"])
        if is_exts_changed:
            if updated_by_field is None:
                updated_by_field = dict(resource)
            updated_by_field["extension"] = norm_exts
    return (updated_by_field if updated_by_field is not None else resource), resource_url


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch Premera Opala FHIR JSON preserving exact cursor query bytes without redirects."""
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
            allow_redirects=False,
            preserve_url_bytes=True,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        allow_gzip=True,
    )


def _extract_reference_id(expected_type: str, reference: Any) -> str | None:
    if not isinstance(reference, str):
        return None
    stripped = reference.strip()
    if not stripped:
        return None
    relative = _relative_same_origin_reference(stripped) if stripped.startswith("https://") else stripped
    if not relative:
        return None
    segments = [unquote(seg) for seg in relative.split("/") if seg]
    if len(segments) != 2:
        return None
    ref_type, ref_id = segments
    if ref_type != expected_type or not _SAFE_RESOURCE_ID_RE.fullmatch(ref_id):
        return None
    return ref_id


def _iter_reference_strings(raw_field: Any) -> list[str]:
    if isinstance(raw_field, str):
        return [raw_field]
    if isinstance(raw_field, (list, tuple)):
        return [entry for entry in raw_field if isinstance(entry, str)]
    return []


def _collect_row_references(
    stored_row: dict[str, Any],
    fields_by_target: dict[str, tuple[str, ...]],
    existing_ids_by_type: dict[str, set[str]],
    referenced_ids_by_type: dict[str, set[str]],
) -> None:
    for target_type, field_names in fields_by_target.items():
        if target_type not in existing_ids_by_type:
            continue
        target_bucket = referenced_ids_by_type[target_type]
        for field_name in field_names:
            for raw_ref in _iter_reference_strings(stored_row.get(field_name)):
                ref_id = _extract_reference_id(target_type, raw_ref)
                if ref_id:
                    target_bucket.add(ref_id)


async def _collect_missing_reference_ids(
    directory: Any,
    dataset_id: str,
    diagnostics_by_type: dict[str, dict[str, Any]],
) -> dict[str, list[str]]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_ids_by_type: dict[str, set[str]] = {}
    referenced_ids_by_type: dict[str, set[str]] = {target_type: set() for target_type in _CLOSURE_TARGET_ORDER}
    for target_type in _CLOSURE_TARGET_ORDER:
        if target_type not in diagnostics_by_type:
            continue
        seen_ids: set[str] = set()
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, target_type):
            rid = directory._clean_text(stored_row.get("resource_id"))
            if rid:
                seen_ids.add(rid)
        existing_ids_by_type[target_type] = seen_ids

    for owner_type, fields_by_target in _REFERENCE_CLOSURE_SOURCES.items():
        if owner_type not in diagnostics_by_type:
            continue
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, owner_type):
            _collect_row_references(stored_row, fields_by_target, existing_ids_by_type, referenced_ids_by_type)

    missing_by_type: dict[str, list[str]] = {}
    for target_type in _CLOSURE_TARGET_ORDER:
        if target_type not in existing_ids_by_type:
            continue
        missing_ids = sorted(referenced_ids_by_type[target_type] - existing_ids_by_type[target_type])
        if missing_ids:
            missing_by_type[target_type] = missing_ids
    return missing_by_type


async def _fetch_single_missing_resource(
    directory: Any,
    source_record: dict[str, Any],
    semaphore: asyncio.Semaphore,
    resource_type: str,
    resource_id: str,
    *,
    timeout: int,
) -> tuple[str, dict[str, Any] | None, bool, str | None]:
    read_url = build_direct_read_url(resource_type, resource_id)
    async with semaphore:
        status, body_by_field, error, _elapsed = await directory._fetch_source_json(
            source_record, read_url, timeout=timeout
        )
    if (
        status == 200
        and not error
        and isinstance(body_by_field, dict)
        and body_by_field.get("resourceType") == resource_type
        and body_by_field.get("id") == resource_id
    ):
        return resource_id, body_by_field, False, None
    if status == 404 and not error:
        return resource_id, None, True, None
    return resource_id, None, False, error or f"http_{status}"


def _parse_repaired_resource(
    directory: Any,
    model: type,
    resource_type: str,
    resource_id: str,
    raw_resource: dict[str, Any],
    *,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any] | None:
    read_url = build_direct_read_url(resource_type, resource_id)
    acquisition = directory.FHIRAcquisitionContext(
        self_url=read_url,
        fetch_url=read_url,
        fetch_mode="rest_read",
        semantic_projection_as_of=semantic_as_of,
    )
    parsed = directory.parse_fhir_resource(
        SOURCE_ID,
        raw_resource,
        resource_url=read_url,
        acquisition=acquisition,
        run_id=run_id,
        normalize_location_contacts=False,
    )
    if parsed is not None and parsed[0] is model:
        return parsed[1]
    return None


def _sort_repair_outcomes(
    directory: Any,
    resource_type: str,
    outcomes: list[tuple[str, dict[str, Any] | None, bool, str | None]],
    *,
    semantic_as_of: Any,
    run_id: str | None,
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Split one batch of direct reads into parsed rows, not-found IDs, and IDs to retry."""
    model = directory.RESOURCE_MODELS_BY_TYPE[resource_type]
    parsed_rows: list[dict[str, Any]] = []
    not_found_ids: list[str] = []
    retry_ids: list[str] = []
    for resource_id, raw_resource, is_not_found, fetch_err in outcomes:
        if is_not_found:
            not_found_ids.append(resource_id)
        elif fetch_err is not None or raw_resource is None:
            retry_ids.append(resource_id)
        else:
            parsed_row = _parse_repaired_resource(
                directory, model, resource_type, resource_id, raw_resource, semantic_as_of=semantic_as_of, run_id=run_id
            )
            if parsed_row is not None:
                parsed_rows.append(parsed_row)
    return parsed_rows, not_found_ids, retry_ids


async def _repair_missing_type(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    resource_type: str,
    missing_ids: list[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[int, list[str], list[str]]:
    model = directory.RESOURCE_MODELS_BY_TYPE[resource_type]
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    semaphore = asyncio.Semaphore(REPAIR_CONCURRENCY)
    pending_ids = list(missing_ids)
    not_found_ids: list[str] = []
    written_total = 0

    for round_index in range(REPAIR_ROUNDS):
        if not pending_ids:
            break
        if round_index > 0:
            await asyncio.sleep(REPAIR_RETRY_DELAYS[min(round_index - 1, len(REPAIR_RETRY_DELAYS) - 1)])
        retry_ids: list[str] = []
        parsed_rows: list[dict[str, Any]] = []
        for batch_start in range(0, len(pending_ids), REPAIR_BATCH_SIZE):
            outcomes = await asyncio.gather(
                *(
                    _fetch_single_missing_resource(
                        directory, source_record, semaphore, resource_type, resource_id, timeout=timeout
                    )
                    for resource_id in pending_ids[batch_start : batch_start + REPAIR_BATCH_SIZE]
                )
            )
            batch_rows, batch_not_found_ids, batch_retry_ids = _sort_repair_outcomes(
                directory, resource_type, outcomes, semantic_as_of=semantic_as_of, run_id=run_id
            )
            parsed_rows.extend(batch_rows)
            not_found_ids.extend(batch_not_found_ids)
            retry_ids.extend(batch_retry_ids)
            if len(parsed_rows) >= REPAIR_FLUSH_ROWS:
                written_total += int(await persist(model, parsed_rows) or 0)
                parsed_rows = []
        if parsed_rows:
            written_total += int(await persist(model, parsed_rows) or 0)
        pending_ids = retry_ids
    return written_total, not_found_ids, pending_ids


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
    """Direct-GET any referenced Organization, Location, Practitioner, or HealthcareService absent after scan."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diag) for diag in diagnostics_by_type.values()):
        return
    if not directory.is_source_storage_required():
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        for target_type in _CLOSURE_TARGET_ORDER:
            if target_type in diagnostics_by_type:
                diagnostics_by_type[target_type]["error"] = REFERENCE_CLOSURE_STORAGE_ERROR
                break
        return
    missing_by_type = await _collect_missing_reference_ids(directory, dataset_id, diagnostics_by_type)
    if not missing_by_type:
        return
    effective_timeout = max(timeout, REQUEST_TIMEOUT_SECONDS)
    for resource_type, missing_ids in missing_by_type.items():
        written, not_found_ids, failed_ids = await _repair_missing_type(
            directory,
            source_record,
            persist,
            resource_type,
            missing_ids,
            timeout=effective_timeout,
            run_id=run_id,
        )
        count_by_type[resource_type] = count_by_type.get(resource_type, 0) + written
        diag_by_field = diagnostics_by_type[resource_type]
        diag_by_field["premera_reference_closure"] = {
            "missing_count": len(missing_ids),
            "written_count": written,
            "not_found_count": len(not_found_ids),
            "failed_count": len(failed_ids),
        }
        if failed_ids:
            diag_by_field["error"] = f"{REFERENCE_CLOSURE_FAILED_ERROR}:{resource_type}:{len(failed_ids)}"
        _LOGGER.info(
            "Premera reference closure for %s: missing=%d written=%d not_found=%d failed=%d",
            resource_type,
            len(missing_ids),
            written,
            len(not_found_ids),
            len(failed_ids),
        )
