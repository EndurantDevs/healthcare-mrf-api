# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Shield of California & Promise Health Plan public FHIR R4 directory helpers."""

from __future__ import annotations

import asyncio
import logging
import os
import re
from collections import Counter
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

from process.provider_directory_fhir_response import is_access_denied_outcome
from process.provider_directory_projection_fhir_values import is_valid_npi

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "blue-shield-ca"
SOURCE_ID = "pdfhir_d6444ea96f09f221567e10b6"
ENDPOINT_ID = "659decd037e264da2213d3f34ebb0be4a029d35ef1d9e286af08d17b86e8ca67"
API_BASE = "https://api.blueshieldca.com/bsc/fhir/fhir-server/api/v4/cloud/provider-directory"
DOC_URL = "https://devportal-dev.blueshieldca.com/bsc/fhir-sandbox/node/1194"

ENDPOINT_RESOURCE_ID = "BSCA-ENDPOINT"
ENDPOINT_REF = f"Endpoint/{ENDPOINT_RESOURCE_ID}"
PAYER_ORG_ID = "BSCA-ORG"
PAYER_ORG_REF = f"Organization/{PAYER_ORG_ID}"

RESOURCES = (
    "Endpoint",
    "InsurancePlan",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
FETCH_ORDER = (
    "Endpoint",
    "InsurancePlan",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
ENDPOINT_STATUSES = ("active", "suspended", "error", "off", "entered-in-error", "test")
INSURANCE_PLAN_STATUSES = ("active", "retired", "draft", "unknown")
PRACTITIONER_GENDERS = ("male", "female", "other", "unknown")
ENDPOINT_SCANNED_RESOURCES = frozenset(
    {
        "InsurancePlan",
        "Organization",
        "Location",
        "HealthcareService",
        "OrganizationAffiliation",
        "PractitionerRole",
    }
)

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
ID_BATCH_SIZE = 50
CONCURRENCY_ENV = "HLTHPRT_BLUE_SHIELD_CA_CONCURRENCY"
DEFAULT_CONCURRENCY = 6
MAX_CONCURRENCY = 12
PARTITION_PLAN_KEY = "blue_shield_ca_partition_plan"

REPAIR_CONCURRENCY = 6
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0, 30.0)
REPAIR_FLUSH_ROWS = 500
REFERENCE_REPAIR_ERROR = "blue_shield_ca_reference_repair_incomplete"

BSCA_NPI_SYSTEM = "http://www.blueshieldca.com/?NPI"
US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
GEOLOCATION_EXT_URL = "http://hl7.org/fhir/StructureDefinition/geolocation"

NODE_REFERENCE_FIELDS: dict[str, dict[str, tuple[str, ...]]] = {
    "Endpoint": {"Organization": ("managing_organization_ref",)},
    "Location": {"Organization": ("managing_organization_ref",)},
    "Organization": {"Organization": ("part_of_ref",)},
    "HealthcareService": {"Organization": ("provided_by_ref",)},
}

_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_PARSED_API_BASE = urlsplit(API_BASE)
_API_BASE_PATH = _PARSED_API_BASE.path.rstrip("/")
_FILTER_QUERY_NAMES = frozenset({"_id", "endpoint", "gender", "partof", "status", "type"})


def is_valid_id(candidate: Any) -> bool:
    """Accept native FHIR logical IDs that are safe as URL path segments."""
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


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Shield of California public FHIR base."""
    canonical = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return canonical == API_BASE


def partition_concurrency() -> int:
    """Return bounded worker concurrency for Blue Shield of California scans."""
    raw_value = os.getenv(CONCURRENCY_ENV, "").strip()
    if raw_value:
        try:
            parsed = int(raw_value)
        except ValueError:
            parsed = DEFAULT_CONCURRENCY
    else:
        parsed = DEFAULT_CONCURRENCY
    return max(1, min(MAX_CONCURRENCY, parsed))


def request_concurrency(directory: Any, source_records: list[dict[str, Any]]) -> int:
    """Size the verified HTTP connector pool when Blue Shield of California is active."""
    if not any(is_source(directory, entry) for entry in source_records):
        return 0
    return min(32, max(partition_concurrency() * 2, 16))


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Recognize indexed search, cursor, _id batch, or direct-read URLs for proxy rotation."""
    if directory._has_fhir_continuation_query(url):
        return True
    parsed = urlsplit(url)
    query_names = {name.lower() for name, _value in parse_qsl(parsed.query, keep_blank_values=True)}
    if query_names & _FILTER_QUERY_NAMES:
        return True
    rel_parts = [part for part in parsed.path.removeprefix(_API_BASE_PATH).strip("/").split("/") if part]
    return len(rel_parts) == 2 and rel_parts[0] in RESOURCES and is_valid_id(rel_parts[1])


def is_confirmed_not_found(status_code: int | None, response_body: Any) -> bool:
    """Recognize genuine upstream 404/410 absence while rejecting access-denied responses."""
    if status_code not in {404, 410}:
        return False
    if not isinstance(response_body, dict):
        return False
    return not is_access_denied_outcome(response_body)


def build_direct_read_url(resource_type: str, resource_id: str) -> str:
    """Build an exact same-origin FHIR read URL for one logical ID."""
    return f"{API_BASE}/{resource_type}/{resource_id}"


def build_id_batch_url(resource_type: str, resource_ids: list[str], *, count: int = PAGE_COUNT) -> str:
    """Build a bounded same-origin _id batch search URL (kept <= 50 IDs to avoid HTTP 431)."""
    query = urlencode({"_id": ",".join(resource_ids), "_count": count})
    return f"{API_BASE}/{resource_type}?{query}"


def build_filtered_search_url(
    resource_type: str,
    param_name: str,
    param_value: str,
    *,
    count: int = PAGE_COUNT,
) -> str:
    """Build an indexed collection search URL without a trailing resource-path slash."""
    query = urlencode({param_name: param_value, "_count": count})
    return f"{API_BASE}/{resource_type}?{query}"


def start_url(directory: Any, url: str) -> str:
    """Attach an indexed predicate to bare collection URLs so probes never run unfiltered scans."""
    del directory
    parsed = urlsplit(url)
    path_without_slash = parsed.path.rstrip("/")
    if not path_without_slash.startswith(f"{_API_BASE_PATH}/"):
        return url
    resource_type = path_without_slash.removeprefix(f"{_API_BASE_PATH}/")
    if resource_type not in RESOURCES:
        return url
    query_items = parse_qsl(parsed.query, keep_blank_values=True)
    non_count_keys = {key.lower() for key, _value in query_items if key.lower() != "_count"}
    if non_count_keys:
        return url
    count_value = next((val for key, val in query_items if key.lower() == "_count"), str(PAGE_COUNT))
    if resource_type == "Endpoint":
        predicate = ("status", "active")
    elif resource_type == "Organization" and count_value == "1":
        predicate = ("type", "payer")
    elif resource_type == "Practitioner":
        predicate = ("gender", "male")
    else:
        predicate = ("endpoint", ENDPOINT_REF)
    updated_query = urlencode([predicate, *query_items], doseq=True)
    return urlunsplit((parsed.scheme, parsed.netloc, path_without_slash, updated_query, ""))


def resolved_next_url(api_base: str, current_url: str, next_link: str) -> str | None:
    """Validate Smile CDR cursor links while preserving the mandatory trailing slash before '?'."""
    if api_base != API_BASE or not isinstance(next_link, str):
        return None
    candidate = next_link.strip()
    if not candidate or "\\" in candidate or any(ord(ch) < 33 for ch in candidate):
        return None
    joined = urljoin(current_url, candidate)
    try:
        parsed = urlsplit(joined)
    except ValueError:
        return None
    if (
        parsed.scheme != "https"
        or parsed.hostname != _PARSED_API_BASE.hostname
        or (parsed.port or 443) != (_PARSED_API_BASE.port or 443)
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
        or "%" in parsed.path
    ):
        return None
    query_by_name = {name.lower(): val for name, val in parse_qsl(parsed.query, keep_blank_values=True)}
    if not query_by_name.get("_getpages") or not query_by_name.get("_pageid"):
        return None
    if parsed.path == f"{_API_BASE_PATH}/":
        return joined
    resource_paths = {f"{_API_BASE_PATH}/{rt}" for rt in RESOURCES}
    return joined if parsed.path in resource_paths else None


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous BSCA FHIR JSON with gzip compression and byte-exact cursor URLs."""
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
            allow_redirects=False,
            preserve_url_bytes=True,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        allow_gzip=True,
    )


def _coordinate_float(raw_value: Any) -> float | None:
    if isinstance(raw_value, bool) or raw_value is None:
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if parsed == parsed else None


def _is_plausible_us_coordinates(latitude: float, longitude: float) -> bool:
    return (
        (24 <= latitude <= 50 and -125 <= longitude <= -66)
        or (51 <= latitude <= 72 and -180 <= longitude <= -129)
        or (18 <= latitude <= 23 and -161 <= longitude <= -154)
        or (17 <= latitude <= 19 and -68 <= longitude <= -64)
        or (13 <= latitude <= 16 and 144 <= longitude <= 146)
        or (-15 <= latitude <= -10 and -171 <= longitude <= -168)
    )


def _needs_us_longitude_negation(latitude: float, longitude: float) -> bool:
    """Return True when positive US Western-hemisphere longitude was emitted without its minus sign."""
    if longitude <= 0:
        return False
    return _is_plausible_us_coordinates(latitude, -longitude) and not _is_plausible_us_coordinates(latitude, longitude)


def _normalize_location_position(position: Any) -> Any:
    if not isinstance(position, dict):
        return position
    latitude = _coordinate_float(position.get("latitude"))
    longitude = _coordinate_float(position.get("longitude"))
    if latitude is None or longitude is None or not _needs_us_longitude_negation(latitude, longitude):
        return position
    raw_lon = position["longitude"]
    negated_lon = -raw_lon if isinstance(raw_lon, (int, float)) and not isinstance(raw_lon, bool) else -longitude
    return {**position, "longitude": negated_lon}


def _normalize_geolocation_extension(extension_by_field: Any) -> Any:
    if not isinstance(extension_by_field, dict):
        return extension_by_field
    ext_url = str(extension_by_field.get("url") or "").strip().rstrip("/").lower()
    sub_extensions = extension_by_field.get("extension")
    if ext_url != GEOLOCATION_EXT_URL.lower() or not isinstance(sub_extensions, list):
        return extension_by_field
    lat_val = None
    lon_index = None
    lon_val = None
    for idx, sub_ext in enumerate(sub_extensions):
        if not isinstance(sub_ext, dict):
            continue
        sub_url = str(sub_ext.get("url") or "").strip().lower()
        if sub_url == "latitude":
            lat_val = _coordinate_float(sub_ext.get("valueDecimal"))
        elif sub_url == "longitude":
            lon_index = idx
            lon_val = _coordinate_float(sub_ext.get("valueDecimal"))
    if lat_val is None or lon_val is None or lon_index is None or not _needs_us_longitude_negation(lat_val, lon_val):
        return extension_by_field
    raw_lon = sub_extensions[lon_index].get("valueDecimal")
    negated = -raw_lon if isinstance(raw_lon, (int, float)) and not isinstance(raw_lon, bool) else -lon_val
    updated_subs = list(sub_extensions)
    updated_subs[lon_index] = {**sub_extensions[lon_index], "valueDecimal": negated}
    return {**extension_by_field, "extension": updated_subs}


def _normalize_location_address(address: Any) -> Any:
    if not isinstance(address, dict):
        return address
    extensions = address.get("extension")
    if not isinstance(extensions, list):
        return address
    has_changes = False
    updated_exts = []
    for ext in extensions:
        normalized = _normalize_geolocation_extension(ext)
        if normalized is not ext:
            has_changes = True
        updated_exts.append(normalized)
    return {**address, "extension": updated_exts} if has_changes else address


def _normalize_location(resource: dict[str, Any]) -> dict[str, Any]:
    position = _normalize_location_position(resource.get("position"))
    address = _normalize_location_address(resource.get("address"))
    if position is resource.get("position") and address is resource.get("address"):
        return resource
    updated_by_field = dict(resource)
    if position is not resource.get("position"):
        updated_by_field["position"] = position
    if address is not resource.get("address"):
        updated_by_field["address"] = address
    return updated_by_field


def _has_valid_us_npi(resource: dict[str, Any]) -> bool:
    for identifier_by_field in resource.get("identifier") or []:
        if not isinstance(identifier_by_field, dict):
            continue
        system = str(identifier_by_field.get("system") or "").strip().lower()
        value = str(identifier_by_field.get("value") or "").strip()
        if system == US_NPI_SYSTEM and is_valid_npi(value):
            return True
    return False


def _extract_bsca_npi(resource: dict[str, Any]) -> str | None:
    for identifier_by_field in resource.get("identifier") or []:
        if not isinstance(identifier_by_field, dict):
            continue
        system = str(identifier_by_field.get("system") or "").strip().lower()
        if system != BSCA_NPI_SYSTEM.lower():
            continue
        value = str(identifier_by_field.get("value") or "").strip()
        if is_valid_npi(value):
            return value
    return None


def _normalize_npi_identifiers(resource: dict[str, Any]) -> dict[str, Any]:
    if _has_valid_us_npi(resource):
        return resource
    promoted_npi = _extract_bsca_npi(resource)
    if not promoted_npi:
        return resource
    raw_identifiers = resource.get("identifier")
    identifiers = [
        ident
        for ident in (raw_identifiers if isinstance(raw_identifiers, list) else [])
        if not (isinstance(ident, dict) and str(ident.get("system") or "").strip().lower() == US_NPI_SYSTEM)
    ]
    identifiers.append({"system": US_NPI_SYSTEM, "value": promoted_npi})
    return {**resource, "identifier": identifiers}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Repair positive US Location longitudes and promote BSCA custom ?NPI identifiers."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "Location":
        return _normalize_location(resource), resource_url
    if resource_type in {"Organization", "Practitioner"}:
        return _normalize_npi_identifiers(resource), resource_url
    return resource, resource_url


def _parse_single_resource(
    directory: Any,
    source_record: dict[str, Any],
    resource_body: dict[str, Any],
    resource_url: str,
    *,
    run_id: str | None,
) -> tuple[type, dict[str, Any]] | None:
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


async def _fetch_single_repair_node(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    resource_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[str, tuple[type, dict[str, Any]] | None]:
    """Read one missing referenced node by direct GET with bounded transient retry."""
    from process import provider_directory_source_proxy as source_proxy

    url = build_direct_read_url(resource_type, resource_id)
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
                parsed = _parse_single_resource(directory, source_record, resource_body, url, run_id=run_id)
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


async def _fetch_batch_repair_nodes(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    resource_ids: list[str],
    *,
    timeout: int,
    run_id: str | None,
) -> dict[str, tuple[type, dict[str, Any]]] | None:
    """Attempt one <=50-ID _id batch lookup; return None when direct-GET fallback is required."""
    from process import provider_directory_source_proxy as source_proxy

    url = build_id_batch_url(resource_type, resource_ids, count=max(PAGE_COUNT, len(resource_ids)))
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
    entries = directory._bundle_entries(bundle_body)
    requested_id_set = set(resource_ids)
    total = bundle_body.get("total")
    if isinstance(total, int) and (total < 0 or total > len(resource_ids) or total != len(entries)):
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
        parsed = _parse_single_resource(
            directory,
            source_record,
            resource,
            directory._clean_text(entry.get("fullUrl")) or build_direct_read_url(resource_type, rid),
            run_id=run_id,
        )
        if parsed is None:
            return None
        parsed_by_id[rid] = parsed
    return parsed_by_id


def _partition_repair_batches(missing_keys: list[tuple[str, str]]) -> list[tuple[str, list[str], bool]]:
    ids_by_type: dict[str, list[str]] = {}
    for resource_type, resource_id in missing_keys:
        if is_valid_id(resource_id):
            ids_by_type.setdefault(resource_type, []).append(resource_id)
    batches: list[tuple[str, list[str], bool]] = []
    for resource_type, resource_ids in ids_by_type.items():
        for offset in range(0, len(resource_ids), ID_BATCH_SIZE):
            chunk = resource_ids[offset : offset + ID_BATCH_SIZE]
            batches.append((resource_type, chunk, len(chunk) > 1))
    return batches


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
    """Resolve missing references via 50-ID _id batches with direct-GET confirmation fallback."""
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
        found_by_id: dict[str, tuple[type, dict[str, Any]]] = {}
        remaining_ids = list(ids)
        if use_batch:
            async with semaphore:
                batch_by_id = await _fetch_batch_repair_nodes(
                    directory, source_record, resource_type, ids, timeout=timeout, run_id=run_id
                )
            if batch_by_id is not None:
                found_by_id = batch_by_id
                remaining_ids = [rid for rid in ids if rid not in found_by_id]
        direct_outcomes: list[tuple[str, str, tuple[type, dict[str, Any]] | None]] = []
        for rid in remaining_ids:
            async with semaphore:
                outcome, parsed = await _fetch_single_repair_node(
                    directory, source_record, resource_type, rid, timeout=timeout, run_id=run_id
                )
            direct_outcomes.append((rid, outcome, parsed))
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


def _merged_reference_fields(directory: Any) -> dict[str, dict[str, tuple[str, ...]]]:
    from process import provider_directory_uhc_scan as uhc_scan

    target_types = ("Organization", "Practitioner", "Location", "HealthcareService", "Endpoint")
    source_types = (
        "InsurancePlan",
        "PractitionerRole",
        "OrganizationAffiliation",
        "HealthcareService",
        "Organization",
        "Location",
        "Endpoint",
    )
    fields_by_source = {
        src: dict(targets)
        for src, targets in uhc_scan.reference_fields(directory, set(RESOURCES), source_types, target_types).items()
    }
    for src, extra_targets in NODE_REFERENCE_FIELDS.items():
        merged = fields_by_source.setdefault(src, {})
        for target_type, field_names in extra_targets.items():
            existing = merged.get(target_type, ())
            merged[target_type] = tuple(dict.fromkeys((*existing, *field_names)))
    return fields_by_source


async def _repair_missing_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    dataset_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, dict[str, int]], list[tuple[str, str]]]:
    """Repair missing referenced nodes across all eight R8 collections."""
    from process import provider_directory_uhc_scan as uhc_scan

    target_types = ("Organization", "Practitioner", "Location", "HealthcareService", "Endpoint")
    fields_by_source = _merged_reference_fields(directory)
    counts_by_type: dict[str, Counter[str]] = {rt: Counter() for rt in target_types}
    attempted_keys: set[tuple[str, str]] = set()
    semaphore = asyncio.Semaphore(REPAIR_CONCURRENCY)

    from process.provider_directory_stage2_progress import emit_closure_round_fetch, emit_closure_round_start

    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_closure_round_start(_LOGGER, "Blue Shield CA", dataset_id, repair_round + 1)
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key not in attempted_keys and is_valid_id(key[1])]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, missing_keys
        attempted_keys.update(missing_keys)
        await emit_closure_round_fetch(
            _LOGGER, "Blue Shield CA", repair_round + 1, len(missing_keys), len(attempted_keys)
        )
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
    """Close missing references across all eight BSCA R8 collections and confirm 404 absences."""
    from process import provider_directory_blue_shield_ca_partition as bsca_partition
    from process import provider_directory_uhc_scan as uhc_scan

    crawled_diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in FETCH_ORDER]
    if not all(diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in crawled_diagnostics):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required():
        for diagnostic in crawled_diagnostics:
            assert diagnostic is not None
            diagnostic["error"] = REFERENCE_REPAIR_ERROR
        return
    repair_counts, unresolved_keys = await _repair_missing_references(
        directory,
        source_record,
        persist,
        dataset_id,
        timeout=timeout,
        run_id=run_id,
    )
    stored_by_type = (
        await uhc_scan.stored_resource_counts(directory, dataset_id, RESOURCES)
        if _stored_count is _DEFAULT_STORED_COUNT
        else {rt: await _stored_count(directory, dataset_id, rt) for rt in RESOURCES}
    )
    checkpoint_ctx = source_record.get("_pagination_checkpoint_context")
    root_run_id = getattr(checkpoint_ctx, "acquisition_root_run_id", None) or run_id
    bsca_partition.release_runtime(source_record["source_id"], root_run_id)
    confirmed_not_found = sum(counts.get("not_found", 0) for counts in repair_counts.values())
    for target_type in ("Organization", "Practitioner", "Location", "HealthcareService", "Endpoint"):
        count_by_type[target_type] = stored_by_type[target_type]
    _LOGGER.info(
        "Blue Shield CA reference closure finished: stored=%s repair=%s not_found=%s unresolved=%s",
        stored_by_type,
        repair_counts,
        confirmed_not_found,
        len(unresolved_keys),
    )
    for resource_type, diagnostic in zip(FETCH_ORDER, crawled_diagnostics, strict=True):
        assert diagnostic is not None
        diagnostic["blue_shield_ca_acquisition"] = {
            "rows_stored": stored_by_type[resource_type],
            "reference_repair": repair_counts,
            "confirmed_not_found": confirmed_not_found,
            "unresolved_references": len(unresolved_keys),
        }
        if unresolved_keys:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR
