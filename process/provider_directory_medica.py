# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Medica public Plan-Net FHIR transport, normalization, and reference closure."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import os
import re
import time
from collections import Counter
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urlsplit

_LOGGER = logging.getLogger(__name__)

API_BASE = "https://medica.healthsparq.com/api/provider-fhir-service/v1/fhir"
TOKEN_URL = "https://medica.healthsparq.com/api/healthsparq-public-login-service/v1/token"
DOC_URL = "https://medica.healthsparq.com/api/provider-fhir-service/v3/api-docs"
SOURCE_ID = "pdfhir_51093e0848c72ff8828935ec"
ENDPOINT_ID = "885af9c6cb77ea826c8925ae583df419a1975b8e5e1c5ae7a0062dda561bc723"
INSURER_CODE = "MEDICAHEALTHPLANS_I"
BRAND_CODE = "MEDICAHEALTHPLANS"
INSURER_RAW_IDS = ("insurer-MEDICAHEALTHPLANS_I",)

RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
CRAWLED_RESOURCES = (
    "InsurancePlan",
    "Organization",
    "OrganizationAffiliation",
    "PractitionerRole",
)
PARTITIONED_RESOURCES = (
    "Organization",
    "OrganizationAffiliation",
    "PractitionerRole",
)
NODE_RESOURCES = (
    "Practitioner",
    "Location",
)
ORGANIZATION_SCAN_TYPES = ("prvgrp", "fac")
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
DEEP_OFFSET_THRESHOLD = 1_500_000
DEEP_WINDOW_SIZE = 10_000
REQUEST_TIMEOUT_SECONDS = 60
CONCURRENCY_ENV = "HLTHPRT_MEDICA_CONCURRENCY"
DEFAULT_CONCURRENCY = 24
MAX_CONCURRENCY = 48
PARTITION_PLAN_KEY = "medica_partition_plan"
REPAIR_CONCURRENCY = 24
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0)
REPAIR_FLUSH_ROWS = 1000
REFERENCE_REPAIR_ERROR = "medica_reference_repair_incomplete"

_TOKEN_DEFAULT_TTL_SECONDS = 900.0
_TOKEN_MAX_CACHE_SECONDS = 600.0
_TOKEN_EXPIRY_SKEW_SECONDS = 180.0
_TOKEN_REQUEST_TIMEOUT_SECONDS = 20.0
_TOKEN_PAYLOAD = json.dumps({"insurerCode": INSURER_CODE, "brandCode": BRAND_CODE}).encode("utf-8")

_ALLOWED_NEXT_HOSTS = frozenset(
    {
        "medica.healthsparq.com",
        "provider-fhir-service.prd2.healthsparq.com",
    }
)
_ALLOWED_NEXT_PREFIXES = (
    "/api/provider-fhir-service/v1/fhir/",
    "/v1/fhir/",
)
_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_INVALID_ID_CHARS_RE = re.compile(r"[^A-Za-z0-9.-]+")
_ADDRESS_DEBUG_MARKER = " Address("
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
_KNOWN_NON_FHIR_RAW_IDS = ("insurer-MEDICAHEALTHPLANS_I",)
_KNOWN_RAW_ID_BY_NORMALIZED: dict[str, str] = {}
_RAW_ID_BY_NORMALIZED: dict[str, str] = {}
_TOKEN_STATE_BY_LOOP: dict[int, dict[str, Any]] = {}


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Medica public Plan-Net FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def partition_concurrency() -> int:
    """Return bounded worker concurrency for Medica partitioned scans."""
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
    """Size the verified host pool for concurrent Medica partition workers."""
    has_medica = any(is_source(directory, record) for record in source_records)
    return min(100, partition_concurrency() + 8) if has_medica else 1


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Recognize continuation or scoped partition URLs eligible for proxy rotation on HTTP 403."""
    if directory._has_fhir_continuation_query(url):
        return True
    query_names = {name.lower() for name, _value in parse_qsl(urlsplit(url).query, keep_blank_values=True)}
    return bool(query_names & {"network", "type", "_include"})


def normalize_id(raw_id: str) -> str:
    """Convert non-conforming upstream IDs deterministically into valid HL7 FHIR R4 IDs."""
    if _FHIR_ID_RE.fullmatch(raw_id):
        return raw_id
    digest = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:10]
    cleaned = _INVALID_ID_CHARS_RE.sub("-", raw_id).strip("-")
    prefix = cleaned[:53].rstrip("-")
    normalized = f"{prefix}-{digest}" if prefix else digest
    if len(_RAW_ID_BY_NORMALIZED) < _MAX_RAW_ID_CACHE:
        _RAW_ID_BY_NORMALIZED[normalized] = raw_id
    return normalized


def raw_id_for_fetch(normalized_id: str) -> str:
    """Recover the upstream ID required for direct GET reference repair."""
    return _KNOWN_RAW_ID_BY_NORMALIZED.get(normalized_id) or _RAW_ID_BY_NORMALIZED.get(normalized_id) or normalized_id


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


def _normalize_address_dict(address: Any) -> Any:
    """Strip HealthSparq serialized Java Address(...) debug suffixes from address.text."""
    if not isinstance(address, dict):
        return address
    raw_text = address.get("text")
    if not isinstance(raw_text, str) or _ADDRESS_DEBUG_MARKER not in raw_text:
        return address
    cleaned_text = raw_text.split(_ADDRESS_DEBUG_MARKER, 1)[0].strip()
    if cleaned_text == raw_text:
        return address
    if cleaned_text:
        return {**address, "text": cleaned_text}
    return {field_key: field_val for field_key, field_val in address.items() if field_key != "text"}


def _normalize_address_field(address_value: Any) -> Any:
    if isinstance(address_value, dict):
        return _normalize_address_dict(address_value)
    if not isinstance(address_value, list):
        return address_value
    has_changes = False
    normalized_items = []
    for entry in address_value:
        updated = _normalize_address_dict(entry)
        if updated is not entry:
            has_changes = True
        normalized_items.append(updated)
    return normalized_items if has_changes else address_value


def _coordinate_float(raw_value: Any) -> float | None:
    if isinstance(raw_value, bool) or raw_value is None:
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if parsed == parsed else None


def _normalize_location_position(position: Any) -> Any:
    """Correct swapped US (longitude, latitude) pairs emitted by HealthSparq Location.position."""
    if not isinstance(position, dict):
        return position
    latitude = _coordinate_float(position.get("latitude"))
    longitude = _coordinate_float(position.get("longitude"))
    if latitude is None or longitude is None:
        return position
    is_swapped_us = -180.0 <= latitude <= -60.0 and 15.0 <= longitude <= 72.0
    if not is_swapped_us:
        return position
    return {
        **position,
        "latitude": position["longitude"],
        "longitude": position["latitude"],
    }


def _apply_normalized_field(
    original: dict[str, Any],
    current: dict[str, Any],
    field_name: str,
    normalized_value: Any,
) -> dict[str, Any]:
    if normalized_value is original.get(field_name):
        return current
    updated = dict(original) if current is original else current
    updated[field_name] = normalized_value
    return updated


def normalize_resource(source_id: str, resource: dict[str, Any]) -> dict[str, Any]:
    """Normalize Medica non-FHIR IDs, swapped US coordinates, and debug address text."""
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
            normalized_by_field = _apply_normalized_field(
                resource, normalized_by_field, field_name, _normalize_ref_dict(resource[field_name])
            )
    for field_name in _LIST_REF_FIELDS:
        if field_name in resource:
            normalized_by_field = _apply_normalized_field(
                resource, normalized_by_field, field_name, _normalize_ref_list(resource[field_name])
            )
    if "extension" in resource:
        normalized_by_field = _apply_normalized_field(
            resource, normalized_by_field, "extension", _normalize_extensions(resource["extension"])
        )
    if "address" in resource:
        normalized_by_field = _apply_normalized_field(
            resource, normalized_by_field, "address", _normalize_address_field(resource["address"])
        )
    if resource.get("resourceType") == "Location" and "position" in resource:
        normalized_by_field = _apply_normalized_field(
            resource, normalized_by_field, "position", _normalize_location_position(resource["position"])
        )
    return normalized_by_field


def normalize_resource_url(
    resource_url: str | None,
    resource_type: str | None,
    normalized_id: str | None,
) -> str | None:
    """Align fullUrl trailing IDs with normalized Medica IDs."""
    if not isinstance(resource_url, str) or not resource_url.strip() or not resource_type or not normalized_id:
        return resource_url
    parsed = urlsplit(resource_url.strip())
    segments = [segment for segment in parsed.path.split("/") if segment]
    if len(segments) >= 2 and segments[-2] == resource_type:
        segments[-1] = normalized_id
        return parsed._replace(path="/" + "/".join(segments)).geturl()
    return resource_url


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize both payload and fullUrl for Medica; pass other sources through."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    normalized = normalize_resource(source_id, resource)
    normalized_id = normalized.get("id") if isinstance(normalized.get("id"), str) else None
    resource_type = normalized.get("resourceType") if isinstance(normalized.get("resourceType"), str) else None
    return normalized, normalize_resource_url(resource_url, resource_type, normalized_id)


def _collection_from_url(url: str) -> str | None:
    path = urlsplit(url).path
    for prefix in _ALLOWED_NEXT_PREFIXES:
        if path.startswith(prefix):
            tail = path[len(prefix) :].strip("/")
            if tail and "/" not in tail and tail in _REFERENCE_RESOURCE_TYPES:
                return tail
    return None


def resolved_next_url(api_base: str, current_url: str, next_link: str) -> str:
    """Validate and rewrite HealthSparq root-relative /v1/fhir next links onto API_BASE."""
    if api_base != API_BASE:
        raise ValueError("untrusted_medica_api_base")
    candidate = next_link.strip()
    if not candidate or "\\" in candidate or any(ord(character) < 33 for character in candidate):
        raise ValueError("untrusted_medica_pagination_link")
    parsed = urlsplit(candidate)
    if parsed.fragment or parsed.username is not None or parsed.password is not None:
        raise ValueError("untrusted_medica_pagination_link")
    if parsed.scheme or parsed.netloc:
        if parsed.scheme.lower() != "https" or (parsed.hostname or "").lower() not in _ALLOWED_NEXT_HOSTS:
            raise ValueError("untrusted_medica_pagination_link")
        if parsed.port not in {None, 443}:
            raise ValueError("untrusted_medica_pagination_link")
    if any(segment in {".", ".."} for segment in parsed.path.split("/")):
        raise ValueError("untrusted_medica_pagination_link")
    expected_collection = _collection_from_url(current_url)
    next_collection = _collection_from_url(parsed.path)
    if not expected_collection or next_collection != expected_collection or not parsed.query:
        raise ValueError("untrusted_medica_pagination_link")
    return f"{API_BASE}/{next_collection}?{parsed.query}"


def build_network_list_url(page_count: int = PAGE_COUNT) -> str:
    """Build the Plan-Net network discovery URL for Medica."""
    return f"{API_BASE}/Organization?type=ntwk&_count={page_count}"


def build_payer_list_url(page_count: int = PAGE_COUNT) -> str:
    """Build the Plan-Net payer organization discovery URL for Medica."""
    return f"{API_BASE}/Organization?type=payer&_count={page_count}"


def build_direct_read_url(resource_type: str, raw_or_normalized_id: str) -> str:
    """Build a direct FHIR instance GET URL using the raw upstream ID."""
    raw_id = raw_id_for_fetch(raw_or_normalized_id)
    return f"{API_BASE}/{resource_type}/{quote(raw_id, safe='')}"


def build_partition_url(
    resource_type: str,
    *,
    offset: int = 0,
    page_count: int = PAGE_COUNT,
    network_raw_id: str | None = None,
    org_type: str | None = None,
    include_related: bool = True,
) -> str:
    """Build a deterministic Medica search URL preserving required query parameters."""
    if resource_type not in PARTITIONED_RESOURCES:
        raise ValueError("untrusted_medica_resource_type")
    parts: list[str] = []
    if org_type is not None:
        parts.append(f"type={quote(org_type, safe='')}")
    if network_raw_id is not None:
        encoded_net = quote(f"Organization/{network_raw_id}", safe="/")
        parts.append(f"network={encoded_net}")
    parts.append(f"_count={page_count}")
    if offset > 0:
        parts.append(f"_getpagesoffset={offset}")
    if include_related:
        for include_param in INCLUDE_PARAMS_BY_RESOURCE.get(resource_type, ()):
            parts.append(f"_include={quote(include_param, safe=':')}")
    return f"{API_BASE}/{resource_type}?" + "&".join(parts)


def next_link(directory: Any, source_record: dict[str, Any], current_url: str, bundle: dict[str, Any]) -> str | None:
    """Extract and validate a server-issued continuation URL."""
    links = bundle.get("link")
    if not isinstance(links, list):
        return None
    for link in links:
        if isinstance(link, dict) and link.get("relation") == "next":
            raw_next = directory._clean_text(link.get("url"))
            if raw_next:
                return directory._resolved_fhir_next_url(source_record, current_url, raw_next)
    return None


def _parse_jwt_exp_epoch(token: str) -> float | None:
    parts = token.split(".")
    if len(parts) != 3:
        return None
    padded = parts[1] + ("=" * ((4 - len(parts[1]) % 4) % 4))
    try:
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except Exception:
        return None
    raw_exp = payload.get("exp") if isinstance(payload, dict) else None
    return float(raw_exp) if isinstance(raw_exp, (int, float)) else None


def _token_state() -> dict[str, Any]:
    loop_id = id(asyncio.get_running_loop())
    state_by_field = _TOKEN_STATE_BY_LOOP.get(loop_id)
    if state_by_field is None:
        if len(_TOKEN_STATE_BY_LOOP) >= 8:
            _TOKEN_STATE_BY_LOOP.pop(next(iter(_TOKEN_STATE_BY_LOOP)), None)
        state_by_field = {"lock": asyncio.Lock(), "token": None, "refresh_at": 0.0}
        _TOKEN_STATE_BY_LOOP[loop_id] = state_by_field
    return state_by_field


def clear_token_cache() -> None:
    """Clear cached public Subject-Tokens (used after run completion and in tests)."""
    _TOKEN_STATE_BY_LOOP.clear()


async def _request_public_token(directory: Any, timeout: float) -> tuple[str | None, float]:
    """Mint one anonymous Medica HealthSparq Subject-Token via the public login service."""
    active_session = _select_http_session(directory)
    owner = (
        contextlib.nullcontext(active_session)
        if active_session is not None
        else directory._source_http_client_session(require_verified_tls=True)
    )
    req_timeout = directory.aiohttp.ClientTimeout(total=min(_TOKEN_REQUEST_TIMEOUT_SECONDS, max(5.0, float(timeout))))
    headers_by_name = {"Content-Type": "application/json", "Accept": "application/json"}
    try:
        async with owner as client:
            async with client.post(
                TOKEN_URL,
                data=_TOKEN_PAYLOAD,
                headers=headers_by_name,
                timeout=req_timeout,
                allow_redirects=False,
            ) as response:
                if not 200 <= response.status < 300:
                    return None, 0.0
                token = (response.headers.get("Subject-Token") or response.headers.get("subject-token") or "").strip()
    except Exception:
        return None, 0.0
    if not token:
        return None, 0.0
    now_wall = time.time()
    now_mono = time.monotonic()
    exp_epoch = _parse_jwt_exp_epoch(token)
    ttl_seconds = (exp_epoch - now_wall) if exp_epoch is not None else _TOKEN_DEFAULT_TTL_SECONDS
    refresh_in = max(30.0, min(_TOKEN_MAX_CACHE_SECONDS, ttl_seconds - _TOKEN_EXPIRY_SKEW_SECONDS))
    return token, now_mono + refresh_in


async def acquire_public_token(
    directory: Any,
    *,
    timeout: float = _TOKEN_REQUEST_TIMEOUT_SECONDS,
    rejected_token: str | None = None,
) -> str | None:
    """Return a cached or freshly minted public Subject-Token without concurrent stampedes."""
    state = _token_state()
    now_mono = time.monotonic()
    cached = state["token"]
    if cached and cached != rejected_token and now_mono < state["refresh_at"]:
        return cached
    async with state["lock"]:
        now_mono = time.monotonic()
        cached = state["token"]
        if cached and cached != rejected_token and now_mono < state["refresh_at"]:
            return cached
        token, refresh_at = await _request_public_token(directory, timeout)
        if not token:
            return None
        state["token"] = token
        state["refresh_at"] = refresh_at
        return token


def _select_http_session(directory: Any) -> Any:
    pinned_session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    if pinned_session is not None and not pinned_session.closed:
        return pinned_session
    active_session = directory._SOURCE_HTTP_SESSION.get()
    if active_session is not None and not active_session.closed:
        return active_session
    return None


async def _send_get_json(
    directory: Any,
    url: str,
    *,
    timeout: int,
    token: str,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    headers_by_name = {
        "Accept": "application/fhir+json, application/json",
        "Subject-Token": token,
    }
    active_session = _select_http_session(directory)
    if active_session is not None:
        return await directory._fetch_json_with_source_session(
            active_session,
            url,
            timeout=timeout,
            allow_redirects=False,
            extra_headers=headers_by_name,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        extra_headers=headers_by_name,
        allow_gzip=True,
    )


async def fetch_json(
    directory: Any,
    _source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped Medica FHIR JSON using the anonymous public Subject-Token."""
    token = await acquire_public_token(directory, timeout=timeout)
    if not token:
        return None, None, "medica_public_token_unavailable", 0
    status, payload, error, elapsed_ms = await _send_get_json(directory, url, timeout=timeout, token=token)
    if status != 401 or error is not None:
        return status, payload, error, elapsed_ms
    refreshed = await acquire_public_token(directory, timeout=timeout, rejected_token=token)
    if not refreshed:
        return status, payload, error, elapsed_ms
    retry_status, retry_payload, retry_error, retry_ms = await _send_get_json(
        directory, url, timeout=timeout, token=refreshed
    )
    return retry_status, retry_payload, retry_error, elapsed_ms + retry_ms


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
    """Repair any missing Organization, Practitioner, or Location nodes by direct GET."""
    from process import provider_directory_uhc_scan as uhc_scan

    target_types = ("Organization", "Practitioner", "Location")
    fields_by_source = uhc_scan.reference_fields(directory, set(RESOURCES), CRAWLED_RESOURCES, target_types)
    fields_by_source |= NODE_REFERENCE_FIELDS
    counts_by_type: dict[str, Counter[str]] = {resource_type: Counter() for resource_type in target_types}
    attempted_keys: set[tuple[str, str]] = set()
    semaphore = asyncio.Semaphore(REPAIR_CONCURRENCY)

    from process.provider_directory_stage2_progress import emit_closure_round_fetch, emit_closure_round_start

    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_closure_round_start(_LOGGER, "Medica", dataset_id, repair_round + 1)
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key not in attempted_keys]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, missing_keys
        attempted_keys.update(missing_keys)
        await emit_closure_round_fetch(_LOGGER, "Medica", repair_round + 1, len(missing_keys), len(attempted_keys))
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
    """Verify referential closure across all six A6 collections and repair missing nodes."""
    from process import provider_directory_medica_partition as medica_partition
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
    medica_partition.release_runtime(source_record["source_id"], root_run_id)
    confirmed_not_found = sum(counts.get("not_found", 0) for counts in repair_counts.values())
    count_by_type.update({resource_type: stored_by_type[resource_type] for resource_type in NODE_RESOURCES})
    _LOGGER.info(
        "Medica reference closure finished: stored=%s repair=%s not_found=%s unresolved=%s",
        stored_by_type,
        repair_counts,
        confirmed_not_found,
        len(unresolved_keys),
    )
    for resource_type, diagnostic in zip(CRAWLED_RESOURCES, crawled_diagnostics, strict=True):
        assert diagnostic is not None
        diagnostic["medica_acquisition"] = {
            "rows_stored": stored_by_type[resource_type],
            "node_rows_stored": {node_type: stored_by_type[node_type] for node_type in NODE_RESOURCES},
            "reference_repair": repair_counts,
            "confirmed_not_found": confirmed_not_found,
            "unresolved_references": len(unresolved_keys),
        }
        if unresolved_keys:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR


def _is_valid_partition_entry(part: Any, seen_ids: set[str]) -> bool:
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
        return False
    network_id = part.get("n")
    if network_id is not None and (not isinstance(network_id, str) or not network_id.strip()):
        return False
    org_type = part.get("t")
    return org_type is None or org_type in ORGANIZATION_SCAN_TYPES


def validate_partition_plan(plan: Any, resource_type: str, page_count_cap: int) -> dict[str, Any]:
    """Validate a persisted Medica partition checkpoint plan before resuming."""
    if (
        not isinstance(plan, dict)
        or plan.get("version") != 1
        or plan.get("resource_type") != resource_type
        or type(plan.get("page_count")) is not int
        or not 1 <= plan["page_count"] <= page_count_cap
        or not isinstance(plan.get("partitions"), list)
        or not plan["partitions"]
    ):
        raise ValueError("medica_partition_plan_invalid")
    seen_ids: set[str] = set()
    for part in plan["partitions"]:
        if not _is_valid_partition_entry(part, seen_ids):
            raise ValueError("medica_partition_plan_invalid")
        seen_ids.add(part["id"])
    return plan


def build_offset_partitions(
    *,
    prefix: str,
    network_raw_id: str | None = None,
    org_type: str | None = None,
    ceiling: int,
    window_size: int = WINDOW_SIZE,
    deep_threshold: int = DEEP_OFFSET_THRESHOLD,
    deep_window_size: int = DEEP_WINDOW_SIZE,
) -> list[dict[str, Any]]:
    """Create contiguous offset windows covering [0, ceiling) plus an open tail window."""
    effective_ceiling = max(window_size, int(ceiling))
    partitions: list[dict[str, Any]] = []
    start = 0
    index = 0
    while start < effective_ceiling:
        step = deep_window_size if start >= deep_threshold else window_size
        end = start + step
        is_tail = end >= effective_ceiling
        part_by_field: dict[str, Any] = {
            "id": f"{prefix}:w{index}",
            "s": "a",
            "st": start,
            "en": None if is_tail else end,
            "o": start,
            "p": 0,
            "r": 0,
        }
        if network_raw_id is not None:
            part_by_field["n"] = network_raw_id
        if org_type is not None:
            part_by_field["t"] = org_type
        partitions.append(part_by_field)
        start = end
        index += 1
    return partitions
