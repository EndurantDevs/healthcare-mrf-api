# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Subject-Token Plan-Net FHIR transport, normalization, and reference closure."""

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

from process.provider_directory_subject_token_insurers import (
    API_BASE_SET,
    API_BASES,
    INSURER_DIRECTORIES,
    NODE_RESOURCES,
    PARTITIONED_RESOURCES,
    SOURCE_IDS,
    InsurerDirectoryEndpoint,
    insurer_for_api_base,
    insurer_for_entry_id,
    insurer_for_source,
    insurer_for_source_id,
    is_api_base,
    is_request_url,
    is_source,
)

__all__ = [
    "API_BASES",
    "API_BASE_SET",
    "CONCURRENCY_ENV",
    "DEEP_OFFSET_THRESHOLD",
    "DEEP_WINDOW_SIZE",
    "DEFAULT_CONCURRENCY",
    "INCLUDE_PARAMS_BY_RESOURCE",
    "INSURER_DIRECTORIES",
    "InsurerDirectoryEndpoint",
    "MAX_CONCURRENCY",
    "NODE_REFERENCE_FIELDS",
    "NODE_RESOURCES",
    "PAGE_COUNT",
    "PARTITIONED_RESOURCES",
    "PARTITION_PLAN_KEY",
    "REFERENCE_REPAIR_ERROR",
    "REQUEST_TIMEOUT_SECONDS",
    "SOURCE_IDS",
    "WINDOW_SIZE",
    "acquire_public_token",
    "build_direct_read_url",
    "build_network_list_url",
    "build_offset_partitions",
    "build_partition_url",
    "build_payer_list_url",
    "clear_token_cache",
    "close_references",
    "fetch_json",
    "insurer_for_api_base",
    "insurer_for_entry_id",
    "insurer_for_source",
    "insurer_for_source_id",
    "is_api_base",
    "is_partition_or_continuation_url",
    "is_request_url",
    "is_source",
    "next_link",
    "normalize_id",
    "normalize_reference",
    "normalize_resource",
    "normalize_resource_and_url",
    "normalize_resource_url",
    "partition_concurrency",
    "raw_id_for_fetch",
    "request_concurrency",
    "resolved_next_url",
    "validate_partition_plan",
]

_LOGGER = logging.getLogger(__name__)

_ALLOWED_NEXT_PREFIXES = (
    "/api/provider-fhir-service/v1/fhir/",
    "/v1/fhir/",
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
DEEP_OFFSET_THRESHOLD = 1_500_000
DEEP_WINDOW_SIZE = 10_000
REQUEST_TIMEOUT_SECONDS = 60
CONCURRENCY_ENV = "HLTHPRT_SUBJECT_TOKEN_CONCURRENCY"
DEFAULT_CONCURRENCY = 24
MAX_CONCURRENCY = 48
PARTITION_PLAN_KEY = "subject_token_partition_plan"
REPAIR_CONCURRENCY = 24
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0)
REPAIR_FLUSH_ROWS = 1000
REFERENCE_REPAIR_ERROR = "subject_token_reference_repair_incomplete"

_TOKEN_DEFAULT_TTL_SECONDS = 900.0
_TOKEN_MAX_CACHE_SECONDS = 600.0
_TOKEN_EXPIRY_SKEW_SECONDS = 180.0
_TOKEN_REQUEST_TIMEOUT_SECONDS = 20.0
_MAX_TOKEN_CACHE_ENTRIES = 64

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
    "coverageArea",
)
_MAX_RAW_ID_CACHE = 100_000
_ENCODED_ID_PREFIX = "st1."
_HASHED_ID_PREFIX = "sth."
_MAX_REVERSIBLE_ID_BYTES = 45

_KNOWN_RAW_ID_BY_NORMALIZED: dict[str, str] = {}
_RAW_ID_BY_NORMALIZED: dict[str, str] = {}
_TOKEN_STATE_BY_KEY: dict[tuple[int, str], dict[str, Any]] = {}


def partition_concurrency() -> int:
    """Return bounded worker concurrency for partitioned insurer directory scans."""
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
    """Size the verified host pool for concurrent insurer partition workers."""
    has_registered_insurer = any(is_source(directory, source_row) for source_row in source_records)
    return min(100, partition_concurrency() + 8) if has_registered_insurer else 1


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Recognize continuation or scoped partition URLs eligible for proxy rotation on HTTP 403."""
    if directory._has_fhir_continuation_query(url):
        return True
    query_names = {name.lower() for name, _value in parse_qsl(urlsplit(url).query, keep_blank_values=True)}
    return bool(query_names & {"network", "type", "_include"})


def normalize_id(raw_id: str) -> str:
    """Convert non-conforming upstream IDs deterministically into valid HL7 FHIR R4 IDs."""
    if _FHIR_ID_RE.fullmatch(raw_id) and not raw_id.startswith((_ENCODED_ID_PREFIX, _HASHED_ID_PREFIX)):
        return raw_id
    raw_bytes = raw_id.encode("utf-8")
    if len(raw_bytes) <= _MAX_REVERSIBLE_ID_BYTES:
        encoded = base64.urlsafe_b64encode(raw_bytes).decode("ascii").rstrip("=").replace("_", ".")
        return f"{_ENCODED_ID_PREFIX}{encoded}"
    digest = hashlib.sha256(raw_bytes).hexdigest()[:12]
    cleaned = _INVALID_ID_CHARS_RE.sub("-", raw_id).strip("-")
    prefix = cleaned[:47].rstrip("-")
    normalized = f"{_HASHED_ID_PREFIX}{prefix}-{digest}" if prefix else f"{_HASHED_ID_PREFIX}{digest}"
    if len(_RAW_ID_BY_NORMALIZED) < _MAX_RAW_ID_CACHE:
        _RAW_ID_BY_NORMALIZED[normalized] = raw_id
    return normalized


def _decode_reversible_id(normalized_id: str) -> str | None:
    encoded = normalized_id[len(_ENCODED_ID_PREFIX) :].replace(".", "_")
    if not encoded:
        return None
    padded = encoded + ("=" * ((4 - len(encoded) % 4) % 4))
    try:
        decoded = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
    except ValueError, UnicodeDecodeError:
        return None
    return decoded if normalize_id(decoded) == normalized_id else None


def resolve_raw_id_for_fetch(normalized_id: str) -> str | None:
    """Recover the exact upstream ID for direct GET repair, or None if an alias cannot be reversed."""
    known = _KNOWN_RAW_ID_BY_NORMALIZED.get(normalized_id) or _RAW_ID_BY_NORMALIZED.get(normalized_id)
    if known is not None:
        return known
    if normalized_id.startswith(_ENCODED_ID_PREFIX):
        return _decode_reversible_id(normalized_id)
    if normalized_id.startswith(_HASHED_ID_PREFIX):
        return None
    return normalized_id


def raw_id_for_fetch(normalized_id: str) -> str:
    """Recover the upstream ID required for direct GET reference repair."""
    resolved = resolve_raw_id_for_fetch(normalized_id)
    if resolved is None:
        raise ValueError("unrecoverable_subject_token_raw_id")
    return resolved


for _registered_insurer in INSURER_DIRECTORIES:
    _insurer_raw = _registered_insurer.insurer_raw_id
    _KNOWN_RAW_ID_BY_NORMALIZED[normalize_id(_insurer_raw)] = _insurer_raw


def normalize_reference(raw_reference: Any, local_host: str | None = None) -> Any:
    """Normalize relative or absolute FHIR ResourceType/<id> references to standard IDs."""
    if not isinstance(raw_reference, str):
        return raw_reference
    stripped = raw_reference.strip()
    if not stripped:
        return raw_reference
    parsed_reference = urlsplit(stripped)
    if parsed_reference.netloc and local_host is not None and parsed_reference.netloc.lower() != local_host.lower():
        return raw_reference  # another server's resource: keep it absolute so it is never matched as local
    parsed_path = parsed_reference.path
    raw_segments = [segment for segment in parsed_path.split("/") if segment]
    for index in range(len(raw_segments) - 1):
        resource_type = unquote(raw_segments[index])
        if resource_type not in _REFERENCE_RESOURCE_TYPES:
            continue
        raw_target_id = unquote(raw_segments[index + 1])
        if not raw_target_id:
            continue
        normalized_target_id = normalize_id(raw_target_id)
        trailing_segments = raw_segments[index + 2 :]
        history_suffix = ""
        if len(trailing_segments) == 2 and unquote(trailing_segments[0]) == "_history" and trailing_segments[1]:
            history_suffix = f"/_history/{trailing_segments[1]}"
        rebuilt = f"{resource_type}/{normalized_target_id}{history_suffix}"
        if normalized_target_id == raw_target_id and stripped == rebuilt:
            return raw_reference
        return rebuilt
    return raw_reference


def _normalize_ref_dict(ref_value: Any, local_host: str | None = None) -> Any:
    if not isinstance(ref_value, dict):
        return ref_value
    raw_ref = ref_value.get("reference")
    normalized_ref = normalize_reference(raw_ref, local_host)
    if normalized_ref == raw_ref:
        return ref_value
    return {**ref_value, "reference": normalized_ref}


def _normalize_ref_list(ref_values: Any, local_host: str | None = None) -> Any:
    if not isinstance(ref_values, list):
        return ref_values
    has_changes = False
    normalized_entries = []
    for entry in ref_values:
        updated = _normalize_ref_dict(entry, local_host)
        if updated is not entry:
            has_changes = True
        normalized_entries.append(updated)
    return normalized_entries if has_changes else ref_values


def _normalize_extensions(extensions: Any, local_host: str | None = None) -> Any:
    if not isinstance(extensions, list):
        return extensions
    has_changes = False
    normalized_entries = []
    for entry in extensions:
        if not isinstance(entry, dict):
            normalized_entries.append(entry)
            continue
        updated_by_field = entry
        if "valueReference" in entry:
            updated_ref = _normalize_ref_dict(entry["valueReference"], local_host)
            if updated_ref is not entry["valueReference"]:
                updated_by_field = {**updated_by_field, "valueReference": updated_ref}
        if "extension" in entry:
            updated_nested = _normalize_extensions(entry["extension"], local_host)
            if updated_nested is not entry["extension"]:
                updated_by_field = {**updated_by_field, "extension": updated_nested}
        if updated_by_field is not entry:
            has_changes = True
        normalized_entries.append(updated_by_field)
    return normalized_entries if has_changes else extensions


def _normalize_address_dict(address: Any) -> Any:
    """Strip serialized Address(...) debug suffixes from address.text."""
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
    normalized_entries = []
    for entry in address_value:
        updated = _normalize_address_dict(entry)
        if updated is not entry:
            has_changes = True
        normalized_entries.append(updated)
    return normalized_entries if has_changes else address_value


def _coordinate_float(raw_value: Any) -> float | None:
    if isinstance(raw_value, bool) or raw_value is None:
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if parsed == parsed else None


def _normalize_location_position(position: Any) -> Any:
    """Correct swapped US (longitude, latitude) pairs emitted in Location.position."""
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


def _normalize_plan_backbones(items: Any, local_host: str) -> Any:
    """Normalize network and coverage-area links nested in InsurancePlan.plan and InsurancePlan.coverage."""
    if not isinstance(items, list):
        return items
    normalized_items = []
    for item in items:
        updated_item = item
        for field_name in ("network", "coverageArea"):
            if isinstance(item, dict) and field_name in item:
                updated_item = _apply_normalized_field(
                    item, updated_item, field_name, _normalize_ref_list(item[field_name], local_host)
                )
        normalized_items.append(updated_item)
    return items if all(new is old for new, old in zip(normalized_items, items)) else normalized_items


def normalize_resource(source_id: str, resource: dict[str, Any]) -> dict[str, Any]:
    """Normalize non-FHIR IDs, swapped US coordinates, and debug address text."""
    insurer = insurer_for_source_id(source_id)
    if insurer is None or not isinstance(resource, dict):
        return resource
    local_host = urlsplit(insurer.api_base).netloc
    normalized_by_field = resource
    raw_id = resource.get("id")
    if isinstance(raw_id, str) and raw_id:
        norm_id = normalize_id(raw_id)
        if norm_id != raw_id:
            normalized_by_field = {**normalized_by_field, "id": norm_id}
    for field_name in _SINGLE_REF_FIELDS:
        if field_name in resource:
            normalized_by_field = _apply_normalized_field(
                resource, normalized_by_field, field_name, _normalize_ref_dict(resource[field_name], local_host)
            )
    for field_name in _LIST_REF_FIELDS:
        if field_name in resource:
            normalized_by_field = _apply_normalized_field(
                resource, normalized_by_field, field_name, _normalize_ref_list(resource[field_name], local_host)
            )
    if resource.get("resourceType") == "InsurancePlan":
        for field_name in ("plan", "coverage"):
            if field_name in resource:
                normalized_by_field = _apply_normalized_field(
                    resource,
                    normalized_by_field,
                    field_name,
                    _normalize_plan_backbones(resource[field_name], local_host),
                )
    if "extension" in resource:
        normalized_by_field = _apply_normalized_field(
            resource, normalized_by_field, "extension", _normalize_extensions(resource["extension"], local_host)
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
    """Align fullUrl trailing IDs with normalized resource IDs."""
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
    """Normalize both resource payload and fullUrl for registered insurer directories."""
    if insurer_for_source_id(source_id) is None or not isinstance(resource, dict):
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
    """Validate and rewrite root-relative /v1/fhir next links onto the insurer's canonical base."""
    insurer = insurer_for_api_base(api_base)
    if insurer is None:
        raise ValueError("untrusted_subject_token_api_base")
    candidate = next_link.strip()
    if not candidate or "\\" in candidate or any(ord(character) < 33 for character in candidate):
        raise ValueError("untrusted_subject_token_pagination_link")
    parsed = urlsplit(candidate)
    if parsed.fragment or parsed.username is not None or parsed.password is not None:
        raise ValueError("untrusted_subject_token_pagination_link")
    if parsed.scheme or parsed.netloc:
        if parsed.scheme.lower() != "https" or (parsed.hostname or "").lower() not in insurer.allowed_next_hosts:
            raise ValueError("untrusted_subject_token_pagination_link")
        if parsed.port not in {None, 443}:
            raise ValueError("untrusted_subject_token_pagination_link")
    if any(segment in {".", ".."} for segment in parsed.path.split("/")):
        raise ValueError("untrusted_subject_token_pagination_link")
    expected_collection = _collection_from_url(current_url)
    next_collection = _collection_from_url(parsed.path)
    if not expected_collection or next_collection != expected_collection or not parsed.query:
        raise ValueError("untrusted_subject_token_pagination_link")
    return f"{insurer.api_base}/{next_collection}?{parsed.query}"


def build_network_list_url(insurer: InsurerDirectoryEndpoint, page_count: int = PAGE_COUNT) -> str:
    """Build the Plan-Net network discovery URL for one insurer directory."""
    return f"{insurer.api_base}/Organization?type=ntwk&_count={page_count}"


def build_payer_list_url(insurer: InsurerDirectoryEndpoint, page_count: int = PAGE_COUNT) -> str:
    """Build the Plan-Net payer organization discovery URL for one insurer directory."""
    return f"{insurer.api_base}/Organization?type=payer&_count={page_count}"


def build_direct_read_url(insurer: InsurerDirectoryEndpoint, resource_type: str, raw_or_normalized_id: str) -> str:
    """Build a direct FHIR instance GET URL using the raw upstream ID."""
    raw_id = raw_id_for_fetch(raw_or_normalized_id)
    return f"{insurer.api_base}/{resource_type}/{quote(raw_id, safe='')}"


def build_partition_url(
    insurer: InsurerDirectoryEndpoint,
    resource_type: str,
    *,
    offset: int = 0,
    page_count: int = PAGE_COUNT,
    include_related: bool = True,
) -> str:
    """Build a deterministic search URL preserving required query parameters."""
    if resource_type not in PARTITIONED_RESOURCES:
        raise ValueError("untrusted_subject_token_resource_type")
    parts = [f"_count={page_count}"]
    if offset > 0:
        parts.append(f"_getpagesoffset={offset}")
    if include_related:
        for include_param in INCLUDE_PARAMS_BY_RESOURCE.get(resource_type, ()):
            parts.append(f"_include={quote(include_param, safe=':')}")
    return f"{insurer.api_base}/{resource_type}?" + "&".join(parts)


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
        decoded_by_field = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except Exception:
        return None
    raw_exp = decoded_by_field.get("exp") if isinstance(decoded_by_field, dict) else None
    return float(raw_exp) if isinstance(raw_exp, (int, float)) else None


def _token_state(insurer: InsurerDirectoryEndpoint) -> dict[str, Any]:
    cache_key = (id(asyncio.get_running_loop()), insurer.api_base)
    state_by_field = _TOKEN_STATE_BY_KEY.get(cache_key)
    if state_by_field is None:
        if len(_TOKEN_STATE_BY_KEY) >= _MAX_TOKEN_CACHE_ENTRIES:
            _TOKEN_STATE_BY_KEY.pop(next(iter(_TOKEN_STATE_BY_KEY)), None)
        state_by_field = {"lock": asyncio.Lock(), "token": None, "refresh_at": 0.0}
        _TOKEN_STATE_BY_KEY[cache_key] = state_by_field
    return state_by_field


def clear_token_cache() -> None:
    """Clear cached per-insurer public Subject-Tokens (used after runs and in tests)."""
    _TOKEN_STATE_BY_KEY.clear()


def _select_http_session(directory: Any) -> Any:
    pinned_session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    if pinned_session is not None and not pinned_session.closed:
        return pinned_session
    active_session = directory._SOURCE_HTTP_SESSION.get()
    if active_session is not None and not active_session.closed:
        return active_session
    return None


class _ProxyTokenConnectError(RuntimeError):
    """Internal signal that a proxied token mint failed due to a proxy connection error."""


async def _request_public_token(
    directory: Any,
    insurer: InsurerDirectoryEndpoint,
    timeout: float,
    *,
    session: Any = None,
    proxy_options: dict[str, Any] | None = None,
) -> tuple[str | None, float]:
    """Mint one anonymous public Subject-Token via the insurer's public login service."""
    active_session = session if session is not None and not session.closed else _select_http_session(directory)
    owner = (
        contextlib.nullcontext(active_session)
        if active_session is not None
        else directory._source_http_client_session(require_verified_tls=True)
    )
    req_timeout = directory.aiohttp.ClientTimeout(total=min(_TOKEN_REQUEST_TIMEOUT_SECONDS, max(5.0, float(timeout))))
    headers_by_name = {"Content-Type": "application/json", "Accept": "application/json"}
    post_kwargs_by_name: dict[str, Any] = {
        "data": insurer.token_payload_bytes,
        "headers": headers_by_name,
        "timeout": req_timeout,
        "allow_redirects": False,
    }
    if proxy_options:
        post_kwargs_by_name.update(proxy_options)
    try:
        async with owner as client:
            async with client.post(insurer.token_url, **post_kwargs_by_name) as response:
                if not 200 <= response.status < 300:
                    return None, 0.0
                token = (response.headers.get("Subject-Token") or response.headers.get("subject-token") or "").strip()
    except Exception as exc:
        if proxy_options and type(exc).__name__ == "ClientProxyConnectionError":
            raise _ProxyTokenConnectError() from None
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
    insurer: InsurerDirectoryEndpoint,
    *,
    timeout: float = _TOKEN_REQUEST_TIMEOUT_SECONDS,
    rejected_token: str | None = None,
    session: Any = None,
    proxy_options: dict[str, Any] | None = None,
) -> str | None:
    """Return a cached or freshly minted insurer Subject-Token without concurrent stampedes."""
    state_by_field = _token_state(insurer)
    now_mono = time.monotonic()
    cached = state_by_field["token"]
    if cached and cached != rejected_token and now_mono < state_by_field["refresh_at"]:
        return cached
    async with state_by_field["lock"]:
        now_mono = time.monotonic()
        cached = state_by_field["token"]
        if cached and cached != rejected_token and now_mono < state_by_field["refresh_at"]:
            return cached
        if rejected_token and state_by_field["token"] == rejected_token:
            state_by_field["token"] = None
            state_by_field["refresh_at"] = 0.0
        token, refresh_at = await _request_public_token(
            directory, insurer, timeout, session=session, proxy_options=proxy_options
        )
        if not token:
            return None
        state_by_field["token"] = token
        state_by_field["refresh_at"] = refresh_at
        return token


async def _send_get_json(
    directory: Any,
    url: str,
    *,
    timeout: int,
    token: str,
    transport_by_name: dict[str, Any] | None = None,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    transport_options_by_name = transport_by_name or {}
    headers_by_name = {
        **(transport_options_by_name.get("extra_headers") or {}),
        "Accept": "application/fhir+json, application/json",
        "Subject-Token": token,
    }
    session = transport_options_by_name.get("session")
    active_session = session if session is not None and not session.closed else _select_http_session(directory)
    if active_session is not None:
        session_kwargs_by_name: dict[str, Any] = {
            "timeout": timeout,
            "allow_redirects": False,
            "extra_headers": headers_by_name,
            "allow_gzip": True,
        }
        if transport_options_by_name.get("preserve_url_bytes"):
            session_kwargs_by_name["preserve_url_bytes"] = True
        if transport_options_by_name.get("proxy_options") is not None:
            session_kwargs_by_name["proxy_options"] = transport_options_by_name["proxy_options"]
        return await directory._fetch_json_with_source_session(active_session, url, **session_kwargs_by_name)
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        extra_headers=headers_by_name,
        allow_gzip=True,
    )


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
    session: Any = None,
    proxy_options: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
    preserve_url_bytes: bool = False,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped insurer FHIR JSON using an anonymous public Subject-Token."""
    insurer = insurer_for_source(directory, source_record)
    if insurer is None:
        return None, None, "subject_token_insurer_unknown", 0
    transport_by_name = {
        "session": session,
        "proxy_options": proxy_options,
        "extra_headers": extra_headers,
        "preserve_url_bytes": preserve_url_bytes,
    }
    try:
        token = await acquire_public_token(
            directory, insurer, timeout=timeout, session=session, proxy_options=proxy_options
        )
    except _ProxyTokenConnectError:
        return None, None, "ClientProxyConnectionError", 0
    if not token:
        return None, None, "subject_token_unavailable", 0
    status, body, error, elapsed_ms = await _send_get_json(
        directory, url, timeout=timeout, token=token, transport_by_name=transport_by_name
    )
    if status != 401 or error is not None:
        return status, body, error, elapsed_ms
    try:
        refreshed = await acquire_public_token(
            directory, insurer, timeout=timeout, rejected_token=token, session=session, proxy_options=proxy_options
        )
    except _ProxyTokenConnectError:
        return None, None, "ClientProxyConnectionError", elapsed_ms
    if not refreshed:
        return status, body, error, elapsed_ms
    retry_status, retry_body, retry_error, retry_ms = await _send_get_json(
        directory, url, timeout=timeout, token=refreshed, transport_by_name=transport_by_name
    )
    return retry_status, retry_body, retry_error, elapsed_ms + retry_ms


async def _fetch_single_repair_node(
    directory: Any,
    insurer: InsurerDirectoryEndpoint,
    source_record: dict[str, Any],
    resource_type: str,
    normalized_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[str, tuple[type, dict[str, Any]] | None]:
    """Read one missing referenced node by direct GET with bounded transient retry."""
    from process import provider_directory_source_proxy as source_proxy

    raw_id = resolve_raw_id_for_fetch(normalized_id)
    if raw_id is None:
        return "failed", None
    url = f"{insurer.api_base}/{resource_type}/{quote(raw_id, safe='')}"
    cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(f"repair:{resource_type}:{normalized_id}")
    try:
        for attempt in range(len(REPAIR_RETRY_DELAYS) + 1):
            status, resource_body, error, _elapsed = await directory._fetch_source_json(
                source_record, url, timeout=max(timeout, REQUEST_TIMEOUT_SECONDS)
            )
            if (
                status == 200
                and not error
                and isinstance(resource_body, dict)
                and resource_body.get("resourceType") == resource_type
            ):
                parsed = directory.parse_fhir_resource(
                    source_record["source_id"],
                    resource_body,
                    resource_url=url,
                    acquisition=directory._rest_bundle_acquisition({"resource": resource_body}, url, source_record),
                    run_id=run_id,
                    normalize_location_contacts=False,
                )
                if parsed is not None and parsed[1].get("resource_id") == normalized_id:
                    return "found", parsed
                return "failed", None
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
    """Run one concurrent direct-GET reference repair pass, cancelling siblings on failure."""
    insurer = insurer_for_source(directory, source_record)
    assert insurer is not None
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
                directory, insurer, source_record, resource_type, normalized_id, timeout=timeout, run_id=run_id
            )
        async with flush_lock:
            counts_by_type[resource_type][outcome] += 1
            if outcome == "found" and parsed is not None:
                model, parsed_row = parsed
                pending_by_model.setdefault(model, []).append(parsed_row)
                await _flush_pending(is_forced=False)
            elif outcome == "failed":
                failed_keys.append(key)

    key_iter = iter(missing_keys)

    async def _worker() -> None:
        while (key := next(key_iter, None)) is not None:
            await _read_one(key)

    tasks = [asyncio.create_task(_worker()) for _ in range(min(REPAIR_CONCURRENCY, len(missing_keys)))]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    async with flush_lock:
        await _flush_pending(is_forced=True)
    return failed_keys


async def _repair_missing_references(
    directory: Any,
    insurer: InsurerDirectoryEndpoint,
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
    fields_by_source = uhc_scan.reference_fields(
        directory, set(insurer.resources), insurer.crawled_resources, target_types
    )
    fields_by_source |= NODE_REFERENCE_FIELDS
    counts_by_type: dict[str, Counter[str]] = {resource_type: Counter() for resource_type in target_types}
    attempted_keys: set[tuple[str, str]] = set()
    semaphore = asyncio.Semaphore(REPAIR_CONCURRENCY)

    from process.provider_directory_stage2_progress import emit_closure_round_fetch, emit_closure_round_start

    source_label = f"Insurer {insurer.entry_id}"
    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_closure_round_start(_LOGGER, source_label, dataset_id, repair_round + 1)
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key not in attempted_keys]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return {rt: dict(counter) for rt, counter in counts_by_type.items()}, missing_keys
        attempted_keys.update(missing_keys)
        await emit_closure_round_fetch(_LOGGER, source_label, repair_round + 1, len(missing_keys), len(attempted_keys))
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


def _record_closure_diagnostics(
    insurer: InsurerDirectoryEndpoint,
    crawled_diagnostics: list[dict[str, Any] | None],
    stored_by_type: dict[str, int],
    repair_counts: dict[str, dict[str, int]],
    unresolved_keys: list[tuple[str, str]],
) -> None:
    confirmed_not_found = sum(counts.get("not_found", 0) for counts in repair_counts.values())
    _LOGGER.info(
        "Insurer %s reference closure finished: stored=%s repair=%s not_found=%s unresolved=%s",
        insurer.entry_id,
        stored_by_type,
        repair_counts,
        confirmed_not_found,
        len(unresolved_keys),
    )
    for resource_type, diagnostic in zip(insurer.crawled_resources, crawled_diagnostics, strict=True):
        assert diagnostic is not None
        diagnostic["subject_token_acquisition"] = {
            "insurer": insurer.entry_id,
            "rows_stored": stored_by_type[resource_type],
            "node_rows_stored": {node_type: stored_by_type[node_type] for node_type in NODE_RESOURCES},
            "reference_repair": repair_counts,
            "confirmed_not_found": confirmed_not_found,
            "unresolved_references": len(unresolved_keys),
        }
        if unresolved_keys:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR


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
    """Verify referential closure across an insurer's collections and repair missing nodes."""
    from process import provider_directory_subject_token_partition as subject_token_partition
    from process import provider_directory_uhc_scan as uhc_scan

    insurer = insurer_for_source(directory, source_record)
    if insurer is None:
        return
    crawled_diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in insurer.crawled_resources]
    if not all(diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in crawled_diagnostics):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required():
        for diagnostic in crawled_diagnostics:
            assert diagnostic is not None
            diagnostic["error"] = REFERENCE_REPAIR_ERROR
        return
    repair_counts, unresolved_keys = await _repair_missing_references(
        directory, insurer, source_record, persist, dataset_id, timeout=timeout, run_id=run_id
    )
    stored_by_type = (
        await uhc_scan.stored_resource_counts(directory, dataset_id, insurer.resources)
        if _stored_count is _DEFAULT_STORED_COUNT
        else {rt: await _stored_count(directory, dataset_id, rt) for rt in insurer.resources}
    )
    checkpoint_ctx = source_record.get("_pagination_checkpoint_context")
    root_run_id = getattr(checkpoint_ctx, "acquisition_root_run_id", None) or run_id
    subject_token_partition.release_runtime(source_record["source_id"], root_run_id)
    count_by_type.update({rt: stored_by_type[rt] for rt in (*NODE_RESOURCES, "Organization") if rt in stored_by_type})
    _record_closure_diagnostics(insurer, crawled_diagnostics, stored_by_type, repair_counts, unresolved_keys)


def _is_valid_partition_entry(part: Any, seen_ids: set[str]) -> bool:
    return bool(
        isinstance(part, dict)
        and isinstance(part.get("id"), str)
        and part["id"]
        and part["id"] not in seen_ids
        and part.get("s") in {"a", "c"}
        and type(part.get("st")) is int
        and part["st"] >= 0
        and (part.get("en") is None or (type(part.get("en")) is int and part["en"] > part["st"]))
        and type(part.get("o")) is int
        and part["o"] >= part["st"]
        and type(part.get("p")) is int
        and part["p"] >= 0
        and type(part.get("r")) is int
        and part["r"] >= 0
    )


def validate_partition_plan(plan: Any, resource_type: str, page_count_cap: int) -> dict[str, Any]:
    """Validate a persisted partition checkpoint plan before resuming."""
    if (
        not isinstance(plan, dict)
        or plan.get("version") != 1
        or plan.get("resource_type") != resource_type
        or type(plan.get("page_count")) is not int
        or not 1 <= plan["page_count"] <= page_count_cap
        or not isinstance(plan.get("partitions"), list)
    ):
        raise ValueError("subject_token_partition_plan_invalid")
    observed_total = plan.get("observed_total")
    if observed_total is not None and (type(observed_total) is not int or observed_total <= 0):
        raise ValueError("subject_token_partition_plan_invalid")
    verified_end = plan.get("verified_end")
    if verified_end is not None and not (
        isinstance(verified_end, dict)
        and type(verified_end.get("offset")) is int
        and type(verified_end.get("total")) is int
        and 0 < verified_end["offset"] < verified_end["total"]
    ):
        raise ValueError("subject_token_partition_plan_invalid")
    skipped_rows = plan.get("skipped_rows")
    if skipped_rows is not None and not (
        isinstance(skipped_rows, list)
        and all(type(offset) is int and offset >= 0 for offset in skipped_rows)
        and skipped_rows == sorted(set(skipped_rows))
    ):
        raise ValueError("subject_token_partition_plan_invalid")
    if not plan["partitions"]:
        if plan.get("is_empty") is True:
            return plan
        raise ValueError("subject_token_partition_plan_invalid")
    seen_ids: set[str] = set()
    for part in plan["partitions"]:
        if not _is_valid_partition_entry(part, seen_ids):
            raise ValueError("subject_token_partition_plan_invalid")
        seen_ids.add(part["id"])
    return plan


def build_offset_partitions(
    *,
    prefix: str,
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
        partitions.append(
            {
                "id": f"{prefix}:w{index}",
                "s": "a",
                "st": start,
                "en": None if is_tail else end,
                "o": start,
                "p": 0,
                "r": 0,
            }
        )
        start = end
        index += 1
    return partitions
