# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Centene Corporation public Plan-Net FHIR R4 Provider Directory helpers."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import logging
import os
import re
from collections import Counter
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

from process.provider_directory_fhir_response import is_access_denied_outcome
from process.provider_directory_projection_fhir_values import is_valid_npi

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "centene"
ORG_NAME = "Centene Corporation"
SOURCE_ID = "pdfhir_6a3912edf33e274c5fbbff7a"
ENDPOINT_ID = "66141abae70df77e4004f1af1d71f6253e9d10ec862f70f3524be09a69d0aadd"
API_BASE = "https://iopc-pd.api.centene.com/iopc/pd/fhir/providerdirectory"
CATALOG_URL = "https://partners.centene.com/apis"
DOC_URL = (
    "https://external-api.my.centene.com/partner-portal/files?"
    "url=ProviderDirectory/ProviderDirectory.json&name=Provider%20Directory"
)

RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
# Scan edge collections before node collections so chronological node scans capture
# every live node referenced while edge scans ran, avoiding mid-scan misses.
FETCH_ORDER = (
    "InsurancePlan",
    "PractitionerRole",
    "OrganizationAffiliation",
    "Organization",
    "Practitioner",
    "Location",
)
EXPECTED_NONEMPTY_RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

PAGE_COUNT = 200
LEAF_SPLIT_THRESHOLD = 150
REQUEST_TIMEOUT_SECONDS = 60
WIDE_WINDOW_TIMEOUT_SECONDS = 15
WIDE_SPLIT_MIN_SPAN_MS = 60_000
QUARTER_SPLIT_MIN_SPAN_MS = 3_600_000
START_EPOCH_ISO = "2026-01-01T00:00:00.000Z"
START_EPOCH_MS = 1_767_225_600_000

CONCURRENCY_ENV = "HLTHPRT_CENTENE_CONCURRENCY"
DEFAULT_CONCURRENCY = 4
MAX_CONCURRENCY = 6
RESOURCE_SCAN_CONCURRENCY = 1
PARTITION_PLAN_KEY = "centene_time_bisect_plan"

USER_AGENT = "HealthPorta-FHIR-Directory/1.0"
US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
NON_NPI_IDENTIFIER_SYSTEM = f"{API_BASE}/quarantined-provider-identifier"

REPAIR_CONCURRENCY = 3
REPAIR_ROUNDS = 3
REPAIR_RETRY_DELAYS = (2.0, 5.0, 15.0, 30.0)
REPAIR_MAX_BLEED_RETRIES = 6
REPAIR_FLUSH_ROWS = 500
REPAIR_BULK_ORPHAN_DIRECT_GET_CAP = 5_000
REFERENCE_REPAIR_ERROR = "centene_reference_repair_incomplete"

MANDATORY_REFERENCE_FIELDS: dict[str, dict[str, tuple[str, ...]]] = {
    "InsurancePlan": {
        "Organization": ("network_refs", "owned_by_ref", "administered_by_ref"),
    },
    "Organization": {
        "Organization": ("part_of_ref",),
    },
    "OrganizationAffiliation": {
        "Organization": ("network_refs",),
    },
    "PractitionerRole": {
        "Organization": ("network_refs",),
        "Practitioner": ("practitioner_ref",),
    },
}

SUPPLEMENTAL_REFERENCE_FIELDS: dict[str, dict[str, tuple[str, ...]]] = {
    "InsurancePlan": {
        "Location": ("coverage_area_refs",),
    },
    "Location": {
        "Organization": ("managing_organization_ref",),
    },
    "OrganizationAffiliation": {
        "Organization": ("organization_ref", "participating_organization_ref"),
        "Location": ("location_refs",),
    },
    "PractitionerRole": {
        "Organization": ("organization_ref",),
        "Location": ("location_refs",),
    },
}

_US_STATE_CODES = (
    "AL",
    "AK",
    "AZ",
    "AR",
    "CA",
    "CO",
    "CT",
    "DE",
    "DC",
    "FL",
    "GA",
    "HI",
    "ID",
    "IL",
    "IN",
    "IA",
    "KS",
    "KY",
    "LA",
    "ME",
    "MD",
    "MA",
    "MI",
    "MN",
    "MS",
    "MO",
    "MT",
    "NE",
    "NV",
    "NH",
    "NJ",
    "NM",
    "NY",
    "NC",
    "ND",
    "OH",
    "OK",
    "OR",
    "PA",
    "RI",
    "SC",
    "SD",
    "TN",
    "TX",
    "UT",
    "VT",
    "VA",
    "WA",
    "WV",
    "WI",
    "WY",
    "PR",
    "VI",
    "GU",
    "AS",
    "MP",
)
_ALPHANUMERIC_PREFIXES = tuple("abcdefghijklmnopqrstuvwxyz0123456789")
_SECONDARY_PUNCTUATION_CHARS = ("'", "-", " ", ".")
_ORG_TYPE_CODES = ("ntwk", "prov", "pay", "bus", "prvgrp", "fac", "payer", "3", "4", "5", "6")

_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_R4_ID_RE = re.compile(r"[A-Za-z0-9.-]{1,64}")
_NON_R4_ID_CHARS_RE = re.compile(r"[^A-Za-z0-9.-]+")
_PARSED_API_BASE = urlsplit(API_BASE)
_API_BASE_PATH = _PARSED_API_BASE.path.rstrip("/")
_UTC_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
_FILTER_QUERY_NAMES = frozenset(
    {
        "_id",
        "_lastupdated",
        "_next",
        "_page",
        "address-postalcode",
        "address-state",
        "family",
        "family:exact",
        "name",
        "name:exact",
        "network",
        "type",
    }
)
_PAGINATION_QUERY_NAMES = frozenset({"_next", "_page", "_count", "_getpages", "_getpagesoffset", "_bundletype"})


def seed_override(
    directory: Any,
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any]:
    """Build the carrier-level Centene seed override metadata without growing provider_directory_fhir.py."""
    supported_resources = list(RESOURCES)
    return {
        "api_base": API_BASE,
        "canonical_api_base": API_BASE,
        "plan_name": None,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": directory._source_override_endpoint_fields(API_BASE),
        "metadata": {
            "provider_directory_override": "centene_iopc_pd_providerdirectory",
            "provider_directory_override_reason": (
                "Centene's partner portal catalog publishes the concrete public FHIR Provider Directory "
                "production host and path; seed rows can point at the portal API catalog page instead."
            ),
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": API_BASE,
            "provider_directory_confirmed_metadata_url": f"{API_BASE}/metadata",
            "provider_directory_confirmed_catalog_url": directory.CENTENE_PARTNER_PORTAL_APIS_URL,
            "provider_directory_confirmed_doc_url": directory.CENTENE_PROVIDER_DIRECTORY_DOC_URL,
            "provider_directory_replaces_stale_generic_api_bases": [directory.CENTENE_STALE_GENERIC_BASE],
            "provider_directory_special_case_california_base": directory.CENTENE_PROVIDER_DIRECTORY_CALIFORNIA_BASE,
            "provider_directory_supported_resources": supported_resources,
            "provider_directory_fully_enumerable_resources": supported_resources,
            "provider_directory_expected_nonempty_resources": list(EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_resource_fetch_order": list(FETCH_ORDER),
            "provider_directory_resource_page_count_caps": dict.fromkeys(RESOURCES, PAGE_COUNT),
            "provider_directory_resource_scan_concurrency": RESOURCE_SCAN_CONCURRENCY,
            "provider_directory_probe_resource": "Organization",
            "provider_directory_coverage_mode": "carrier_directory",
            "provider_directory_directory_scope": "carrier",
            "provider_directory_plan_provenance_neutralized": True,
            "provider_directory_acquisition_enabled": True,
        },
    }


def is_valid_id(candidate: Any) -> bool:
    """Accept native FHIR logical IDs that are safe as URL path segments."""
    return isinstance(candidate, str) and candidate not in {".", ".."} and _FHIR_ID_RE.fullmatch(candidate) is not None


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Centene public FHIR provider directory base."""
    canonical = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return canonical == API_BASE


def request_headers() -> dict[str, str]:
    """Return nonsecret headers accepted by Centene's CloudFront edge."""
    return {
        "Accept": "application/fhir+json",
        "User-Agent": USER_AGENT,
    }


def partition_concurrency() -> int:
    """Return bounded worker concurrency tuned to Centene's backend concurrency limit."""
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
    """Size the verified HTTP connector pool when Centene is active."""
    if not any(is_source(directory, entry) for entry in source_records):
        return 0
    return max(partition_concurrency() * 2, 8)


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Recognize parameterized search, cursor, or direct-read URLs on Centene."""
    if directory._has_fhir_continuation_query(url):
        return True
    parsed = urlsplit(url)
    query_names = {name.lower() for name, _value in parse_qsl(parsed.query, keep_blank_values=True)}
    if query_names & _FILTER_QUERY_NAMES:
        return True
    rel_parts = [part for part in parsed.path.removeprefix(_API_BASE_PATH).strip("/").split("/") if part]
    return len(rel_parts) == 2 and rel_parts[0] in RESOURCES and is_valid_id(rel_parts[1])


def is_confirmed_not_found(status_code: int | None, response_body: Any) -> bool:
    """Recognize genuine upstream 404/410 OperationOutcome absence while rejecting unread or access-denied bodies."""
    if status_code not in {404, 410}:
        return False
    if not isinstance(response_body, dict) or response_body.get("resourceType") != "OperationOutcome":
        return False
    return not is_access_denied_outcome(response_body)


def format_utc_ms(epoch_ms: int) -> str:
    """Format an integer UTC millisecond timestamp in FHIR ISO-8601 form."""
    dt = _UTC_EPOCH + datetime.timedelta(milliseconds=int(epoch_ms))
    return f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}.{dt.microsecond // 1000:03d}Z"


def parse_last_updated_ms(raw_value: Any) -> int | None:
    """Parse a FHIR instant string to exact UTC integer milliseconds."""
    if not isinstance(raw_value, str):
        return None
    text = raw_value.strip()
    if not text:
        return None
    if text.endswith(("Z", "z")):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    delta = parsed.astimezone(datetime.UTC) - _UTC_EPOCH
    return int(delta // datetime.timedelta(milliseconds=1))


def build_direct_read_url(resource_type: str, resource_id: str) -> str:
    """Build an exact same-origin FHIR read URL for one logical ID."""
    return f"{API_BASE}/{resource_type}/{resource_id}"


def build_window_url(
    resource_type: str,
    start_ms: int,
    end_ms: int,
    *,
    extra_params: tuple[tuple[str, str], ...] = (),
) -> str:
    """Build a half-open [_lastUpdated=ge..., _lastUpdated=lt...) collection search URL."""
    query_items: list[tuple[str, str]] = [
        ("_lastUpdated", f"ge{format_utc_ms(start_ms)}"),
        ("_lastUpdated", f"lt{format_utc_ms(end_ms)}"),
        *extra_params,
    ]
    query = urlencode(query_items, safe=":")
    return f"{API_BASE}/{resource_type}?{query}"


def instant_secondary_filters(resource_type: str) -> list[tuple[str, tuple[tuple[str, str], ...]]]:
    """Return secondary search filters for rare 1ms bulk-load bursts."""
    if resource_type == "Practitioner":
        return [(f"family:{ch}", (("family", ch),)) for ch in _ALPHANUMERIC_PREFIXES]
    if resource_type == "Organization":
        filters: list[tuple[str, tuple[tuple[str, str], ...]]] = [
            (f"type:{code}", (("type", code),)) for code in _ORG_TYPE_CODES
        ]
        filters.extend((f"name:{ch}", (("name", ch),)) for ch in _ALPHANUMERIC_PREFIXES)
        return filters
    if resource_type == "Location":
        return [(f"state:{state}", (("address-state", state),)) for state in _US_STATE_CODES]
    if resource_type == "InsurancePlan":
        return [(f"name:{ch}", (("name", ch),)) for ch in _ALPHANUMERIC_PREFIXES]
    return []


def refined_secondary_filters(
    extra_params: tuple[tuple[str, str], ...],
) -> list[tuple[str, tuple[tuple[str, str], ...]]]:
    """Subdivide an overflowing 1-char family/name prefix into exact + 2-char alphanumeric/punctuation slices."""
    if len(extra_params) != 1:
        return []
    param_name, prefix = extra_params[0]
    if param_name not in {"family", "name"} or len(prefix) != 1:
        return []
    refined_filters: list[tuple[str, tuple[tuple[str, str], ...]]] = [
        (f"{param_name}:exact:{prefix}", ((f"{param_name}:exact", prefix),))
    ]
    for ch in (*_ALPHANUMERIC_PREFIXES, *_SECONDARY_PUNCTUATION_CHARS):
        refined_filters.append((f"{param_name}:{prefix}{ch}", ((param_name, f"{prefix}{ch}"),)))
    return refined_filters


def start_url(directory: Any, url: str) -> str:
    """Attach a fast supported predicate only to reachability probes (_count=1); strip _count otherwise."""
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
    count_values = [val.strip() for key, val in query_items if key.lower() == "_count"]
    is_probe_request = count_values == ["1"]
    if not is_probe_request:
        return urlunsplit((parsed.scheme, parsed.netloc, path_without_slash, "", ""))
    if resource_type == "Organization":
        predicates: list[tuple[str, str]] = [("type", "ntwk")]
    elif resource_type == "Location":
        predicates = [("address-postalcode", "77002")]
    elif resource_type == "Practitioner":
        predicates = [("family", "Smith")]
    elif resource_type == "InsurancePlan":
        predicates = [("_lastUpdated", "ge2021-01-01T00:00:00.000Z")]
    else:
        predicates = [
            ("_lastUpdated", "ge2021-01-01T00:00:00.000Z"),
            ("_lastUpdated", "lt2021-01-02T00:00:00.000Z"),
        ]
    updated_query = urlencode(predicates, safe=":")
    return urlunsplit((parsed.scheme, parsed.netloc, path_without_slash, updated_query, ""))


def _is_trusted_centene_origin(parsed: Any) -> bool:
    try:
        port = parsed.port or 443
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and parsed.hostname == _PARSED_API_BASE.hostname
        and port == (_PARSED_API_BASE.port or 443)
        and parsed.username is None
        and parsed.password is None
        and not parsed.fragment
        and "%" not in parsed.path
    )


def normalized_url_identity(url: Any) -> tuple[str, tuple[tuple[str, str], ...]] | None:
    """Canonicalize a Centene HTTPS URL into (path, sorted decoded query items)."""
    if not isinstance(url, str):
        return None
    candidate = url.strip()
    if not candidate or "\\" in candidate or any(ord(ch) < 33 for ch in candidate):
        return None
    try:
        parsed = urlsplit(candidate)
    except ValueError:
        return None
    if not _is_trusted_centene_origin(parsed):
        return None
    query_items = tuple(sorted((name, value) for name, value in parse_qsl(parsed.query, keep_blank_values=True)))
    return parsed.path.rstrip("/"), query_items


def is_matching_self_link(requested_url: str, self_link: Any) -> bool:
    """Verify Bundle.link[self] matches the exact requested Centene search URL."""
    req_identity = normalized_url_identity(requested_url)
    self_identity = normalized_url_identity(self_link)
    return req_identity is not None and self_identity == req_identity


def resolved_next_url(api_base: str, current_url: str, next_link: str) -> str | None:
    """Validate a Centene cursor link and confirm its resource path and search filters did not bleed."""
    if api_base != API_BASE or not isinstance(next_link, str):
        return None
    candidate = next_link.strip()
    if not candidate or "\\" in candidate or any(ord(ch) < 33 for ch in candidate):
        return None
    try:
        joined = urljoin(current_url, candidate)
        parsed_next = urlsplit(joined)
        parsed_curr = urlsplit(current_url)
    except ValueError:
        return None
    if not _is_trusted_centene_origin(parsed_next):
        return None
    curr_path = parsed_curr.path.rstrip("/")
    next_path = parsed_next.path.rstrip("/")
    resource_paths = {f"{_API_BASE_PATH}/{rt}" for rt in RESOURCES}
    if next_path not in resource_paths or next_path != curr_path:
        return None
    next_items = parse_qsl(parsed_next.query, keep_blank_values=True)
    curr_items = parse_qsl(parsed_curr.query, keep_blank_values=True)
    next_names = {name.lower() for name, _value in next_items}
    if "_next" not in next_names and "_page" not in next_names:
        return None
    curr_filters = sorted(
        (name.lower(), param_val) for name, param_val in curr_items if name.lower() not in _PAGINATION_QUERY_NAMES
    )
    next_filters = sorted(
        (name.lower(), param_val) for name, param_val in next_items if name.lower() not in _PAGINATION_QUERY_NAMES
    )
    if curr_filters != next_filters:
        return None
    return joined


def _extract_relation_link(bundle: dict[str, Any], relation: str) -> tuple[bool, str | None]:
    """Return (is_declared, url_or_none) for one Bundle.link relation."""
    links = bundle.get("link")
    if not isinstance(links, list):
        return False, None
    is_declared = False
    for link in links:
        if isinstance(link, dict) and link.get("relation") == relation:
            is_declared = True
            url = link.get("url")
            if isinstance(url, str) and url.strip():
                return True, url.strip()
    return is_declared, None


def extract_bundle_link(bundle: dict[str, Any], relation: str) -> str | None:
    """Extract the first non-empty Bundle link URL for one relation."""
    _is_declared, url = _extract_relation_link(bundle, relation)
    return url


@dataclass(frozen=True)
class WindowBundleInspection:
    """Structured anti-bleed inspection separating entry validity from link-interceptor bleed."""

    is_entries_valid: bool
    error: str | None
    entries: list[dict[str, Any]]
    is_self_matched: bool
    resolved_next: str | None
    is_next_bled: bool
    max_last_updated_ms: int | None
    bundle_total: int | None
    is_monotonic_asc: bool = True


def _validate_window_entries(
    directory: Any,
    resource_type: str,
    start_ms: int,
    end_ms: int,
    body: dict[str, Any],
) -> tuple[bool, str | None, list[dict[str, Any]], int | None, bool]:
    raw_entries = body.get("entry")
    if raw_entries is not None:
        if not isinstance(raw_entries, list):
            return False, "centene_invalid_bundle", [], None, False
        if any(
            not isinstance(raw_entry, dict) or not isinstance(raw_entry.get("resource"), dict)
            for raw_entry in raw_entries
        ):
            return False, "centene_bleed_resource_type_mismatch", [], None, False
    entries = directory._bundle_entries(body)
    max_lu_ms: int | None = None
    prev_lu_ms: int | None = None
    is_monotonic_asc = True
    for entry in entries:
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            return False, "centene_bleed_resource_type_mismatch", [], None, False
        rid = resource.get("id")
        if not isinstance(rid, str) or not rid:
            return False, "centene_bleed_missing_id", [], None, False
        meta = resource.get("meta")
        lu_ms = parse_last_updated_ms(meta.get("lastUpdated") if isinstance(meta, dict) else None)
        if lu_ms is None or not (start_ms <= lu_ms < end_ms):
            return False, "centene_bleed_timestamp_out_of_window", [], None, False
        if prev_lu_ms is not None and lu_ms < prev_lu_ms:
            is_monotonic_asc = False
        prev_lu_ms = lu_ms
        if max_lu_ms is None or lu_ms > max_lu_ms:
            max_lu_ms = lu_ms
    return True, None, entries, max_lu_ms, is_monotonic_asc


def inspect_window_bundle(
    directory: Any,
    requested_url: str,
    resource_type: str,
    start_ms: int,
    end_ms: int,
    body: Any,
) -> WindowBundleInspection:
    """Inspect a Centene Bundle, strictly validating entries while recording link bleed separately."""
    if not isinstance(body, dict) or body.get("resourceType") != "Bundle":
        return WindowBundleInspection(False, "centene_invalid_bundle", [], False, None, False, None, None, False)
    is_entries_valid, entry_err, entries, max_lu_ms, is_monotonic_asc = _validate_window_entries(
        directory, resource_type, start_ms, end_ms, body
    )
    if not is_entries_valid:
        return WindowBundleInspection(False, entry_err, [], False, None, False, None, None, False)
    self_link = extract_bundle_link(body, "self")
    is_self_matched = is_matching_self_link(requested_url, self_link)
    has_next_relation, next_link = _extract_relation_link(body, "next")
    resolved_next = resolved_next_url(API_BASE, requested_url, next_link) if next_link else None
    is_next_bled = has_next_relation and resolved_next is None
    raw_total = body.get("total")
    bundle_total = raw_total if type(raw_total) is int and raw_total >= 0 else None
    return WindowBundleInspection(
        is_entries_valid=True,
        error=None,
        entries=entries,
        is_self_matched=is_self_matched,
        resolved_next=resolved_next,
        is_next_bled=is_next_bled,
        max_last_updated_ms=max_lu_ms,
        bundle_total=bundle_total,
        is_monotonic_asc=is_monotonic_asc,
    )


def validate_window_bundle(
    directory: Any,
    requested_url: str,
    resource_type: str,
    start_ms: int,
    end_ms: int,
    body: Any,
) -> tuple[bool, str | None, list[dict[str, Any]], str | None]:
    """Reject responses corrupted by Centene's concurrent-request server bleed bug."""
    inspected = inspect_window_bundle(directory, requested_url, resource_type, start_ms, end_ms, body)
    if not inspected.is_entries_valid:
        return False, inspected.error, [], None
    if not inspected.is_self_matched:
        return False, "centene_bleed_self_mismatch", [], None
    if inspected.is_next_bled:
        return False, "centene_bleed_next_mismatch", [], None
    return True, None, inspected.entries, inspected.resolved_next


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous Centene FHIR JSON without gzip and with required User-Agent header."""
    del source_record
    headers = request_headers()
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
            extra_headers=headers,
            allow_gzip=False,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        extra_headers=headers,
        allow_gzip=False,
    )


def _is_valueless_identifier(identifier: dict[str, Any]) -> bool:
    return not str(identifier.get("value") or "").strip()


def _normalize_identifiers(resource: dict[str, Any]) -> dict[str, Any]:
    raw_identifiers = resource.get("identifier")
    if not isinstance(raw_identifiers, list):
        return resource
    has_changes = False
    normalized_identifiers: list[Any] = []
    for identifier_item in raw_identifiers:
        if not isinstance(identifier_item, dict):
            normalized_identifiers.append(identifier_item)
            continue
        if _is_valueless_identifier(identifier_item):
            has_changes = True
            continue
        system = str(identifier_item.get("system") or "").strip().lower()
        identifier_value = str(identifier_item.get("value") or "").strip()
        if system == US_NPI_SYSTEM and identifier_value:
            digits = "".join(ch for ch in identifier_value if ch.isdigit())
            if not is_valid_npi(digits):
                has_changes = True
                normalized_identifiers.append({**identifier_item, "system": NON_NPI_IDENTIFIER_SYSTEM})
                continue
        normalized_identifiers.append(identifier_item)
    if not has_changes:
        return resource
    return {**resource, "identifier": normalized_identifiers}


def normalize_id(raw_id: str) -> str:
    """Map an upstream id outside FHIR R4 id syntax to a stable valid id: cleaned prefix plus a hash suffix."""
    if _R4_ID_RE.fullmatch(raw_id):
        return raw_id
    digest = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:10]
    prefix = _NON_R4_ID_CHARS_RE.sub("-", raw_id).strip("-")[:53].rstrip("-")
    return f"{prefix}-{digest}" if prefix else digest


def _mapped_reference(reference: str) -> str:
    head, separator, raw_id = reference.rpartition("/")
    if not raw_id or reference.startswith("#"):  # empty target or a contained-resource reference
        return reference
    normalized_id = normalize_id(raw_id)
    return reference if normalized_id == raw_id else f"{head}{separator}{normalized_id}"


def _with_mapped_references(node: Any) -> Any:
    """Rewrite every nested reference target to its normalized id, returning unchanged nodes as-is."""
    if isinstance(node, list):
        items = [_with_mapped_references(item) for item in node]
        return node if all(new is old for new, old in zip(items, node, strict=True)) else items
    if not isinstance(node, dict):
        return node
    changed_by_key = {}
    for key, value in node.items():
        is_reference = key == "reference" and isinstance(value, str)
        updated = _mapped_reference(value) if is_reference else _with_mapped_references(value)
        if updated is not value:
            changed_by_key[key] = updated
    return {**node, **changed_by_key} if changed_by_key else node


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Strip valueless identifier stubs, quarantine non-Luhn us-npi values, and map ids to FHIR R4 syntax."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    # Centene publishes ids such as "#" + code, free text with spaces, and ids over 64 characters;
    # the network worker only accepts FHIR R4 ids, so ids and every reference to them are mapped together.
    # shortcut: reference repair GETs a normalized id as-is, so a missing target with a mapped id stays
    # unresolved; keep a raw-id map (as Medica does) if such references ever appear.
    normalized_by_field = _with_mapped_references(_normalize_identifiers(resource))
    raw_id = normalized_by_field.get("id")
    if isinstance(raw_id, str) and raw_id and normalize_id(raw_id) != raw_id:
        normalized_by_field = {**normalized_by_field, "id": normalize_id(raw_id)}
    return normalized_by_field, resource_url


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


class _IsolatedConcurrencyGate:
    """Allow bounded concurrency normally, with full-drain conc=1 isolation on bleed retries."""

    def __init__(self, concurrency: int) -> None:
        self.concurrency = max(1, int(concurrency))
        self._semaphore = asyncio.Semaphore(self.concurrency)
        self._drain_lock = asyncio.Lock()

    async def acquire(self, *, isolated: bool) -> None:
        """Acquire one shared permit or drain all permits for conc=1 isolation."""
        if not isolated:
            await self._semaphore.acquire()
            return
        await self._drain_lock.acquire()
        acquired = 0
        try:
            for _ in range(self.concurrency):
                await self._semaphore.acquire()
                acquired += 1
        except BaseException:
            for _ in range(acquired):
                self._semaphore.release()
            self._drain_lock.release()
            raise

    def release(self, *, isolated: bool) -> None:
        """Release one shared permit or restore all permits after conc=1 isolation."""
        if not isolated:
            self._semaphore.release()
            return
        for _ in range(self.concurrency):
            self._semaphore.release()
        self._drain_lock.release()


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
    gate: _IsolatedConcurrencyGate,
    timeout: int,
    run_id: str | None,
) -> tuple[str, tuple[type, dict[str, Any]] | None]:
    """Read one missing referenced node by direct GET with id-match anti-bleed verification."""
    from process import provider_directory_source_proxy as source_proxy

    url = build_direct_read_url(resource_type, resource_id)
    effective_timeout = max(timeout, REQUEST_TIMEOUT_SECONDS)
    cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(f"repair:{resource_type}:{resource_id}")
    transient_attempt = 0
    bleed_attempt = 0
    try:
        while True:
            is_isolated = bleed_attempt >= 1
            await gate.acquire(isolated=is_isolated)
            try:
                status, resource_body, error, _elapsed = await directory._fetch_source_json(
                    source_record, url, timeout=effective_timeout
                )
            finally:
                gate.release(isolated=is_isolated)
            if status == 200 and not error and isinstance(resource_body, dict):
                if resource_body.get("resourceType") == resource_type and resource_body.get("id") == resource_id:
                    parsed = _parse_single_resource(directory, source_record, resource_body, url, run_id=run_id)
                    return ("found", parsed) if parsed is not None else ("failed", None)
                # Server concurrency bleed returned a different resource ID or type; retry in conc=1 isolation.
                bleed_attempt += 1
                if bleed_attempt >= REPAIR_MAX_BLEED_RETRIES:
                    return "failed", None
                continue
            if is_confirmed_not_found(status, resource_body):
                return "not_found", None
            is_transient = status in {408, 429, 500, 502, 503, 504} or directory._is_transient_source_fetch_failure(
                status, error
            )
            if not is_transient or transient_attempt >= len(REPAIR_RETRY_DELAYS):
                return "failed", None
            await asyncio.sleep(REPAIR_RETRY_DELAYS[transient_attempt])
            transient_attempt += 1
    finally:
        source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)


async def _run_repair_round(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    missing_keys: list[tuple[str, str]],
    counts_by_type: dict[str, Counter[str]],
    *,
    gate: _IsolatedConcurrencyGate,
    timeout: int,
    run_id: str | None,
) -> list[tuple[str, str]]:
    """Resolve missing references by verified direct GET with isolated-drain anti-bleed retry."""
    failed_keys: list[tuple[str, str]] = []
    pending_by_model: dict[type, list[dict[str, Any]]] = {}
    flush_lock = asyncio.Lock()
    work_queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue()
    seen_keys: set[tuple[str, str]] = set()
    for resource_type, resource_id in missing_keys:
        key = (resource_type, resource_id)
        if key not in seen_keys and is_valid_id(resource_id):
            seen_keys.add(key)
            work_queue.put_nowait(key)

    async def _flush_pending(*, is_forced: bool) -> None:
        for model, pending_rows in list(pending_by_model.items()):
            if pending_rows and (is_forced or len(pending_rows) >= REPAIR_FLUSH_ROWS):
                batch_rows = list(pending_rows)
                pending_rows.clear()
                await persist(model, batch_rows)

    async def _worker() -> None:
        while True:
            try:
                resource_type, resource_id = work_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            outcome, parsed = await _fetch_single_repair_node(
                directory,
                source_record,
                resource_type,
                resource_id,
                gate=gate,
                timeout=timeout,
                run_id=run_id,
            )
            async with flush_lock:
                counts_by_type[resource_type][outcome] += 1
                if outcome == "found" and parsed is not None:
                    pending_by_model.setdefault(parsed[0], []).append(parsed[1])
                elif outcome == "failed":
                    failed_keys.append((resource_type, resource_id))
                await _flush_pending(is_forced=False)

    worker_count = min(gate.concurrency, max(1, work_queue.qsize()))
    await _gather_canceling([_worker() for _ in range(worker_count)])
    async with flush_lock:
        await _flush_pending(is_forced=True)
    return failed_keys


@dataclass(frozen=True)
class _RepairContext:
    """Shared context passed through mandatory and supplemental reference closure phases."""

    directory: Any
    source_record: dict[str, Any]
    persist: Any
    dataset_id: str
    counts_by_type: dict[str, Counter[str]]
    attempted_keys: set[tuple[str, str]]
    gate: _IsolatedConcurrencyGate
    timeout: int
    run_id: str | None


async def _repair_mandatory_references(ctx: _RepairContext) -> list[tuple[str, str]]:
    """Close mandatory network Organizations, org hierarchy, and Practitioner references."""
    from process import provider_directory_uhc_scan as uhc_scan
    from process.provider_directory_stage2_progress import emit_closure_round_fetch, emit_closure_round_start

    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_closure_round_start(_LOGGER, "Centene", ctx.dataset_id, repair_round + 1)
        stored_missing, watermark = await uhc_scan.missing_references_since(
            ctx.directory, ctx.dataset_id, MANDATORY_REFERENCE_FIELDS, watermark=watermark
        )
        missing_keys = [key for key in stored_missing if key not in ctx.attempted_keys and is_valid_id(key[1])]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return missing_keys
        ctx.attempted_keys.update(missing_keys)
        await emit_closure_round_fetch(_LOGGER, "Centene", repair_round + 1, len(missing_keys), len(ctx.attempted_keys))
        failed_keys = await _run_repair_round(
            ctx.directory,
            ctx.source_record,
            ctx.persist,
            missing_keys,
            ctx.counts_by_type,
            gate=ctx.gate,
            timeout=ctx.timeout,
            run_id=ctx.run_id,
        )
        if failed_keys:
            return failed_keys
    return []


async def _repair_supplemental_references(ctx: _RepairContext) -> tuple[list[tuple[str, str]], dict[str, int]]:
    """Direct-GET bounded supplemental refs or record excess upstream-deleted orphan counts."""
    from process import provider_directory_uhc_scan as uhc_scan

    skipped_bulk_orphans_by_type: dict[str, int] = {}
    supp_missing, _ = await uhc_scan.missing_references_since(
        ctx.directory, ctx.dataset_id, SUPPLEMENTAL_REFERENCE_FIELDS, watermark=None
    )
    supp_by_type: dict[str, list[tuple[str, str]]] = {}
    for key in supp_missing:
        if key not in ctx.attempted_keys and is_valid_id(key[1]):
            supp_by_type.setdefault(key[0], []).append(key)
    bounded_keys: list[tuple[str, str]] = []
    for target_type, keys in sorted(supp_by_type.items()):
        if len(keys) <= REPAIR_BULK_ORPHAN_DIRECT_GET_CAP:
            bounded_keys.extend(keys)
        else:
            skipped_bulk_orphans_by_type[target_type] = len(keys)
            _LOGGER.info(
                "Centene %s supplemental closure skipped %d upstream-orphaned references (cap=%d)",
                target_type,
                len(keys),
                REPAIR_BULK_ORPHAN_DIRECT_GET_CAP,
            )
    if not bounded_keys:
        return [], skipped_bulk_orphans_by_type
    ctx.attempted_keys.update(bounded_keys)
    failed_keys = await _run_repair_round(
        ctx.directory,
        ctx.source_record,
        ctx.persist,
        bounded_keys,
        ctx.counts_by_type,
        gate=ctx.gate,
        timeout=ctx.timeout,
        run_id=ctx.run_id,
    )
    return failed_keys, skipped_bulk_orphans_by_type


async def _repair_missing_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    dataset_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, dict[str, int]], list[tuple[str, str]], dict[str, int], str]:
    """Close mandatory network/practitioner refs, bounded supplemental refs, and any newly introduced mandatory refs."""
    target_types = ("Organization", "Practitioner", "Location")
    ctx = _RepairContext(
        directory=directory,
        source_record=source_record,
        persist=persist,
        dataset_id=dataset_id,
        counts_by_type={rt: Counter() for rt in target_types},
        attempted_keys=set(),
        gate=_IsolatedConcurrencyGate(min(REPAIR_CONCURRENCY, partition_concurrency())),
        timeout=timeout,
        run_id=run_id,
    )
    mandatory_unresolved = await _repair_mandatory_references(ctx)
    if mandatory_unresolved:
        return {rt: dict(counter) for rt, counter in ctx.counts_by_type.items()}, mandatory_unresolved, {}, "skipped"
    found_before_supp = sum(counter.get("found", 0) for counter in ctx.counts_by_type.values())
    supp_unresolved, skipped_bulk_orphans = await _repair_supplemental_references(ctx)
    found_after_supp = sum(counter.get("found", 0) for counter in ctx.counts_by_type.values())
    if not supp_unresolved and found_after_supp > found_before_supp:
        post_supp_mandatory = await _repair_mandatory_references(ctx)
        if post_supp_mandatory:
            return (
                {rt: dict(counter) for rt, counter in ctx.counts_by_type.items()},
                post_supp_mandatory,
                skipped_bulk_orphans,
                "completed",
            )
    return (
        {rt: dict(counter) for rt, counter in ctx.counts_by_type.items()},
        supp_unresolved,
        skipped_bulk_orphans,
        "completed",
    )


async def _stored_count(directory: Any, dataset_id: str, resource_type: str) -> int:
    from process import provider_directory_uhc_scan as uhc_scan

    return (await uhc_scan.stored_resource_counts(directory, dataset_id, (resource_type,))).get(resource_type, 0)


_DEFAULT_STORED_COUNT = _stored_count


def _record_closure_diagnostics(
    crawled_diagnostics: list[dict[str, Any] | None],
    stored_by_type: dict[str, int],
    repair_counts: dict[str, dict[str, int]],
    *,
    confirmed_not_found: int,
    supplemental_status: str,
    skipped_bulk_orphans: dict[str, int],
    unresolved_count: int,
) -> None:
    for resource_type, diagnostic in zip(FETCH_ORDER, crawled_diagnostics, strict=True):
        assert diagnostic is not None
        acq_by_field: dict[str, Any] = {
            "rows_stored": stored_by_type[resource_type],
            "reference_repair": repair_counts,
            "confirmed_not_found": confirmed_not_found,
            "supplemental_phase_status": supplemental_status,
            "unresolved_references": unresolved_count,
        }
        if supplemental_status == "completed":
            acq_by_field["skipped_bulk_orphan_references"] = skipped_bulk_orphans
        diagnostic["centene_acquisition"] = acq_by_field
        if unresolved_count:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR


async def _is_candidate_prepared(directory: Any, dataset_id: str) -> bool:
    """Return True when candidate storage is already sealed in prepared phase."""
    from db.plan_release_storage import storage_relation
    from process import provider_directory_generic_source_policy as policy_scope
    from process import provider_directory_generic_source_storage as storage
    from process import provider_directory_uhc_scan as uhc_scan

    if not uhc_scan._can_use_fast_stored_query(directory):
        return False
    async with policy_scope.source_transaction(directory.db):
        async with policy_scope.source_owner_transaction(directory.db) as publisher:
            storage.require_storage_schema(publisher, directory._schema())
            row = await publisher.connection.fetchrow(
                f"SELECT candidate_storage_json FROM {storage_relation(publisher.policy.schema, storage.HEADER)} "
                "WHERE dataset_id=$1 FOR KEY SHARE",
                dataset_id,
            )
            binding = (
                storage._binding_json(row["candidate_storage_json"], publisher.policy.schema)
                if row is not None
                else None
            )
            return isinstance(binding, dict) and binding.get("phase") == "prepared"


async def _load_stored_counts(directory: Any, dataset_id: str) -> dict[str, int]:
    from process import provider_directory_uhc_scan as uhc_scan

    if _stored_count is _DEFAULT_STORED_COUNT:
        return await uhc_scan.stored_resource_counts(directory, dataset_id, RESOURCES)
    return {rt: await _stored_count(directory, dataset_id, rt) for rt in RESOURCES}


async def _run_reference_closure(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    dataset_id: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, dict[str, int]], list[tuple[str, str]], dict[str, int], str]:
    """Skip HTTP reference repair when resuming a candidate already sealed in prepared phase."""
    if await _is_candidate_prepared(directory, dataset_id):
        empty_counts_by_type: dict[str, dict[str, int]] = {
            rt: {} for rt in ("Organization", "Practitioner", "Location")
        }
        empty_orphans_by_type: dict[str, int] = {}
        return empty_counts_by_type, [], empty_orphans_by_type, "prepared_reused"
    return await _repair_missing_references(
        directory, source_record, persist, dataset_id, timeout=timeout, run_id=run_id
    )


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
    """Close missing Centene network/practitioner references and record closure diagnostics."""
    from process import provider_directory_centene_partition as centene_partition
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
    checkpoint_ctx = source_record.get("_pagination_checkpoint_context")
    runtime_run_id = getattr(checkpoint_ctx, "acquisition_root_run_id", None) or run_id
    try:
        (
            repair_counts_by_type,
            unresolved_keys,
            skipped_orphans_by_type,
            supplemental_status,
        ) = await _run_reference_closure(directory, source_record, persist, dataset_id, timeout=timeout, run_id=run_id)
        stored_by_type = await _load_stored_counts(directory, dataset_id)
    finally:
        centene_partition.release_runtime(source_record["source_id"], runtime_run_id)
    confirmed_not_found = sum(counts.get("not_found", 0) for counts in repair_counts_by_type.values())
    for target_type in ("Organization", "Practitioner", "Location"):
        count_by_type[target_type] = stored_by_type[target_type]
    _LOGGER.info(
        "Centene reference closure finished: stored=%s repair=%s not_found=%s supp_status=%s skipped=%s unresolved=%s",
        stored_by_type,
        repair_counts_by_type,
        confirmed_not_found,
        supplemental_status,
        skipped_orphans_by_type,
        len(unresolved_keys),
    )
    _record_closure_diagnostics(
        crawled_diagnostics,
        stored_by_type,
        repair_counts_by_type,
        confirmed_not_found=confirmed_not_found,
        supplemental_status=supplemental_status,
        skipped_bulk_orphans=skipped_orphans_by_type,
        unresolved_count=len(unresolved_keys),
    )
