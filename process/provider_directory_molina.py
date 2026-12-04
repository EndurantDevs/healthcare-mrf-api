# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resolve directory continuations and complementary service-presence searches."""

from __future__ import annotations

import base64
import binascii
import os
import re
from collections.abc import Collection, Mapping, Sequence
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urljoin, urlsplit, urlunsplit

API_BASE = "https://api.interop.molinahealthcare.com/providerdirectory"
SOURCE_ID = "pdfhir_0661ff143952c214d680d95d"
PAGINATION_HOST = "molina.sapphirethreesixtyfive.com"
PARTITION_PLAN_KEY = "molina_cursormark_plan"
PARTITION_ENABLED_ENV = "HLTHPRT_MOLINA_PARTITION_ENABLED"
PARTITION_CONCURRENCY_ENV = "HLTHPRT_MOLINA_PARTITION_CONCURRENCY"
PARTITION_SLICES_ENV = "HLTHPRT_MOLINA_PARTITION_SLICES"
PREFETCH_ENABLED_ENV = "HLTHPRT_MOLINA_PARTITION_PREFETCH"

DEFAULT_PARTITION_CONCURRENCY = 32
MAX_PARTITION_CONCURRENCY = 48
DEFAULT_PARTITION_SLICES = 48
MIN_PARTITION_SLICES = 2
MAX_PARTITION_SLICES = 64
COARSE_PROBE_COUNT = 16
DEFAULT_PAGE_COUNT = 50
MIN_TOTAL_FOR_PARTITION = 1_000

PARTITIONED_RESOURCES = frozenset(
    {"Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole"}
)
_SOLR_JAVABIN_HEADER = b"\x02\x81"
_SOLR_DOC_PREFIX = "PlatformSearch::Documents::"
_DIGITS_PREFIX_RE = re.compile(r"^([0-9]+)")
_VALID_SLICE_STATES = frozenset({"a", "c"})
_TRUE_VALUES = frozenset({"1", "true", "yes"})
_FALSE_VALUES = frozenset({"0", "false", "no"})
_SERVICE_PATH = "/providerdirectory/HealthcareService"
_PRESENCE = "name:missing"
_QUERY_NAMES = frozenset(
    {
        _PRESENCE,
        "_count",
        "_format",
        "format",
        "cursormark",
        "starting_after",
        "_getpages",
        "_getpagesoffset",
        "_bundletype",
    }
)


def resolved_next_url(current_url: str, next_url: str, resource_types: Collection[str]) -> str:
    """Keep the existing exact provider-host rewrite without broadening its trust."""
    canonical_base = urlsplit(API_BASE)
    parsed_next = urlsplit(next_url)
    if parsed_next.scheme.lower() == canonical_base.scheme and parsed_next.netloc.lower() == canonical_base.netloc:
        return next_url
    parsed_current = urlsplit(current_url)
    resource_prefix = f"{canonical_base.path.rstrip('/')}/"
    resource_type = (
        parsed_current.path.removeprefix(resource_prefix) if parsed_current.path.startswith(resource_prefix) else ""
    )
    cursor_values = [
        value for key, value in parse_qsl(parsed_next.query, keep_blank_values=True) if key == "cursorMark"
    ]
    if not (
        parsed_next.scheme.lower() == "https"
        and parsed_next.netloc.lower() == PAGINATION_HOST
        and not parsed_next.fragment
        and resource_type in resource_types
        and parsed_next.path == f"/fhir/{resource_type}"
        and len(cursor_values) == 1
    ):
        raise ValueError("untrusted_molina_pagination_link")
    return urlunsplit((canonical_base.scheme, canonical_base.netloc, parsed_current.path, parsed_next.query, ""))


def _presence_query(url: str) -> tuple[str, list[tuple[str, str]]]:
    """Require an explicit phase on every service start, continuation and resume."""
    try:
        parsed = urlsplit(url)
        port = parsed.port
        items = parse_qsl(parsed.query, keep_blank_values=True)
    except ValueError:
        raise ValueError("molina_service_presence_query_invalid") from None
    phases = [value for key, value in items if key == _PRESENCE]
    counts = [value for key, value in items if key == "_count"]
    if not (
        parsed.scheme.lower() == "https"
        and parsed.hostname == urlsplit(API_BASE).hostname
        and port in {None, 443}
        and parsed.username is None
        and parsed.password is None
        and parsed.path == _SERVICE_PATH
        and not parsed.fragment
        and len(phases) == 1
        and phases[0] in {"false", "true"}
        and len(counts) == 1
        and counts[0].isdigit()
        and int(counts[0]) > 0
        and all(key.lower() in _QUERY_NAMES for key, _value in items)
    ):
        raise ValueError("molina_service_presence_query_invalid")
    return phases[0], items


def healthcare_service_next_url(current_url: str, next_link: str | None, page_entry_count: int | None) -> str | None:
    """Exhaust the present-value search before starting its missing-value complement."""
    phase, items = _presence_query(current_url)
    if next_link:
        next_url = resolved_next_url(current_url, urljoin(current_url, next_link), ("HealthcareService",))
        next_phase, next_items = _presence_query(next_url)
        if next_phase != phase:
            raise ValueError("molina_service_presence_phase_changed")
        current_identity_items = sorted((key, value) for key, value in items if key != "_count")
        next_identity_items = sorted((key, value) for key, value in next_items if key != "_count")
        if page_entry_count != 0 or next_identity_items != current_identity_items:
            return next_url
        items = next_items
    if phase == "true":
        return None
    complement_items = [
        (_PRESENCE, "true"),
        *((key, value) for key, value in items if key in {"_count", "_format", "format"}),
    ]
    return API_BASE + "/HealthcareService?" + urlencode(complement_items)


def healthcare_service_resume_error(api_base: str | None, resource_type: str, next_url: str | None) -> str | None:
    """Reject a lost retained phase before issuing another request."""
    if api_base != API_BASE or resource_type != "HealthcareService" or next_url is None:
        return None
    try:
        _presence_query(next_url)
    except ValueError as error:
        return str(error)
    return None


def is_source(directory, source_record: Mapping[str, Any]) -> bool:
    """Return whether `source_record` targets Molina's public Provider Directory API."""
    base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return base == API_BASE


def partition_concurrency() -> int:
    """Return bounded Molina cross-resource slice concurrency."""
    raw = os.getenv(PARTITION_CONCURRENCY_ENV, "").strip()
    if not raw:
        return DEFAULT_PARTITION_CONCURRENCY
    try:
        parsed = int(raw)
    except ValueError:
        return DEFAULT_PARTITION_CONCURRENCY
    return max(1, min(MAX_PARTITION_CONCURRENCY, parsed))


def target_slice_count() -> int:
    """Return bounded target number of lexicographic `cursorMark` slices per resource."""
    raw = os.getenv(PARTITION_SLICES_ENV, "").strip()
    if not raw:
        return DEFAULT_PARTITION_SLICES
    try:
        parsed = int(raw)
    except ValueError:
        return DEFAULT_PARTITION_SLICES
    return max(MIN_PARTITION_SLICES, min(MAX_PARTITION_SLICES, parsed))


def is_prefetch_enabled() -> bool:
    """Return whether 1-page-ahead slice prefetch is enabled (on by default)."""
    raw = os.getenv(PREFETCH_ENABLED_ENV, "").strip().lower()
    return raw not in _FALSE_VALUES


def request_concurrency(directory, source_records: Sequence[Mapping[str, Any]]) -> int:
    """Reserve enough HTTP connector and AIMD slot capacity for concurrent Molina slices."""
    has_molina = any(is_source(directory, record) for record in source_records)
    return min(100, partition_concurrency() + 8) if has_molina else 1


def _encode_vint(value: int) -> bytes:
    if value < 0:
        raise ValueError("solr_vint_negative")
    out = bytearray()
    remaining = value
    while remaining >= 0x80:
        out.append((remaining & 0x7F) | 0x80)
        remaining >>= 7
    out.append(remaining)
    return bytes(out)


def _decode_vint(raw: bytes, offset: int) -> tuple[int, int] | None:
    value = 0
    shift = 0
    position = offset
    while position < len(raw):
        byte = raw[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return value, position
        shift += 7
        if shift > 28:
            return None
    return None


def encode_solr_cursormark(resource_type: str, resource_id: str) -> str:
    """Encode a Molina Sapphire/Solr JavaBin `cursorMark` for `(resource_type, resource_id)`."""
    if resource_type not in PARTITIONED_RESOURCES:
        raise ValueError("molina_cursormark_resource_unsupported")
    if not isinstance(resource_id, str) or not resource_id:
        raise ValueError("molina_cursormark_id_invalid")
    doc_bytes = f"{_SOLR_DOC_PREFIX}{resource_type} {resource_id}".encode("utf-8")
    length = len(doc_bytes)
    if length < 31:
        payload = _SOLR_JAVABIN_HEADER + bytes([0x20 | length]) + doc_bytes
    else:
        payload = _SOLR_JAVABIN_HEADER + b"\x3f" + _encode_vint(length - 31) + doc_bytes
    return base64.b64encode(payload).decode("ascii")


def decode_solr_cursormark(cursor_mark: str | None, resource_type: str) -> str | None:
    """Decode a Molina Solr JavaBin `cursorMark` back into its `resource_id`, or `None`."""
    if not isinstance(cursor_mark, str) or not cursor_mark or cursor_mark == "*":
        return None
    try:
        raw = base64.b64decode(cursor_mark.encode("ascii"), validate=True)
    except UnicodeEncodeError, binascii.Error, ValueError:
        return None
    if len(raw) < 4 or not raw.startswith(_SOLR_JAVABIN_HEADER):
        return None
    tag = raw[2]
    if 0x20 <= tag <= 0x3E:
        str_len = tag & 0x1F
        data_offset = 3
    elif tag == 0x3F:
        decoded_vint = _decode_vint(raw, 3)
        if decoded_vint is None:
            return None
        extra_len, data_offset = decoded_vint
        str_len = 31 + extra_len
    else:
        return None
    if data_offset + str_len != len(raw):
        return None
    try:
        doc_text = raw[data_offset:].decode("utf-8")
    except UnicodeDecodeError:
        return None
    expected_prefix = f"{_SOLR_DOC_PREFIX}{resource_type} "
    if not doc_text.startswith(expected_prefix):
        return None
    resource_id = doc_text[len(expected_prefix) :]
    return resource_id or None


def extract_cursormark_from_url(url: str | None) -> str | None:
    """Extract the single `cursorMark` query parameter from a Molina URL, if present."""
    if not isinstance(url, str) or not url:
        return None
    try:
        query_items = parse_qsl(urlsplit(url).query, keep_blank_values=True)
    except ValueError:
        return None
    values = [value for key, value in query_items if key == "cursorMark"]
    return values[0] if len(values) == 1 and values[0] else None


def extract_cursor_id_from_url(url: str | None, resource_type: str) -> str | None:
    """Extract and decode the Solr `resource_id` from a Molina continuation URL."""
    return decode_solr_cursormark(extract_cursormark_from_url(url), resource_type)


def should_use_partition_scan(
    directory, source_record: Mapping[str, Any], resource_type: str, resume_state: Any
) -> bool:
    """Decide whether a Molina resource uses parallel Solr `cursorMark` range scanning."""
    if not is_source(directory, source_record) or resource_type not in PARTITIONED_RESOURCES:
        return False
    completeness_by_key = dict(resume_state.completeness) if resume_state and resume_state.completeness else {}
    if PARTITION_PLAN_KEY in completeness_by_key:
        return True
    env_override = os.getenv(PARTITION_ENABLED_ENV, "").strip().lower()
    if env_override in _FALSE_VALUES:
        return False
    has_legacy_progress = bool(
        resume_state is not None and (resume_state.resumed or resume_state.pages_processed > 0 or resume_state.next_url)
    )
    if has_legacy_progress and extract_cursor_id_from_url(resume_state.next_url, resource_type) is None:
        return False
    if env_override in _TRUE_VALUES:
        return True
    return directory.source_proxy.selected_run(directory, source_record) is not None


def slice_start_url(resource_type: str, start_cursor_mark: str | None, page_count: int = DEFAULT_PAGE_COUNT) -> str:
    """Build a Molina search URL starting at `start_cursor_mark` (or index start if `None`)."""
    effective_count = max(1, min(DEFAULT_PAGE_COUNT, int(page_count)))
    if not start_cursor_mark:
        return f"{API_BASE}/{resource_type}?_count={effective_count}"
    encoded_cursor = quote(start_cursor_mark, safe="")
    return f"{API_BASE}/{resource_type}?_count={effective_count}&cursorMark={encoded_cursor}&format=json"


def probe_url(resource_type: str, cursor_mark: str | None) -> str:
    """Build a lightweight `_count=1` probe URL for boundary discovery."""
    if not cursor_mark:
        return f"{API_BASE}/{resource_type}?_count=1"
    encoded_cursor = quote(cursor_mark, safe="")
    return f"{API_BASE}/{resource_type}?_count=1&cursorMark={encoded_cursor}&format=json"


def next_link(
    bundle: Mapping[str, Any],
    current_url: str,
    resource_type: str,
    *,
    entries_count: int,
) -> str | None:
    """Extract, validate, and normalize Molina's `next` link, returning `None` at exhaustion."""
    raw_links = bundle.get("link")
    if not isinstance(raw_links, list):
        return None
    raw_next = None
    for link in raw_links:
        if isinstance(link, Mapping) and link.get("relation") == "next":
            url_value = link.get("url")
            if isinstance(url_value, str) and url_value.strip():
                raw_next = url_value.strip()
                break
    if not raw_next:
        return None
    resolved = resolved_next_url(current_url, urljoin(current_url, raw_next), (resource_type,))
    parsed = urlsplit(resolved)
    expected_path = f"{urlsplit(API_BASE).path.rstrip('/')}/{resource_type}"
    if parsed.path != expected_path:
        raise ValueError("untrusted_molina_pagination_link")
    next_cursor = extract_cursormark_from_url(resolved)
    if next_cursor is None:
        raise ValueError("untrusted_molina_pagination_link")
    if entries_count == 0 and next_cursor == extract_cursormark_from_url(current_url):
        return None
    return resolved


def numeric_prefix_span(resource_id: str) -> tuple[int, int, int] | None:
    """Return `(digit_length, prefix_int, max_same_length_int)` for digit-prefixed IDs."""
    match = _DIGITS_PREFIX_RE.match(resource_id or "")
    if match is None:
        return None
    digits = match.group(1)
    if len(digits) < 4:
        return None
    return len(digits), int(digits), (10 ** len(digits)) - 1


def coarse_probe_ids(lo_num: int, hi_num: int, digit_len: int) -> list[str]:
    """Combine geometric and linear probes to tightly bracket sparse or dense ID spans."""
    if hi_num <= lo_num:
        return []
    candidates: set[int] = set()
    for delta in (50_000, 200_000, 1_000_000, 5_000_000, 20_000_000, 50_000_000, 100_000_000, 250_000_000, 500_000_000):
        target = lo_num + delta
        if lo_num < target <= hi_num:
            candidates.add(target)
    span = hi_num - lo_num
    for step in range(1, COARSE_PROBE_COUNT + 1):
        target = lo_num + (span * step) // (COARSE_PROBE_COUNT + 1)
        if lo_num < target <= hi_num:
            candidates.add(target)
    return [f"{value:0{digit_len}d}" for value in sorted(candidates)]


def candidate_probe_ids(lo_num: int, hi_num: int, digit_len: int, count: int) -> list[str]:
    """Generate evenly spaced strictly increasing zero-padded probe IDs across `(lo_num, hi_num]`."""
    if count <= 0 or hi_num <= lo_num:
        return []
    span = hi_num - lo_num
    probes: list[str] = []
    seen_candidates: set[int] = set()
    for step in range(1, count + 1):
        candidate = lo_num + (span * step) // (count + 1)
        if candidate <= lo_num or candidate > hi_num or candidate in seen_candidates:
            continue
        seen_candidates.add(candidate)
        probes.append(f"{candidate:0{digit_len}d}")
    return probes


def build_disjoint_slices(
    resource_type: str,
    *,
    start_cursor_mark: str | None,
    start_id: str | None,
    boundary_ids: Sequence[str],
    target_slices: int,
) -> list[dict[str, str | None]]:
    """Build contiguous disjoint half-open slices covering `(start_id, +inf)`."""
    unique_bounds = sorted(
        {
            boundary
            for boundary in boundary_ids
            if isinstance(boundary, str) and boundary and (start_id is None or boundary > start_id)
        }
    )
    max_boundaries = max(0, int(target_slices) - 1)
    if len(unique_bounds) > max_boundaries and max_boundaries > 0:
        step_denominator = max_boundaries + 1
        chosen_boundaries: list[str] = []
        seen_indices: set[int] = set()
        for bucket in range(1, step_denominator):
            idx = (bucket * len(unique_bounds)) // step_denominator
            idx = min(len(unique_bounds) - 1, max(0, idx))
            if idx not in seen_indices:
                seen_indices.add(idx)
                chosen_boundaries.append(unique_bounds[idx])
        unique_bounds = chosen_boundaries
    elif max_boundaries == 0:
        unique_bounds = []

    if not unique_bounds:
        return [{"id": "s00", "lo_cm": start_cursor_mark, "lo_id": start_id, "hi_id": None}]

    slices: list[dict[str, str | None]] = [
        {"id": "s00", "lo_cm": start_cursor_mark, "lo_id": start_id, "hi_id": unique_bounds[0]}
    ]
    for index, boundary in enumerate(unique_bounds):
        next_boundary = unique_bounds[index + 1] if index + 1 < len(unique_bounds) else None
        slices.append(
            {
                "id": f"s{index + 1:02d}",
                "lo_cm": encode_solr_cursormark(resource_type, boundary),
                "lo_id": boundary,
                "hi_id": next_boundary,
            }
        )
    return slices


def is_valid_plan(plan: Any, resource_type: str) -> bool:
    """Validate a persisted `molina_cursormark_plan` checkpoint structure."""
    if not isinstance(plan, Mapping):
        return False
    if plan.get("version") != 1 or plan.get("resource") != resource_type:
        return False
    page_count = plan.get("page_count")
    base_pages = plan.get("base_pages")
    base_rows = plan.get("base_rows")
    if (
        type(page_count) is not int
        or not 1 <= page_count <= DEFAULT_PAGE_COUNT
        or type(base_pages) is not int
        or base_pages < 0
        or type(base_rows) is not int
        or base_rows < 0
    ):
        return False
    raw_slices = plan.get("slices")
    if not isinstance(raw_slices, list) or not raw_slices:
        return False
    return _has_valid_plan_slices(raw_slices, resource_type)


def _has_valid_plan_slices(raw_slices: list[Any], resource_type: str) -> bool:
    previous_hi: str | None = None
    for index, slice_entry in enumerate(raw_slices):
        if not isinstance(slice_entry, Mapping):
            return False
        if not isinstance(slice_entry.get("id"), str) or not slice_entry["id"]:
            return False
        state_value = slice_entry.get("s")
        if not isinstance(state_value, str) or state_value not in _VALID_SLICE_STATES:
            return False
        if type(slice_entry.get("p")) is not int or slice_entry["p"] < 0:
            return False
        if type(slice_entry.get("r")) is not int or slice_entry["r"] < 0:
            return False
        lo_cm = slice_entry.get("lo_cm")
        lo_id = slice_entry.get("lo_id")
        hi_id = slice_entry.get("hi_id")
        if lo_cm is None and lo_id is not None:
            return False
        if lo_cm is not None:
            decoded_lo = decode_solr_cursormark(lo_cm, resource_type)
            if decoded_lo is None or decoded_lo != lo_id:
                return False
        if slice_entry.get("l") is not None and not isinstance(slice_entry.get("l"), str):
            return False
        if slice_entry.get("u") is not None and not isinstance(slice_entry.get("u"), str):
            return False
        if index > 0 and (lo_id is None or lo_id != previous_hi):
            return False
        if hi_id is not None and (not isinstance(hi_id, str) or not hi_id or (lo_id is not None and hi_id <= lo_id)):
            return False
        if index == len(raw_slices) - 1 and hi_id is not None:
            return False
        if index < len(raw_slices) - 1 and hi_id is None:
            return False
        previous_hi = hi_id
    return True
