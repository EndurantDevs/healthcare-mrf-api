# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contracts, page caps, quantile cutpoints and URL builders for Cigna FHIR scans."""

from __future__ import annotations

import datetime
import hashlib
import os
import urllib.parse
from typing import Any, Mapping, Sequence

API_BASE = "https://fhir.cigna.com/ProviderDirectory/v1"
PARTITION_PLAN_KEY = "cigna_partition_plan"
PARTITION_ENABLED_ENV = "HLTHPRT_CIGNA_PARTITION_ENABLED"
PARTITION_CONCURRENCY_ENV = "HLTHPRT_CIGNA_PARTITION_CONCURRENCY"
PARTITION_SLICES_ENV = "HLTHPRT_CIGNA_PARTITION_SLICES"
PREFETCH_ENABLED_ENV = "HLTHPRT_CIGNA_PARTITION_PREFETCH"

DEFAULT_PARTITION_CONCURRENCY = 32
MAX_PARTITION_CONCURRENCY = 48
DEFAULT_PARTITION_SLICES = 24
MIN_PARTITION_SLICES = 2
MAX_PARTITION_SLICES = 64
SAMPLE_PAGES_PER_DIRECTION = 10
TAIL_CLOCK_SKEW_SECONDS = 60
FALLBACK_PAGE_COUNT = 75

QUANTILE_PARTITION_RESOURCES = frozenset({"Location", "HealthcareService", "PractitionerRole", "Practitioner"})
BIDIRECTIONAL_ONLY_RESOURCES = frozenset({"Organization", "OrganizationAffiliation"})
PARTITIONED_RESOURCES = QUANTILE_PARTITION_RESOURCES | BIDIRECTIONAL_ONLY_RESOURCES

PAGE_COUNT_CAPS: dict[str, int] = {
    "Location": 100,
    "HealthcareService": 100,
    "PractitionerRole": 100,
    "Practitioner": 100,
    "Organization": 75,
    "OrganizationAffiliation": 75,
    "InsurancePlan": 75,
    "Endpoint": 75,
}

_VALID_ARM_STATES = frozenset({"a", "c"})
_VALID_SLICE_STATES = frozenset({"a", "c"})
_TRUE_VALUES = frozenset({"1", "true", "yes"})
_FALSE_VALUES = frozenset({"0", "false", "no"})


def partition_concurrency() -> int:
    """Return bounded Cigna cross-resource arm concurrency."""
    raw = os.getenv(PARTITION_CONCURRENCY_ENV, "").strip()
    if not raw:
        return DEFAULT_PARTITION_CONCURRENCY
    try:
        parsed = int(raw)
    except ValueError:
        return DEFAULT_PARTITION_CONCURRENCY
    return max(1, min(MAX_PARTITION_CONCURRENCY, parsed))


def target_slice_count() -> int:
    """Return bounded target number of `_lastUpdated` quantile slices per large resource."""
    raw = os.getenv(PARTITION_SLICES_ENV, "").strip()
    if not raw:
        return DEFAULT_PARTITION_SLICES
    try:
        parsed = int(raw)
    except ValueError:
        return DEFAULT_PARTITION_SLICES
    return max(MIN_PARTITION_SLICES, min(MAX_PARTITION_SLICES, parsed))


def is_prefetch_enabled() -> bool:
    """Return whether 1-page-ahead arm prefetch is enabled (on by default)."""
    raw = os.getenv(PREFETCH_ENABLED_ENV, "").strip().lower()
    return raw not in _FALSE_VALUES


def is_source(directory, source_record: Mapping[str, Any]) -> bool:
    """Return whether `source_record` targets the public Cigna Provider Directory API."""
    base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return base == API_BASE


def request_concurrency(directory, source_records: Sequence[Mapping[str, Any]]) -> int:
    """Reserve enough HTTP connector and AIMD slot capacity for concurrent Cigna arms."""
    has_cigna = any(is_source(directory, record) for record in source_records)
    return min(100, partition_concurrency() + 8) if has_cigna else 1


def is_proxied_prefetch_default(
    directory,
    source_record: Mapping[str, Any],
    source_api_base: str | None,
    task_prefetch: bool | None,
    environment_prefetch: str | None,
) -> bool:
    """Enable REST page prefetch automatically for proxied Cigna acquisitions."""
    return bool(
        task_prefetch is None
        and environment_prefetch is None
        and source_api_base == API_BASE
        and directory.source_proxy.selected_run(directory, source_record) is not None
    )


def empty_collection_retry_delays(directory, source_record: Mapping[str, Any], request_url: str) -> tuple[float, ...]:
    """Return cooldowns for Cigna's transient HTTP-200 empty search sets."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    resource_type = directory._fhir_collection_search_resource_type(source_record, request_url)
    query_names = {
        name.lower()
        for name, _value in urllib.parse.parse_qsl(
            urllib.parse.urlsplit(request_url).query,
            keep_blank_values=True,
        )
    }
    if (
        api_base != API_BASE
        or resource_type not in directory.CIGNA_EXPECTED_NONEMPTY_RESOURCES
        or "_lastupdated" in query_names
        or directory.FHIR_CONTINUATION_QUERY_NAMES.intersection(query_names)
    ):
        return ()
    return directory.CIGNA_EMPTY_COLLECTION_RETRY_DELAYS_SECONDS


def is_oversized_page_outcome(
    directory,
    source_record: Mapping[str, Any],
    candidate_url: str,
    fetch_result: tuple[int | None, Any, str | None, int],
) -> bool:
    """Detect Cigna HTTP-200 OperationOutcome on `_count > 75` collection starts."""
    if not is_source(directory, source_record) or directory._has_fhir_continuation_query(candidate_url):
        return False
    if fetch_result[2] != directory.RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR:
        return False
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(candidate_url).query, keep_blank_values=True))
    try:
        requested_count = int(query_by_name.get("_count") or 0)
    except ValueError:
        return False
    return requested_count > FALLBACK_PAGE_COUNT


def checkpoint_start_hash(resource_type: str, start_url: str, checkpoint: Mapping[str, Any] | None) -> str:
    """Keep legacy `_count=75` checkpoint identity when resuming active Cigna scans at `_count=100`."""
    current_hash = hashlib.sha256(start_url.encode("utf-8")).hexdigest()
    if not checkpoint or resource_type not in QUANTILE_PARTITION_RESOURCES:
        return current_hash
    upgraded_url = f"{API_BASE}/{resource_type}?_count={PAGE_COUNT_CAPS[resource_type]}"
    legacy_url = f"{API_BASE}/{resource_type}?_count={FALLBACK_PAGE_COUNT}"
    legacy_hash = hashlib.sha256(legacy_url.encode("utf-8")).hexdigest()
    next_url = str(checkpoint.get("next_url") or "")
    has_legacy_cursor = next_url == legacy_url or "_getpages=" in next_url
    if (
        start_url == upgraded_url
        and checkpoint.get("start_url_hash") == legacy_hash
        and checkpoint.get("state") == "active"
        and int(checkpoint.get("rows_processed") or 0) > 0
        and has_legacy_cursor
    ):
        return legacy_hash
    return current_hash


def _has_url_host(raw_url: str | None, expected_host: str, required_path_prefix: str = "") -> bool:
    """Return whether `raw_url` parses to `expected_host` and an optional path prefix."""
    text = (raw_url or "").strip()
    if not text:
        return False
    candidate = text if "://" in text else f"https://{text}"
    parsed = urllib.parse.urlsplit(candidate)
    if (parsed.hostname or "").lower() != expected_host.lower():
        return False
    if required_path_prefix and not (parsed.path or "").lower().startswith(required_path_prefix.lower()):
        return False
    return True


def provider_directory_override(directory, seed_row_by_field: Mapping[str, Any]) -> dict[str, Any] | None:
    """Resolve Cigna seed entries to the public R4 Provider Directory API base."""
    api_base = directory._canonical_base(seed_row_by_field.get("api_base"))
    org_name = (directory._clean_text(seed_row_by_field.get("org_name")) or "").lower()
    portal_url = directory._clean_text(seed_row_by_field.get("portal_url"))
    source_url = directory._clean_text(seed_row_by_field.get("source_url"))
    availity_path = "/availity/public-fhir/fhir/v1/cigna/r4"
    is_availity_cigna = _has_url_host(api_base, "apps.availity.com", availity_path)
    should_override = (
        api_base == API_BASE
        or is_availity_cigna
        or _has_url_host(api_base, "fhir.cigna.com", "/providerdirectory")
        or (
            "cigna" in org_name
            and (_has_url_host(portal_url, "fhir.cigna.com") or _has_url_host(source_url, "fhir.cigna.com"))
        )
    )
    if not should_override:
        return None
    return {
        "api_base": API_BASE,
        "canonical_api_base": API_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "endpoints": directory._source_override_endpoint_fields(API_BASE),
        "metadata": {
            "provider_directory_override": "cigna_public_providerdirectory",
            "provider_directory_override_reason": (
                "Cigna publishes public R4 Provider Directory metadata and resources at fhir.cigna.com; "
                "upstream seed rows can point at Availity non-FHIR/onboarding paths."
            ),
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": API_BASE,
            "provider_directory_expected_nonempty_resources": sorted(directory.CIGNA_EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_supported_resources": list(directory.DEFAULT_RESOURCES),
        },
    }


def should_use_partition_scan(
    directory, source_record: Mapping[str, Any], resource_type: str, resume_state: Any
) -> bool:
    """Decide whether a Cigna resource uses partitioned/bidirectional scanning."""
    if not is_source(directory, source_record) or resource_type not in PARTITIONED_RESOURCES:
        return False
    completeness_by_key = dict(resume_state.completeness) if resume_state and resume_state.completeness else {}
    if PARTITION_PLAN_KEY in completeness_by_key:
        return True
    if resume_state is not None and resume_state.resumed and resume_state.pages_processed > 0:
        return False
    env_override = os.getenv(PARTITION_ENABLED_ENV, "").strip().lower()
    if env_override in _TRUE_VALUES:
        return True
    if env_override in _FALSE_VALUES:
        return False
    return directory.source_proxy.selected_run(directory, source_record) is not None


def format_utc_instant(instant: datetime.datetime) -> str:
    """Format an aware datetime as exact microsecond UTC ISO-8601 (`Z`)."""
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("cigna_instant_requires_timezone")
    utc = instant.astimezone(datetime.UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_utc_instant(raw: Any) -> datetime.datetime | None:
    """Parse an ISO-8601 FHIR `meta.lastUpdated` instant into UTC, or None if unusable."""
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.datetime.fromisoformat(text)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(datetime.UTC)
    except ValueError, OverflowError:
        return None


def compute_quantile_cutpoints(
    timestamps: Sequence[datetime.datetime],
    target_slices: int,
) -> list[str]:
    """Compute strictly increasing microsecond UTC quantile cutpoints for disjoint half-open slices."""
    if target_slices < 2 or len(timestamps) < 2:
        return []
    ordered_instants = sorted(instant.astimezone(datetime.UTC) for instant in timestamps)
    if ordered_instants[0] == ordered_instants[-1]:
        return []
    cutpoints: list[str] = []
    seen_cutpoints: set[str] = set()
    sample_count = len(ordered_instants)
    for bucket in range(1, target_slices):
        index = (bucket * sample_count) // target_slices
        if index <= 0 or index >= sample_count:
            continue
        formatted = format_utc_instant(ordered_instants[index])
        if formatted not in seen_cutpoints:
            seen_cutpoints.add(formatted)
            cutpoints.append(formatted)
    return cutpoints


def build_slice_definitions(cutpoints: Sequence[str]) -> list[dict[str, str | None]]:
    """Build contiguous disjoint half-open slices covering `(-inf, +inf)`."""
    if not cutpoints:
        return [{"id": "s00", "lo": None, "hi": None}]
    normalized_cutpoints: list[str] = []
    previous: datetime.datetime | None = None
    for raw in cutpoints:
        parsed = parse_utc_instant(raw)
        if parsed is None:
            raise ValueError("cigna_partition_cutpoint_invalid")
        if previous is not None and parsed <= previous:
            raise ValueError("cigna_partition_cutpoints_not_strictly_increasing")
        previous = parsed
        normalized_cutpoints.append(format_utc_instant(parsed))
    slices: list[dict[str, str | None]] = [{"id": "s00", "lo": None, "hi": normalized_cutpoints[0]}]
    for index in range(len(normalized_cutpoints) - 1):
        slices.append(
            {
                "id": f"s{index + 1:02d}",
                "lo": normalized_cutpoints[index],
                "hi": normalized_cutpoints[index + 1],
            }
        )
    slices.append({"id": f"s{len(normalized_cutpoints):02d}", "lo": normalized_cutpoints[-1], "hi": None})
    return slices


def slice_start_url(
    resource_type: str,
    lo: str | None,
    hi: str | None,
    page_count: int,
    *,
    descending: bool = False,
) -> str:
    """Build a canonical Cigna search URL for one half-open `_lastUpdated` slice and sort arm."""
    params: list[tuple[str, str]] = []
    if lo is not None:
        params.append(("_lastUpdated", f"ge{lo}"))
    if hi is not None:
        params.append(("_lastUpdated", f"lt{hi}"))
    params.append(("_sort", "-_id" if descending else "_id"))
    params.append(("_count", str(page_count)))
    return f"{API_BASE}/{resource_type}?{urllib.parse.urlencode(params)}"


def tail_sweep_start_url(resource_type: str, since_iso: str, page_count: int) -> str:
    """Build the post-scan tail-sweep URL catching records modified during acquisition."""
    params = [("_lastUpdated", f"ge{since_iso}"), ("_count", str(page_count))]
    return f"{API_BASE}/{resource_type}?{urllib.parse.urlencode(params)}"


def next_link(bundle: Mapping[str, Any], current_url: str, resource_type: str | None = None) -> str | None:
    """Extract and validate a same-origin, same-resource FHIR `next` continuation URL."""
    links = bundle.get("link")
    if not isinstance(links, list):
        return None
    raw_next: str | None = None
    for link_entry in links:
        if isinstance(link_entry, Mapping) and link_entry.get("relation") == "next":
            candidate = link_entry.get("url")
            if not isinstance(candidate, str) or not candidate.strip():
                raise ValueError("cigna_next_link_blank")
            raw_next = candidate.strip()
            break
    if raw_next is None:
        return None
    resolved = urllib.parse.urljoin(current_url, raw_next)
    parsed_resolved = urllib.parse.urlsplit(resolved)
    parsed_base = urllib.parse.urlsplit(API_BASE)
    base_path = parsed_base.path.rstrip("/")
    resolved_path = parsed_resolved.path.rstrip("/")
    allowed_paths = {base_path, f"{base_path}/{resource_type}"} if resource_type else None
    is_allowed_path = (
        resolved_path in allowed_paths
        if allowed_paths is not None
        else (resolved_path == base_path or parsed_resolved.path.startswith(base_path + "/"))
    )
    if (
        parsed_resolved.scheme != parsed_base.scheme
        or parsed_resolved.netloc.lower() != parsed_base.netloc.lower()
        or not is_allowed_path
    ):
        raise ValueError("cigna_next_link_out_of_scope")
    return resolved


def validate_sorted_page_ids(
    entries: Sequence[Mapping[str, Any]],
    resource_type: str,
    previous_id: str | None,
    *,
    descending: bool,
) -> tuple[str | None, str | None, bool]:
    """Verify strict monotonic `_id` order within and across pages for bidirectional crossing."""
    first_id: str | None = None
    last_id: str | None = None
    prev = previous_id
    for entry in entries:
        resource = entry.get("resource") if isinstance(entry, Mapping) else None
        if not isinstance(resource, Mapping) or resource.get("resourceType") != resource_type:
            continue
        rid = resource.get("id")
        if not isinstance(rid, str) or not rid:
            return first_id, last_id, False
        if first_id is None:
            first_id = rid
        if prev is not None and ((descending and not (rid < prev)) or (not descending and not (rid > prev))):
            return first_id, last_id, False
        prev = rid
        last_id = rid
    return first_id, last_id, True


def _validate_arm(raw_arm: Any) -> dict[str, Any]:
    """Validate one persisted ascending, descending, or tail cursor entry."""
    if not isinstance(raw_arm, dict):
        raise ValueError("cigna_partition_arm_invalid")
    state = raw_arm.get("s")
    if not isinstance(state, str) or state not in _VALID_ARM_STATES:
        raise ValueError("cigna_partition_arm_state_invalid")
    pages, rows, resets = raw_arm.get("p"), raw_arm.get("r"), raw_arm.get("x", 0)
    if any(isinstance(val, bool) or not isinstance(val, int) or val < 0 for val in (pages, rows, resets)):
        raise ValueError("cigna_partition_arm_counts_invalid")
    last_id, next_url = raw_arm.get("l"), raw_arm.get("u")
    if last_id is not None and (not isinstance(last_id, str) or not last_id):
        raise ValueError("cigna_partition_arm_last_id_invalid")
    if next_url is not None and (not isinstance(next_url, str) or not next_url):
        raise ValueError("cigna_partition_arm_next_url_invalid")
    return {"s": state, "p": pages, "r": rows, "l": last_id, "u": next_url, "x": resets}


def _validate_slice_bounds(
    lo: Any,
    hi: Any,
    *,
    is_first: bool,
    is_last: bool,
    previous_hi: str | None,
) -> None:
    """Verify contiguous half-open `[lo, hi)` bounds across adjacent slices."""
    if is_first and lo is not None:
        raise ValueError("cigna_partition_first_slice_unbounded_lo_required")
    if not is_first and lo != previous_hi:
        raise ValueError("cigna_partition_slices_not_contiguous")
    if is_last and hi is not None:
        raise ValueError("cigna_partition_last_slice_unbounded_hi_required")
    if not is_last and hi is None:
        raise ValueError("cigna_partition_interior_slice_hi_required")
    parsed_lo = parse_utc_instant(lo) if lo is not None else None
    parsed_hi = parse_utc_instant(hi) if hi is not None else None
    if lo is not None and parsed_lo is None:
        raise ValueError("cigna_partition_slice_lo_invalid")
    if hi is not None and parsed_hi is None:
        raise ValueError("cigna_partition_slice_hi_invalid")
    if parsed_lo is not None and parsed_hi is not None and parsed_lo >= parsed_hi:
        raise ValueError("cigna_partition_slice_bounds_invalid")


def _validate_slice(
    raw_slice: Any,
    *,
    is_first: bool,
    is_last: bool,
    previous_hi: str | None,
    seen_slice_ids: set[str],
    default_page_count: int,
    page_count_cap: int,
) -> dict[str, Any]:
    """Validate one persisted Cigna slice entry and its bidirectional arms."""
    if not isinstance(raw_slice, dict):
        raise ValueError("cigna_partition_slice_invalid")
    slice_id = raw_slice.get("id")
    if not isinstance(slice_id, str) or not slice_id or slice_id in seen_slice_ids:
        raise ValueError("cigna_partition_slice_id_invalid")
    seen_slice_ids.add(slice_id)
    lo, hi = raw_slice.get("lo"), raw_slice.get("hi")
    _validate_slice_bounds(lo, hi, is_first=is_first, is_last=is_last, previous_hi=previous_hi)
    slice_state = raw_slice.get("s")
    if not isinstance(slice_state, str) or slice_state not in _VALID_SLICE_STATES:
        raise ValueError("cigna_partition_slice_state_invalid")
    slice_pc = raw_slice.get("pc", default_page_count)
    if isinstance(slice_pc, bool) or not isinstance(slice_pc, int) or not 1 <= slice_pc <= page_count_cap:
        raise ValueError("cigna_partition_slice_page_count_invalid")
    is_monotonic = raw_slice.get("mono", True)
    if type(is_monotonic) is not bool:
        raise ValueError("cigna_partition_slice_mono_invalid")
    validated_asc = _validate_arm(raw_slice.get("asc"))
    validated_desc = _validate_arm(raw_slice.get("desc"))
    if slice_state == "c" and (validated_asc["s"] != "c" or validated_desc["s"] != "c"):
        raise ValueError("cigna_partition_completed_slice_arms_incomplete")
    return {
        "id": slice_id,
        "lo": lo,
        "hi": hi,
        "s": slice_state,
        "pc": slice_pc,
        "mono": is_monotonic,
        "asc": validated_asc,
        "desc": validated_desc,
    }


def _validate_tail(raw_tail: Any) -> dict[str, Any] | None:
    """Validate the optional post-scan tail-sweep checkpoint entry."""
    if raw_tail is None:
        return None
    if not isinstance(raw_tail, dict):
        raise ValueError("cigna_partition_tail_invalid")
    since = raw_tail.get("since")
    if not isinstance(since, str) or parse_utc_instant(since) is None:
        raise ValueError("cigna_partition_tail_since_invalid")
    return {"since": since, **_validate_arm(raw_tail)}


def validate_plan(raw_plan: Any, resource_type: str, page_count_cap: int) -> dict[str, Any]:
    """Validate a persisted Cigna partitioned/bidirectional plan before resume."""
    if not isinstance(raw_plan, dict):
        raise ValueError("cigna_partition_plan_invalid")
    if raw_plan.get("version") != 1 or raw_plan.get("resource") != resource_type:
        raise ValueError("cigna_partition_plan_header_invalid")
    page_count = raw_plan.get("page_count")
    if isinstance(page_count, bool) or not isinstance(page_count, int) or not 1 <= page_count <= page_count_cap:
        raise ValueError("cigna_partition_plan_page_count_invalid")
    mode = raw_plan.get("mode")
    if not isinstance(mode, str) or mode not in {"quantile_bidirectional", "bidirectional"}:
        raise ValueError("cigna_partition_plan_mode_invalid")
    raw_slices = raw_plan.get("slices")
    if not isinstance(raw_slices, list) or not raw_slices:
        raise ValueError("cigna_partition_plan_slices_invalid")
    validated_slices: list[dict[str, Any]] = []
    seen_slice_ids: set[str] = set()
    previous_hi: str | None = None
    for index, raw_slice in enumerate(raw_slices):
        validated_slice = _validate_slice(
            raw_slice,
            is_first=(index == 0),
            is_last=(index == len(raw_slices) - 1),
            previous_hi=previous_hi,
            seen_slice_ids=seen_slice_ids,
            default_page_count=page_count,
            page_count_cap=page_count_cap,
        )
        previous_hi = validated_slice["hi"]
        validated_slices.append(validated_slice)
    validated_tail_by_field = _validate_tail(raw_plan.get("tail"))
    return {
        "version": 1,
        "resource": resource_type,
        "mode": mode,
        "page_count": page_count,
        "slices": validated_slices,
        "tail": validated_tail_by_field,
    }
