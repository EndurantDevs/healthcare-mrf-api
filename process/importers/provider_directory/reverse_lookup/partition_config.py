# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source resource page counts, last-updated partition config, and start URL helpers."""

from __future__ import annotations

import datetime
import urllib.parse
from typing import Any

from process import provider_directory_anthem as anthem
from process import provider_directory_capped_partition as capped_partition
from process import provider_directory_leaf_census as leaf_census
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES, LastUpdatedPartitionConfig
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_time_partition import PartitionPlan, PartitionPlanError, parse_utc_instant

__all__ = (
    "PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON",
    "_aetna_medicaid_targeted_search_error",
    "_assert_resource_acquisition_allowed",
    "_bounded_page_count",
    "_build_partition_config",
    "_has_partition_configs_for_resources",
    "_is_aetna_medicaid_targeted_search",
    "_is_aetna_medicaid_targeted_source",
    "_last_updated_partition_config",
    "_last_updated_partition_resource_configs",
    "_max_page_count",
    "_metadata_resource_page_count_cap",
    "_partition_boundary_precision_value",
    "_partition_ceiling_value",
    "_partition_end_value",
    "_partition_maximum_pages",
    "_partition_page_count",
    "_partition_volatile_paths",
    "_partition_width_value",
    "_positive_int",
    "_resource_acquisition_blocked_reason",
    "_resource_start_url",
    "_source_coverage_mode",
    "_source_full_refresh_page_count",
    "_source_fully_enumerable_resource_types",
    "_source_pagination_start_url",
    "_source_resource_page_count",
    "_source_resource_timeout",
    "_source_supported_resource_types",
    "_url_with_count",
)

PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON = "coverage_mode_probe_only"


def _max_page_count() -> int:
    return max(1, monolith_attr("DEFAULT_MAX_PAGE_COUNT"))


def _bounded_page_count(page_count: int) -> int:
    return max(1, min(int(page_count or 1), monolith_override("_max_page_count", _max_page_count)()))


def _positive_int(value: Any) -> int | None:
    try:
        number = int(value)
    except TypeError, ValueError:
        return None
    return number if number > 0 else None


def _metadata_resource_page_count_cap(source: dict[str, Any], resource_type: str) -> int | None:
    positive_int = monolith_override("_positive_int", _positive_int)
    metadata = monolith_attr("_source_metadata")(source)
    raw_caps = metadata.get("provider_directory_resource_page_count_caps") or metadata.get(
        "provider_directory_page_count_caps"
    )
    if isinstance(raw_caps, dict):
        for key in (resource_type, resource_type.lower()):
            if key in raw_caps and (cap := positive_int(raw_caps.get(key))):
                return cap
    raw_resource = metadata.get("provider_directory_resource_page_count_cap")
    if isinstance(raw_resource, dict):
        for key in (resource_type, resource_type.lower()):
            if key in raw_resource and (cap := positive_int(raw_resource.get(key))):
                return cap
    return None


def _source_resource_page_count(source: dict[str, Any], resource_type: str, page_count: int) -> int:
    bounded_count = monolith_override("_bounded_page_count", _bounded_page_count)(page_count)
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    hard_cap = monolith_attr("PROVIDER_DIRECTORY_RESOURCE_PAGE_COUNT_CAPS").get((api_base or "", resource_type))
    metadata_cap = monolith_override("_metadata_resource_page_count_cap", _metadata_resource_page_count_cap)(
        source, resource_type
    )
    anthem_mod = monolith_override("anthem", anthem)
    if api_base == anthem_mod.API_BASE and resource_type == "PractitionerRole" and metadata_cap == 500:
        metadata_cap = anthem_mod.PAGE_COUNT_CAPS[resource_type]
    caps = [cap for cap in (hard_cap, metadata_cap) if cap]
    if not caps:
        return bounded_count
    return max(1, min(bounded_count, min(caps)))


def _source_full_refresh_page_count(
    source: dict[str, Any],
    page_count: int,
    per_resource_limit: int,
    page_limit: int,
) -> int:
    if per_resource_limit > 0 or page_limit > 0:
        return page_count
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    preferred_count = monolith_attr("PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE").get(api_base or "")
    if monolith_attr("_is_amerihealth_caritas_provider_api_base")(api_base):
        preferred_count = 250
    if not preferred_count:
        return page_count
    return max(page_count, monolith_override("_bounded_page_count", _bounded_page_count)(preferred_count))


def _source_resource_timeout(source: dict[str, Any], resource_type: str, timeout: int) -> int:
    base_timeout = max(int(timeout or 0), 1)
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    min_timeout = monolith_attr("SOURCE_RESOURCE_TIMEOUT_MIN_SECONDS").get((api_base or "", resource_type))
    if min_timeout is None:
        return base_timeout
    return max(base_timeout, min_timeout)


def _source_supported_resource_types(source: dict[str, Any]) -> set[str] | None:
    configured_resources = monolith_attr("_source_metadata")(source).get("provider_directory_supported_resources")
    if not isinstance(configured_resources, list):
        api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
        if api_base == monolith_attr("MAINE_PROVIDER_DIRECTORY_BASE"):
            return set(monolith_attr("MAINE_SUPPORTED_RESOURCES"))
        return None
    clean_text = monolith_attr("_clean_text")
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    return {
        resource_type
        for resource_type in (clean_text(value) for value in configured_resources)
        if resource_type in default_resources
    }


def _source_fully_enumerable_resource_types(
    source: dict[str, Any],
) -> set[str] | None:
    configured_resources = monolith_attr("_source_metadata")(source).get(
        "provider_directory_fully_enumerable_resources"
    )
    if not isinstance(configured_resources, list):
        return None
    clean_text = monolith_attr("_clean_text")
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    return {
        resource_type
        for resource_type in (clean_text(value) for value in configured_resources)
        if resource_type in default_resources
    }


def _source_coverage_mode(source: dict[str, Any]) -> str | None:
    return monolith_attr("_clean_text")(
        monolith_attr("_source_metadata")(source).get("provider_directory_coverage_mode")
    )


def _last_updated_partition_resource_configs(
    source: dict[str, Any],
) -> dict[str, Any]:
    raw_config = monolith_attr("_source_metadata")(source).get(monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY"))
    if not isinstance(raw_config, dict) or raw_config.get("enabled") is not True:
        return {}
    resources = raw_config.get("resources")
    return dict(resources) if isinstance(resources, dict) else {}


def _partition_end_value(
    configured_end: Any,
) -> tuple[datetime.datetime | None, str]:
    if configured_end == "resolved_now":
        return None, "resolved_now"
    return monolith_override("parse_utc_instant", parse_utc_instant)(configured_end), "fixed"


def _partition_ceiling_value(raw_ceiling: Any) -> int:
    if isinstance(raw_ceiling, bool) or not isinstance(raw_ceiling, int) or raw_ceiling <= 0:
        raise ValueError("ceiling_must_be_positive_integer")
    return raw_ceiling


def _partition_width_value(raw_seconds: Any) -> datetime.timedelta:
    if isinstance(raw_seconds, bool) or not isinstance(raw_seconds, (int, float)) or raw_seconds <= 0:
        raise ValueError("minimum_width_seconds_must_be_positive")
    return datetime.timedelta(seconds=raw_seconds)


def _partition_boundary_precision_value(raw_seconds: Any) -> datetime.timedelta:
    if raw_seconds is None:
        return datetime.timedelta(microseconds=1)
    return monolith_override("_partition_width_value", _partition_width_value)(raw_seconds)


def _partition_page_count(raw_page_count: Any, ceiling: int) -> int:
    if (
        isinstance(raw_page_count, bool)
        or not isinstance(raw_page_count, int)
        or raw_page_count <= 0
        or raw_page_count > ceiling
    ):
        raise ValueError("page_count_must_be_positive_and_at_most_ceiling")
    return raw_page_count


def _partition_maximum_pages(
    raw_maximum_pages: Any,
    ceiling: int,
) -> int | None:
    if raw_maximum_pages is None:
        return None
    if (
        isinstance(raw_maximum_pages, bool)
        or not isinstance(raw_maximum_pages, int)
        or raw_maximum_pages <= 0
        or raw_maximum_pages > ceiling
    ):
        raise ValueError("maximum_pages_per_window_invalid")
    return raw_maximum_pages


def _partition_volatile_paths(raw_paths: Any) -> tuple[str, ...]:
    if not isinstance(raw_paths, list) or not all(isinstance(path, str) for path in raw_paths):
        raise ValueError("volatile_metadata_paths_must_be_string_list")
    return tuple(raw_paths)


def _build_partition_config(
    resource_settings: dict[str, Any],
) -> LastUpdatedPartitionConfig:
    partition_start = monolith_override("parse_utc_instant", parse_utc_instant)(resource_settings["start"])
    partition_end, end_mode = monolith_override("_partition_end_value", _partition_end_value)(resource_settings["end"])
    ceiling = monolith_override("_partition_ceiling_value", _partition_ceiling_value)(resource_settings["ceiling"])
    minimum_width = monolith_override("_partition_width_value", _partition_width_value)(
        resource_settings["minimum_width_seconds"]
    )
    boundary_precision = monolith_override("_partition_boundary_precision_value", _partition_boundary_precision_value)(
        resource_settings.get("boundary_precision_seconds")
    )
    page_count = monolith_override("_partition_page_count", _partition_page_count)(
        resource_settings.get("page_count", min(100, ceiling)),
        ceiling,
    )
    volatile_paths = monolith_override("_partition_volatile_paths", _partition_volatile_paths)(
        resource_settings.get("volatile_metadata_paths", [])
    )
    maximum_pages = monolith_override("_partition_maximum_pages", _partition_maximum_pages)(
        resource_settings.get("maximum_pages_per_window"),
        ceiling,
    )
    if partition_end is not None and partition_start >= partition_end:
        raise ValueError("start_must_precede_end")
    partition_config = LastUpdatedPartitionConfig(
        start=partition_start,
        end=partition_end,
        end_mode=end_mode,
        ceiling=ceiling,
        minimum_width=minimum_width,
        boundary_precision=boundary_precision,
        page_count=page_count,
        volatile_metadata_paths=volatile_paths,
        maximum_pages_per_window=maximum_pages,
        versioned_search_limit=monolith_override("capped_partition", capped_partition).search_limit(
            resource_settings, ceiling
        ),
        census_mode=monolith_override("leaf_census", leaf_census).mode(resource_settings),
    )
    validation_end = partition_end or (partition_start + minimum_width)
    monolith_override("PartitionPlan", PartitionPlan).create(
        partition_start,
        validation_end,
        ceiling=ceiling,
        minimum_width=minimum_width,
        volatile_metadata_paths=volatile_paths,
        boundary_precision=boundary_precision,
    )
    return partition_config


def _last_updated_partition_config(
    source_record: dict[str, Any],
    resource_type: str,
) -> tuple[LastUpdatedPartitionConfig | None, str | None]:
    resource_settings = monolith_override(
        "_last_updated_partition_resource_configs", _last_updated_partition_resource_configs
    )(source_record).get(resource_type)
    if resource_settings is None:
        return None, "resource_not_opted_in"
    if not isinstance(resource_settings, dict):
        return None, "resource_config_not_object"
    plan_error_cls = monolith_override("PartitionPlanError", PartitionPlanError)
    try:
        partition_config = monolith_override("_build_partition_config", _build_partition_config)(resource_settings)
    except (KeyError, TypeError, ValueError, plan_error_cls) as exc:
        detail = str(exc) or type(exc).__name__
        return None, f"invalid_config:{detail}"
    return partition_config, None


def _has_partition_configs_for_resources(
    source_record: dict[str, Any],
    requested_resource_types: list[str] | tuple[str, ...] | None,
) -> bool:
    if not requested_resource_types:
        return False
    config_fn = monolith_override("_last_updated_partition_config", _last_updated_partition_config)
    return all(config_fn(source_record, resource_type)[0] is not None for resource_type in requested_resource_types)


def _resource_acquisition_blocked_reason(
    source_record: dict[str, Any],
    requested_resource_types: list[str] | tuple[str, ...] | None = None,
) -> str | None:
    """Return the catalog safety reason that forbids generic resource import."""
    return monolith_override("source_selection", source_selection).acquisition_blocked_reason(
        monolith_module(),
        source_record,
        requested_resource_types,
    )


def _assert_resource_acquisition_allowed(
    source: dict[str, Any],
    requested_resource_types: list[str] | tuple[str, ...] | None = None,
) -> None:
    blocked_reason = monolith_override("_resource_acquisition_blocked_reason", _resource_acquisition_blocked_reason)(
        source,
        requested_resource_types,
    )
    if blocked_reason is None:
        return
    source_id = monolith_attr("_clean_text")(source.get("source_id")) or "unknown-source"
    raise RuntimeError(f"provider_directory_resource_acquisition_blocked:{source_id}:{blocked_reason}")


def _is_aetna_medicaid_targeted_source(source: dict[str, Any]) -> bool:
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    coverage_mode = monolith_override("_source_coverage_mode", _source_coverage_mode)(source)
    return api_base == monolith_attr("AETNA_PROVIDER_DIRECTORY_BASE") and coverage_mode == "targeted"


def _is_aetna_medicaid_targeted_search(search_url: str) -> bool:
    parsed_url = urllib.parse.urlsplit(search_url)
    query_names = {
        query_name.lower().split(":", 1)[0]
        for query_name, _query_value in urllib.parse.parse_qsl(
            parsed_url.query,
            keep_blank_values=True,
        )
    }
    has_npi = bool({"identifier", "npi"}.intersection(query_names))
    has_name = bool({"name", "family", "given"}.intersection(query_names))
    has_location = bool(
        {
            "location",
            "address",
            "address-city",
            "address-state",
            "address-postalcode",
        }.intersection(query_names)
    )
    return has_npi or (has_name and has_location)


def _aetna_medicaid_targeted_search_error(
    source: dict[str, Any],
    search_urls: list[str],
) -> str | None:
    if not monolith_override("_is_aetna_medicaid_targeted_source", _is_aetna_medicaid_targeted_source)(source):
        return None
    targeted_search = monolith_override("_is_aetna_medicaid_targeted_search", _is_aetna_medicaid_targeted_search)
    if search_urls and all(targeted_search(search_url) for search_url in search_urls):
        return None
    return monolith_attr("AETNA_MEDICAID_TARGETED_QUERY_REQUIRED_ERROR")


def _url_with_count(url: str, page_count: int) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_items = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    if not any(key == "_count" for key, _value in query_items):
        bounded = monolith_override("_bounded_page_count", _bounded_page_count)(page_count)
        query_items.append(("_count", str(bounded)))
    query = urllib.parse.urlencode(query_items, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def _source_pagination_start_url(source: dict[str, Any], url: str) -> str:
    return monolith_override("source_selection", source_selection).pagination_start_url(
        monolith_module(),
        source,
        url,
    )


def _resource_start_url(source_record: dict[str, Any], resource_type: str, *, page_count: int) -> str | None:
    supported_resource_types = monolith_override("_source_supported_resource_types", _source_supported_resource_types)(
        source_record
    )
    if supported_resource_types is not None and resource_type not in supported_resource_types:
        return None
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base == monolith_attr("INDEPENDENCE_PROVIDER_DIRECTORY_BASE") and resource_type == "Endpoint":
        return f"{api_base}/Endpoint"
    resource_page_count = monolith_override("_source_resource_page_count", _source_resource_page_count)(
        source_record, resource_type, page_count
    )
    endpoint_field = monolith_attr("RESOURCE_ENDPOINT_FIELDS").get(resource_type)
    endpoint = monolith_attr("_clean_text")(source_record.get(endpoint_field)) if endpoint_field else None
    is_placeholder = monolith_attr("_is_placeholder_url")
    anthem_mod = monolith_override("anthem", anthem)
    if api_base == anthem_mod.API_BASE:
        return anthem_mod.start_url(
            resource_type, resource_page_count, endpoint if endpoint and not is_placeholder(endpoint) else None
        )
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    if census_contract is not None:
        return (
            census_contract.start_url(resource_type, resource_page_count)
            if resource_type in census_contract.resources
            else None
        )
    url_with_count = monolith_override("_url_with_count", _url_with_count)
    start_url_fn = monolith_override("_source_pagination_start_url", _source_pagination_start_url)
    if endpoint and not is_placeholder(endpoint):
        parsed = urllib.parse.urlsplit(endpoint)
        if parsed.scheme and parsed.netloc:
            return start_url_fn(source_record, url_with_count(endpoint, resource_page_count))
        if api_base:
            joined = urllib.parse.urljoin(api_base.rstrip("/") + "/", endpoint)
            return start_url_fn(source_record, url_with_count(joined, resource_page_count))
    if not api_base:
        return None
    return start_url_fn(source_record, url_with_count(f"{api_base}/{resource_type}", resource_page_count))
