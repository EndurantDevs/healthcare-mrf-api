# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bundle parsing, synthetic pagination, and FHIR next-URL resolution helpers."""

from __future__ import annotations

import datetime
import hashlib
import json
import urllib.parse
from collections.abc import Mapping
from typing import Any

from process import provider_directory_anthem as anthem
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_molina as molina
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination.urls import (
    DEFAULT_RESOURCES,
    IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
    _resolved_current_version_census_page_url,
    _resolved_idaho_medicaid_next_url,
    _resolved_molina_next_url,
    _synthetic_position_resume_guard,
    _validated_offset_pagination_parts,
)
from process.provider_directory_fetch_types import PaginationResumeState
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_subset_completion import canonical_sha256 as subset_canonical_sha256

__all__ = (
    "_bundle_entries",
    "_current_version_census_bundle_error",
    "_current_version_census_next_link",
    "_fhir_collection_search_resource_type",
    "_is_bundle_payload",
    "_is_trusted_fhir_pagination_url",
    "_next_link",
    "_pagination_allowed_hosts",
    "_pagination_host_key",
    "_parsed_current_version_census_entries",
    "_resolved_aetna_commercial_next_url",
    "_resolved_fhir_next_url",
    "_resolved_offset_next_url",
    "_rest_bundle_acquisition",
    "_source_semantic_projection_as_of",
    "_synthetic_offset_pagination_next_url",
    "_synthetic_position_page_identity",
    "_synthetic_position_resume_guard_error",
    "_synthetic_skip_pagination_next_url",
)


def _fhir_collection_search_resource_type(
    source_record: dict[str, Any],
    request_url: str,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if not api_base or not monolith_attr("_is_url_within_api_base")(request_url, api_base):
        return None
    base_path = urllib.parse.urlsplit(api_base).path.rstrip("/")
    request_path = urllib.parse.urlsplit(request_url).path.rstrip("/")
    relative_path = request_path[len(base_path) :].strip("/")
    default_resources = monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    return relative_path if relative_path in default_resources else None


def _is_bundle_payload(payload: dict[str, Any] | None) -> bool:
    if not isinstance(payload, dict):
        return False
    if payload.get("resourceType") == "Bundle":
        return True
    # Aetna's /providerdirectorydata search responses are Bundle-shaped but can
    # omit the top-level resourceType while still including entry/link/type.
    return isinstance(payload.get("entry"), list) and isinstance(payload.get("link"), list)


def _bundle_entries(payload: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not monolith_override("_is_bundle_payload", _is_bundle_payload)(payload):
        return []
    assert payload is not None
    entries = []
    for entry in payload.get("entry") or []:
        if isinstance(entry, dict) and isinstance(entry.get("resource"), dict):
            entries.append(entry)
    return entries


def _source_semantic_projection_as_of(
    source_record: Mapping[str, Any] | None,
) -> datetime.date | None:
    """Return the immutable root-scoped derived-field date."""
    if source_record is None:
        return None
    raw_value = source_record.get("_semantic_projection_as_of")
    if raw_value is None:
        return None
    if isinstance(raw_value, datetime.date):
        return raw_value
    if not isinstance(raw_value, str):
        raise ValueError("provider_directory_semantic_projection_as_of_invalid")
    try:
        projection_date = datetime.date.fromisoformat(raw_value)
    except ValueError as error:
        raise ValueError("provider_directory_semantic_projection_as_of_invalid") from error
    if projection_date.isoformat() != raw_value:
        raise ValueError("provider_directory_semantic_projection_as_of_invalid")
    return projection_date


def _rest_bundle_acquisition(
    entry: dict[str, Any],
    fetch_url: str,
    source_record: Mapping[str, Any] | None = None,
) -> Any:
    return monolith_attr("FHIRAcquisitionContext")(
        self_url=monolith_attr("_clean_text")(entry.get("fullUrl")),
        fetch_url=fetch_url,
        fetch_mode="rest_bundle",
        semantic_projection_as_of=monolith_override(
            "_source_semantic_projection_as_of", _source_semantic_projection_as_of
        )(source_record),
    )


def _next_link(payload: dict[str, Any] | None) -> str | None:
    if not payload:
        return None
    clean_text = monolith_attr("_clean_text")
    for link in payload.get("link") or []:
        if isinstance(link, dict) and link.get("relation") == "next":
            return clean_text(link.get("url"))
    return None


_current_version_census_next_link = fhir_response.strict_search_next_link
_current_version_census_bundle_error = fhir_response.strict_search_bundle_error


def _parsed_current_version_census_entries(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    entries: list[dict[str, Any]],
    request_url: str,
    run_id: str | None,
    *,
    normalize_location_contacts: bool,
) -> list[tuple[type, dict[str, Any]]]:
    """Parse one complete reviewed traversal page before persistence."""
    parsed_entries: list[tuple[type, dict[str, Any]]] = []
    contract = monolith_override("current_version_census_contract", current_version_census_contract)(source_record)
    parse_resource = monolith_attr("parse_fhir_resource")
    clean_text = monolith_attr("_clean_text")
    rest_acquisition = monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)
    subset_sha256 = monolith_override("subset_canonical_sha256", subset_canonical_sha256)
    for entry_by_field in entries:
        raw_resource = entry_by_field["resource"]
        parsed_entry = parse_resource(
            source_record["source_id"],
            raw_resource,
            resource_url=clean_text(entry_by_field.get("fullUrl")),
            acquisition=rest_acquisition(entry_by_field, request_url, source_record),
            run_id=run_id,
            normalize_location_contacts=normalize_location_contacts,
        )
        if not parsed_entry or parsed_entry[0] is not model:
            raise ValueError("provider_directory_current_version_census_resource_parse_failed")
        if contract is not None and contract.is_server_issued_subset_v3:
            parsed_entry[1]["_acquired_resource_sha256"] = subset_sha256(raw_resource)
        parsed_entries.append(parsed_entry)
    return parsed_entries


def _synthetic_skip_pagination_next_url(
    source_record: dict[str, Any],
    current_url: str,
    bundle_entry_count: int,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base not in monolith_attr("FHIR_SYNTHETIC_SKIP_PAGINATION_BASES"):
        raise ValueError("synthetic skip pagination is not configured for source")
    parsed_current = urllib.parse.urlsplit(current_url)
    parsed_base = urllib.parse.urlsplit(api_base)
    query_items = urllib.parse.parse_qsl(parsed_current.query, keep_blank_values=True)
    count_values = [parameter_value for key, parameter_value in query_items if key == "_count"]
    skip_values = [parameter_value for key, parameter_value in query_items if key == "_skip"]
    sort_values = [parameter_value for key, parameter_value in query_items if key == "_sort"]
    is_valid = (
        parsed_current.scheme.lower() == parsed_base.scheme.lower()
        and parsed_current.netloc.lower() == parsed_base.netloc.lower()
        and parsed_current.path.startswith(parsed_base.path.rstrip("/") + "/")
        and not parsed_current.fragment
        and len(count_values) == 1
        and count_values[0].isdigit()
        and int(count_values[0]) > 0
        and len(skip_values) == 1
        and skip_values[0].isdigit()
        and sort_values == ["_id"]
    )
    if not is_valid:
        raise ValueError("invalid synthetic skip pagination URL")
    if bundle_entry_count < int(count_values[0]):
        return None
    next_skip = int(skip_values[0]) + bundle_entry_count
    return monolith_attr("_url_with_replaced_query_item")(current_url, "_skip", str(next_skip))


def _synthetic_offset_pagination_next_url(
    source_record: dict[str, Any],
    current_url: str,
    bundle_entry_count: int,
) -> str | None:
    """Advance Netsmart's stable page index without trusting its next link."""
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if api_base not in monolith_attr("FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES"):
        raise ValueError("synthetic offset pagination is not configured for source")
    parsed_current = urllib.parse.urlsplit(current_url)
    parsed_base = urllib.parse.urlsplit(api_base)
    query_items = urllib.parse.parse_qsl(parsed_current.query, keep_blank_values=True)
    count_values = [parameter_value for key, parameter_value in query_items if key == "_count"]
    offset_values = [parameter_value for key, parameter_value in query_items if key == "_offset"]
    sort_values = [parameter_value for key, parameter_value in query_items if key == "_sort"]
    is_valid = (
        parsed_current.scheme.lower() == parsed_base.scheme.lower()
        and parsed_current.netloc.lower() == parsed_base.netloc.lower()
        and parsed_current.path.startswith(parsed_base.path.rstrip("/") + "/")
        and not parsed_current.fragment
        and len(count_values) == 1
        and count_values[0].isdigit()
        and int(count_values[0]) > 0
        and len(offset_values) == 1
        and offset_values[0].isdigit()
        and sort_values == ["_id"]
    )
    if not is_valid:
        raise ValueError("invalid synthetic offset pagination URL")
    if bundle_entry_count < int(count_values[0]):
        return None
    next_offset = int(offset_values[0]) + 1
    return monolith_attr("_url_with_replaced_query_item")(current_url, "_offset", str(next_offset))


def _synthetic_position_page_identity(
    source_record: dict[str, Any],
    bundle_entries: list[dict[str, Any]],
) -> tuple[tuple[str, ...], str] | None:
    """Return a stable page identity for synthetic skip/offset pagination."""
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    selection_module = monolith_override("source_selection", source_selection)
    if not selection_module.uses_synthetic_position_guard(monolith_module(), api_base):
        return None
    clean_text = monolith_attr("_clean_text")
    resource_identities: list[str] = []
    for entry in bundle_entries:
        resource = entry.get("resource") if isinstance(entry, dict) else None
        if not isinstance(resource, dict):
            continue
        resource_type = clean_text(resource.get("resourceType")) or "Resource"
        resource_id = clean_text(resource.get("id"))
        if resource_id:
            resource_identities.append(f"{resource_type}/{resource_id}")
            continue
        full_url = clean_text(entry.get("fullUrl"))
        if full_url:
            resource_identities.append(f"url:{full_url}")
            continue
        payload_hash = hashlib.sha256(
            json.dumps(resource, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        resource_identities.append(f"payload:{payload_hash}")
    ordered_identities = tuple(resource_identities)
    page_fingerprint = hashlib.sha256(json.dumps(ordered_identities, separators=(",", ":")).encode("utf-8")).hexdigest()
    return ordered_identities, page_fingerprint


def _synthetic_position_resume_guard_error(
    source_record: dict[str, Any],
    resume_state: PaginationResumeState | None,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    selection_module = monolith_override("source_selection", source_selection)
    if not selection_module.uses_synthetic_position_guard(monolith_module(), api_base):
        return None
    bcbs_mn = monolith_override("bcbs_minnesota", bcbs_minnesota)
    if api_base == bcbs_mn.API_BASE and (error := bcbs_mn.resume_error(resume_state)):
        return error
    if (
        resume_state is None
        or not resume_state.resumed
        or (resume_state.pages_processed <= 0 and resume_state.rows_processed <= 0)
    ):
        return None
    _resource_identities, recent_page_fingerprints = monolith_override(
        "_synthetic_position_resume_guard", _synthetic_position_resume_guard
    )(resume_state)
    if not recent_page_fingerprints:
        return "pagination_page_guard_missing"
    return None


def _pagination_host_key(url_or_host: str | None) -> str | None:
    """Use the common HTTPS origin parser."""
    return monolith_override("source_selection", source_selection).pagination_host_key(monolith_module(), url_or_host)


def _pagination_allowed_hosts(
    source_record: dict[str, Any],
    current_url: str,
) -> set[str]:
    """Use the common source policy without changing existing callers."""
    return monolith_override("source_selection", source_selection).pagination_allowed_hosts(
        monolith_module(), source_record, current_url
    )


def _is_trusted_fhir_pagination_url(
    source_record: dict[str, Any],
    current_url: str,
    next_url: str,
) -> bool:
    """Apply the shared source continuation policy."""
    return monolith_override("source_selection", source_selection).is_trusted_fhir_pagination_url(
        monolith_module(), source_record, current_url, next_url
    )


def _resolved_vendor_fhir_next_url(
    source_record: dict[str, Any],
    api_base: str | None,
    current_url: str,
    next_url: str,
) -> str:
    """Resolve vendor-specific continuation links after urljoin normalization."""
    parsed_next = urllib.parse.urlsplit(next_url)
    if api_base in monolith_attr("FHIR_OFFSET_PAGINATION_BASES"):
        return monolith_override("_resolved_offset_next_url", _resolved_offset_next_url)(
            api_base, current_url, next_url
        )
    if api_base == monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE"):
        return monolith_override("_resolved_aetna_commercial_next_url", _resolved_aetna_commercial_next_url)(
            current_url, next_url
        )
    if api_base == monolith_attr("MOLINA_PROVIDER_DIRECTORY_BASE"):
        return monolith_override("_resolved_molina_next_url", _resolved_molina_next_url)(current_url, next_url)
    selection_module = monolith_override("source_selection", source_selection)
    if api_base == selection_module.bcbs_ma.API_BASE:
        return selection_module.bcbs_ma.resolved_next_url(current_url, next_url)
    if api_base == monolith_override("IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE", IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE):
        return monolith_override("_resolved_idaho_medicaid_next_url", _resolved_idaho_medicaid_next_url)(
            current_url, next_url
        )
    hap_base = monolith_attr("HAP_PROVIDER_DIRECTORY_BASE")
    if (
        api_base == hap_base
        and (parsed_next.hostname or "").lower() == monolith_attr("HAP_BLOCKED_PAGINATION_HOST")
        and parsed_next.scheme.lower() == "https"
        and parsed_next.port in {None, 443}
    ):
        public_base = urllib.parse.urlsplit(hap_base)
        next_url = parsed_next._replace(scheme=public_base.scheme, netloc=public_base.netloc).geturl()
    if not monolith_override("_is_trusted_fhir_pagination_url", _is_trusted_fhir_pagination_url)(
        source_record, current_url, next_url
    ):
        raise ValueError("untrusted_pagination_link")
    return next_url


def _resolved_fhir_next_url(
    source_record: dict[str, Any],
    current_url: str,
    next_link: str | None,
    *,
    resource_type: str | None = None,
    page_entry_count: int | None = None,
    pre_total: int | None = None,
) -> str | None:
    """Resolve a source-specific continuation without widening trust."""
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    anthem_module = monolith_override("anthem", anthem)
    if api_base == anthem_module.API_BASE:
        collection = resource_type or urllib.parse.urlsplit(current_url).path.rsplit("/", 1)[-1]
        page_count_cap = monolith_attr("_source_resource_page_count")(
            source_record, collection, monolith_attr("_max_page_count")()
        )
        return anthem_module.next_url(current_url, next_link, collection, page_count_cap, page_entry_count)
    if api_base == monolith_attr("MOLINA_PROVIDER_DIRECTORY_BASE") and resource_type == "HealthcareService":
        return monolith_override("molina", molina).healthcare_service_next_url(current_url, next_link, page_entry_count)
    bcbs_mn = monolith_override("bcbs_minnesota", bcbs_minnesota)
    if api_base == bcbs_mn.API_BASE and resource_type in bcbs_mn.CACHED_RESOURCES:
        page_count = monolith_attr("_source_resource_page_count")(
            source_record, resource_type, monolith_attr("_max_page_count")()
        )
        return bcbs_mn.next_url(current_url, next_link, resource_type, page_count, page_entry_count)
    selection_module = monolith_override("source_selection", source_selection)
    if api_base == selection_module.bcbs_ri.API_BASE:
        return selection_module.bcbs_ri.resolved_next_url(current_url, next_link, resource_type, page_entry_count)
    if not next_link:
        return None
    census_page_url = monolith_override(
        "_resolved_current_version_census_page_url", _resolved_current_version_census_page_url
    )(source_record, current_url, next_link, resource_type, page_entry_count, pre_total)
    if census_page_url is not None:
        return census_page_url
    if (source_next_url := selection_module.resolved_source_next_url(api_base, current_url, next_link)) is not None:
        return source_next_url
    next_url = urllib.parse.urljoin(current_url, next_link)
    return _resolved_vendor_fhir_next_url(source_record, api_base, current_url, next_url)


def _resolved_aetna_commercial_next_url(
    current_url: str,
    next_url: str,
) -> str:
    aetna_data_base = monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE")
    source_map = {"api_base": aetna_data_base, "canonical_api_base": aetna_data_base}
    parsed_current = urllib.parse.urlsplit(current_url)
    parsed_next = urllib.parse.urlsplit(next_url)
    search_resource_type = monolith_override(
        "_fhir_collection_search_resource_type", _fhir_collection_search_resource_type
    )
    current_resource_type = search_resource_type(source_map, current_url)
    next_resource_type = search_resource_type(source_map, next_url)
    next_query_items = urllib.parse.parse_qsl(parsed_next.query, keep_blank_values=True)
    page_tokens = [query_value for query_name, query_value in next_query_items if query_name.lower() == "_page_token"]
    count_values = [query_value for query_name, query_value in next_query_items if query_name.lower() == "_count"]
    is_count_valid = not count_values or (
        len(count_values) == 1 and count_values[0].isdigit() and 1 <= int(count_values[0]) <= 30
    )
    is_allowlisted = (
        current_resource_type in monolith_attr("AETNA_COMMERCIAL_SUPPORTED_RESOURCES")
        and next_resource_type == current_resource_type
        and monolith_attr("_is_url_within_api_base")(next_url, aetna_data_base)
        and parsed_next.path.rstrip("/") == parsed_current.path.rstrip("/")
        and not parsed_next.fragment
        and len(page_tokens) == 1
        and bool(page_tokens[0])
        and is_count_valid
        and all(query_name.lower() in {"_count", "_page_token"} for query_name, _query_value in next_query_items)
    )
    if not is_allowlisted:
        raise ValueError("untrusted_aetna_pagination_link")
    return next_url


def _resolved_offset_next_url(
    api_base: str,
    current_url: str,
    next_url: str,
) -> str:
    canonical_base, parsed_current, next_offset = monolith_override(
        "_validated_offset_pagination_parts", _validated_offset_pagination_parts
    )(api_base, current_url, next_url)
    current_query_items = urllib.parse.parse_qsl(parsed_current.query, keep_blank_values=True)
    current_count = next(
        (count_value for key, count_value in current_query_items if key == "_count"),
        str(monolith_attr("DEFAULT_MAX_PAGE_COUNT")),
    )
    continuation_names = monolith_attr("FHIR_CONTINUATION_QUERY_NAMES")
    preserved_query_items = [
        (key, query_value)
        for key, query_value in current_query_items
        if key.lower() not in continuation_names and key not in {"_count", "_offset", "_sort"}
    ]
    preserved_query_items.extend((("_sort", "_id"), ("_offset", next_offset), ("_count", current_count)))
    return urllib.parse.urlunsplit(
        (
            canonical_base.scheme,
            canonical_base.netloc,
            parsed_current.path,
            urllib.parse.urlencode(preserved_query_items, doseq=True),
            "",
        )
    )
