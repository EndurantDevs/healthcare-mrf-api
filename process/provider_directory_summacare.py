# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SummaCare (SS&C Health / HAPI FHIR R4) public Provider Directory helpers."""

from __future__ import annotations

import logging
import re
import urllib.parse
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "summacare"
SOURCE_ID = "pdfhir_2a5a2cc06f95cb81d17f1c83"
API_BASE = "https://apis.ssctech.com/interop-summa/open/fhir/R4"
DOC_URL = "https://www.summacare.com/legal-and-privacy/interoperability"

RESOURCES = (
    "Organization",
    "Location",
    "OrganizationAffiliation",
    "HealthcareService",
    "InsurancePlan",
    "Practitioner",
    "PractitionerRole",
)
EXPECTED_NONEMPTY_RESOURCES = (
    "Organization",
    "Location",
    "OrganizationAffiliation",
    "HealthcareService",
    "InsurancePlan",
)
PROBE_RESOURCE = "Organization"

PAGE_COUNT = 200
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 5

REFERENCE_CLOSURE_STORAGE_ERROR = "summacare_reference_closure_storage_required"
REFERENCE_FETCH_FAILED_ERROR = "summacare_reference_fetch_failed"

_INTERNAL_HOST_SUFFIX = ".ssnc-corp.cloud"
_INTERNAL_PATH_PREFIX = "/api/summa/fhir/R4"
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_RESOURCE_SET = frozenset(RESOURCES)
_CLOSURE_RESOURCE_TYPES = ("Organization", "Location")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical SummaCare Provider Directory FHIR R4 base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def request_headers() -> dict[str, str]:
    """Return strict FHIR JSON Accept headers so HAPI never serves HTML pretty-print."""
    return {"Accept": "application/fhir+json"}


async def fetch_json(
    directory: Any,
    _source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped SummaCare FHIR JSON with strict application/fhir+json headers."""
    extra_headers_by_name = request_headers()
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
            extra_headers=extra_headers_by_name,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        extra_headers=extra_headers_by_name,
        allow_gzip=True,
    )


def next_page_url(
    directory: Any,
    source_record: dict[str, Any],
    current_url: str,
    bundle_entry_count: int,
) -> str | None:
    """Advance HAPI FHIR _sort=_id&_count=<N>&_offset=<M> without trusting broken internal next links."""
    api_base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != API_BASE:
        raise ValueError("synthetic row offset pagination is not configured for source")
    parsed_current = urllib.parse.urlsplit(current_url)
    parsed_base = urllib.parse.urlsplit(api_base)
    base_prefix = parsed_base.path.rstrip("/") + "/"
    collection_name = (
        parsed_current.path[len(base_prefix) :].rstrip("/") if parsed_current.path.startswith(base_prefix) else ""
    )
    query_pairs = urllib.parse.parse_qsl(parsed_current.query, keep_blank_values=True)
    count_tokens = [param_text for key, param_text in query_pairs if key == "_count"]
    offset_tokens = [param_text for key, param_text in query_pairs if key == "_offset"]
    sort_tokens = [param_text for key, param_text in query_pairs if key == "_sort"]
    is_valid = (
        parsed_current.scheme.lower() == parsed_base.scheme.lower()
        and parsed_current.netloc.lower() == parsed_base.netloc.lower()
        and collection_name in _RESOURCE_SET
        and not parsed_current.fragment
        and len(count_tokens) == 1
        and count_tokens[0].isdigit()
        and int(count_tokens[0]) > 0
        and len(offset_tokens) == 1
        and offset_tokens[0].isdigit()
        and sort_tokens == ["_id"]
    )
    if not is_valid:
        raise ValueError("invalid synthetic row offset pagination URL")
    if bundle_entry_count < int(count_tokens[0]):
        return None
    next_offset = int(offset_tokens[0]) + bundle_entry_count
    return directory._url_with_replaced_query_item(current_url, "_offset", str(next_offset))


def _is_internal_origin_url(parsed_url: urllib.parse.SplitResult) -> bool:
    hostname = (parsed_url.hostname or "").lower()
    if hostname.endswith(_INTERNAL_HOST_SUFFIX):
        return True
    return parsed_url.path.startswith(_INTERNAL_PATH_PREFIX + "/")


def normalize_resource_url(
    resource_url: str | None,
    resource_type: str | None,
    resource_id: str | None,
) -> str | None:
    """Rewrite leaked internal SS&C fullUrl hosts onto the canonical public R4 base."""
    if not isinstance(resource_url, str) or not resource_url.strip():
        return resource_url
    if not resource_type or not resource_id or not _SAFE_RESOURCE_ID_RE.fullmatch(resource_id):
        return resource_url
    parsed_url = urllib.parse.urlsplit(resource_url.strip())
    if not _is_internal_origin_url(parsed_url):
        return resource_url
    segments = [segment for segment in parsed_url.path.split("/") if segment]
    if len(segments) >= 2 and segments[-2] == resource_type and segments[-1] == resource_id:
        return f"{API_BASE}/{resource_type}/{resource_id}"
    return resource_url


def _normalize_organization(resource_by_field: dict[str, Any]) -> dict[str, Any]:
    raw_aliases = resource_by_field.get("alias")
    if not isinstance(raw_aliases, list):
        return resource_by_field
    cleaned_aliases = [
        alias_text.strip() for alias_text in raw_aliases if isinstance(alias_text, str) and alias_text.strip()
    ]
    if cleaned_aliases == raw_aliases:
        return resource_by_field
    return {**resource_by_field, "alias": cleaned_aliases}


def normalize_resource_and_url(
    source_id: str,
    resource_by_field: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Rewrite leaked internal resource URLs and trim padded Organization aliases."""
    if source_id != SOURCE_ID or not isinstance(resource_by_field, dict):
        return resource_by_field, resource_url
    resource_type = resource_by_field.get("resourceType")
    raw_id = resource_by_field.get("id")
    resource_id = raw_id.strip() if isinstance(raw_id, str) else None
    normalized_url = normalize_resource_url(
        resource_url,
        resource_type if isinstance(resource_type, str) else None,
        resource_id,
    )
    if resource_type == "Organization":
        return _normalize_organization(resource_by_field), normalized_url
    return resource_by_field, normalized_url


def _safe_reference_id(reference: Any, expected_type: str) -> str | None:
    if not isinstance(reference, str) or not reference.strip():
        return None
    path_segments = [
        urllib.parse.unquote(segment) for segment in urllib.parse.urlsplit(reference.strip()).path.split("/") if segment
    ]
    expected_lower = expected_type.lower()
    for index, segment in enumerate(path_segments[:-1]):
        if segment.lower() != expected_lower:
            continue
        resource_id = path_segments[index + 1].strip()
        if resource_id not in {"", ".", ".."} and _SAFE_RESOURCE_ID_RE.fullmatch(resource_id):
            return resource_id
    return None


async def _collect_existing_ids(directory: Any, dataset_id: str, resource_type: str) -> set[str]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_ids: set[str] = set()
    async for stored_entry in uhc_scan._stored_rows(directory, dataset_id, resource_type):
        resource_id = directory._clean_text(stored_entry.get("resource_id"))
        if resource_id:
            existing_ids.add(resource_id)
    return existing_ids


async def _missing_reference_ids_by_type(directory: Any, dataset_id: str) -> dict[str, list[str]]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_org_ids = await _collect_existing_ids(directory, dataset_id, "Organization")
    existing_loc_ids = await _collect_existing_ids(directory, dataset_id, "Location")
    referenced_org_ids: set[str] = set()
    referenced_loc_ids: set[str] = set()

    async for affiliation_entry in uhc_scan._stored_rows(directory, dataset_id, "OrganizationAffiliation"):
        for ref in (
            affiliation_entry.get("participating_organization_ref"),
            affiliation_entry.get("organization_ref"),
            *(affiliation_entry.get("network_refs") or ()),
        ):
            if (org_id := _safe_reference_id(ref, "Organization")) is not None:
                referenced_org_ids.add(org_id)
        for ref in affiliation_entry.get("location_refs") or ():
            if (loc_id := _safe_reference_id(ref, "Location")) is not None:
                referenced_loc_ids.add(loc_id)

    async for service_entry in uhc_scan._stored_rows(directory, dataset_id, "HealthcareService"):
        if (org_id := _safe_reference_id(service_entry.get("provided_by_ref"), "Organization")) is not None:
            referenced_org_ids.add(org_id)
        for ref in service_entry.get("location_refs") or ():
            if (loc_id := _safe_reference_id(ref, "Location")) is not None:
                referenced_loc_ids.add(loc_id)

    async for plan_entry in uhc_scan._stored_rows(directory, dataset_id, "InsurancePlan"):
        for ref in plan_entry.get("network_refs") or ():
            if (org_id := _safe_reference_id(ref, "Organization")) is not None:
                referenced_org_ids.add(org_id)

    return {
        "Organization": sorted(referenced_org_ids - existing_org_ids),
        "Location": sorted(referenced_loc_ids - existing_loc_ids),
    }


async def _fetch_missing_resources(
    directory: Any,
    source_record: dict[str, Any],
    resource_type: str,
    missing_ids: list[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[list[dict[str, Any]] | None, str | None]:
    model = (
        directory.ProviderDirectoryOrganization
        if resource_type == "Organization"
        else directory.ProviderDirectoryLocation
    )
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    parsed_entries: list[dict[str, Any]] = []
    for resource_id in missing_ids:
        resource_url = f"{API_BASE}/{resource_type}/{resource_id}"
        status, response_by_field, fetch_error, _ = await directory._fetch_source_json(
            source_record, resource_url, timeout=timeout
        )
        is_matching = (
            status == 200
            and not fetch_error
            and isinstance(response_by_field, dict)
            and response_by_field.get("resourceType") == resource_type
            and response_by_field.get("id") == resource_id
        )
        if not is_matching:
            return None, f"{REFERENCE_FETCH_FAILED_ERROR}:{resource_type}/{resource_id}"
        acquisition = directory.FHIRAcquisitionContext(
            self_url=resource_url,
            fetch_url=resource_url,
            fetch_mode="rest_read",
            semantic_projection_as_of=semantic_as_of,
        )
        parsed = directory.parse_fhir_resource(
            SOURCE_ID,
            response_by_field,
            resource_url=resource_url,
            acquisition=acquisition,
            run_id=run_id,
        )
        if parsed is None or parsed[0] is not model:
            return None, f"{REFERENCE_FETCH_FAILED_ERROR}:{resource_type}/{resource_id}"
        parsed_entries.append(parsed[1])
    return parsed_entries, None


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
    """Resolve missing Organization and Location references after completed scans."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    if not directory.is_source_storage_required():
        return
    if not all(resource_type in diagnostics_by_type for resource_type in _CLOSURE_RESOURCE_TYPES):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        diagnostics_by_type["Organization"]["error"] = REFERENCE_CLOSURE_STORAGE_ERROR
        return
    missing_ids_by_type = await _missing_reference_ids_by_type(directory, dataset_id)
    for resource_type in _CLOSURE_RESOURCE_TYPES:
        missing_ids = missing_ids_by_type[resource_type]
        if not missing_ids:
            continue
        parsed_entries, fetch_error = await _fetch_missing_resources(
            directory,
            source_record,
            resource_type,
            missing_ids,
            timeout=timeout,
            run_id=run_id,
        )
        if fetch_error is not None or parsed_entries is None:
            diagnostics_by_type[resource_type]["error"] = fetch_error or REFERENCE_FETCH_FAILED_ERROR
            return
        model = (
            directory.ProviderDirectoryOrganization
            if resource_type == "Organization"
            else directory.ProviderDirectoryLocation
        )
        written = await persist(model, parsed_entries)
        count_by_type[resource_type] = count_by_type.get(resource_type, 0) + written
        diagnostics_by_type[resource_type]["summacare_reference_closure"] = {
            "resolved_ids": missing_ids,
            "rows_written": written,
        }
        _LOGGER.info(
            "SummaCare %s reference closure persisted %d rows",
            resource_type,
            written,
        )
