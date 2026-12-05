# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross & Blue Shield of Rhode Island public FHIR Provider Directory helpers."""

from __future__ import annotations

import dataclasses
import logging
import re
import urllib.parse
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "bcbs-rhode-island"
SOURCE_ID = "pdfhir_1a6b96b4c476720d638f775d"
API_BASE = "https://transmitapi.goperspecta.com/v2/bcbsri"
DOC_URL = "https://www.bcbsri.com/developers"
TECHNICAL_DOC_URL = "https://www.bcbsri.com/sites/default/files/developers/BCBSRI_FHIR_Technical_Documentation_v2.2.pdf"

RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
    "OrganizationAffiliation",
    "InsurancePlan",
)
EXPECTED_NONEMPTY_RESOURCES = RESOURCES
REFERENCE_TARGET_TYPES = ("Organization", "Location", "Practitioner")

PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.1
RESOURCE_SCAN_CONCURRENCY = 3

PAYER_ORGANIZATION_REF = "Organization/organization-1"
UNTRUSTED_PAGINATION_ERROR = "untrusted_bcbs_ri_pagination_link"
REFERENCE_CLOSURE_STORAGE_ERROR = "bcbs_ri_reference_closure_storage_required"
REFERENCE_CLOSURE_FETCH_FAILED_ERROR = "bcbs_ri_reference_closure_fetch_failed"

_BASE_PARSED = urllib.parse.urlsplit(API_BASE)
_BASE_PATH = _BASE_PARSED.path.rstrip("/")
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_ALLOWED_QUERY_KEYS = frozenset({"_count", "_skip"})


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Cross & Blue Shield of Rhode Island FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _parse_collection_url(url: str, expected_resource: str | None) -> tuple[str, int, int]:
    """Validate a BCBSRI collection pagination URL and extract (resource, _count, _skip)."""
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme.lower() != "https"
        or (parsed.hostname or "").lower() != (_BASE_PARSED.hostname or "").lower()
        or parsed.port not in {None, 443}
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    prefix = _BASE_PATH + "/"
    path = parsed.path.rstrip("/")
    if not path.startswith(prefix):
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    resource = path[len(prefix) :]
    if resource not in RESOURCES or (expected_resource is not None and resource != expected_resource):
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    query_pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    query_by_name = dict(query_pairs)
    if len(query_pairs) != len(query_by_name) or set(query_by_name) - _ALLOWED_QUERY_KEYS:
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    raw_count = query_by_name.get("_count", "")
    raw_skip = query_by_name.get("_skip", "0")
    if not raw_count.isascii() or not raw_count.isdigit() or not raw_skip.isascii() or not raw_skip.isdigit():
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    page_count = int(raw_count)
    skip = int(raw_skip)
    if not 0 < page_count <= PAGE_COUNT:
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    return resource, page_count, skip


def resolved_next_url(
    current_url: str,
    next_link: str | None,
    *,
    resource_type: str | None = None,
    page_entry_count: int | None = None,
) -> str | None:
    """Resolve and validate _count-stepped _skip continuations for BCBSRI."""
    current_resource, current_count, current_skip = _parse_collection_url(current_url, resource_type)
    expected_next_skip = current_skip + current_count
    canonical_next = f"{API_BASE}/{current_resource}?_count={current_count}&_skip={expected_next_skip}"
    if next_link:
        joined = urllib.parse.urljoin(current_url, next_link)
        next_resource, next_count, next_skip = _parse_collection_url(joined, current_resource)
        if next_resource != current_resource or next_count != current_count or next_skip != expected_next_skip:
            raise ValueError(UNTRUSTED_PAGINATION_ERROR)
        if page_entry_count == 0:
            return None
        return canonical_next
    if current_resource == "OrganizationAffiliation" and type(page_entry_count) is int and page_entry_count > 0:
        # Filtered OrganizationAffiliation windows can return fewer than _count entries
        # and omit link[relation=next] before the underlying scan reaches EOF.
        return canonical_next
    return None


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    """Swap inverted payer/provider OrganizationAffiliation references to standard Plan-Net orientation."""
    participating = resource.get("participatingOrganization")
    primary = resource.get("organization")
    if not isinstance(participating, dict) or not isinstance(primary, dict):
        return resource
    participating_ref = str(participating.get("reference") or "").strip()
    primary_ref = str(primary.get("reference") or "").strip()
    if (
        participating_ref.lower() != PAYER_ORGANIZATION_REF.lower()
        or not primary_ref.lower().startswith("organization/")
        or primary_ref.lower() == PAYER_ORGANIZATION_REF.lower()
    ):
        return resource
    return {
        **resource,
        "organization": participating,
        "participatingOrganization": primary,
    }


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize BCBSRI OrganizationAffiliation references before FHIR parsing."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    if resource.get("resourceType") == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), resource_url
    return resource, resource_url


def _safe_target_id(directory: Any, reference: Any, target_type: str) -> str | None:
    key = directory._reference_resource_key(reference, target_type)
    if not key or key[0] != target_type:
        return None
    resource_id = key[1].strip()
    if resource_id in {"", ".", ".."} or not _SAFE_RESOURCE_ID_RE.fullmatch(resource_id):
        return None
    return resource_id


def _collect_field_refs(
    directory: Any,
    stored_row: dict[str, Any],
    field_specs: tuple[tuple[str, str, bool], ...],
    referenced_by_type: dict[str, set[str]],
    required_network_org_ids: set[str],
) -> None:
    for field_name, target_type, is_network in field_specs:
        if target_type not in referenced_by_type:
            continue
        raw_value = stored_row.get(field_name)
        reference_values = raw_value if isinstance(raw_value, (list, tuple)) else (raw_value,)
        for reference in reference_values:
            resource_id = _safe_target_id(directory, reference, target_type)
            if not resource_id:
                continue
            referenced_by_type[target_type].add(resource_id)
            if is_network and target_type == "Organization":
                required_network_org_ids.add(resource_id)


_REFERENCE_SPECS_BY_SOURCE: dict[str, tuple[tuple[str, str, bool], ...]] = {
    "InsurancePlan": (
        ("owned_by_ref", "Organization", False),
        ("administered_by_ref", "Organization", False),
        ("network_refs", "Organization", True),
        ("coverage_area_refs", "Location", False),
    ),
    "OrganizationAffiliation": (
        ("organization_ref", "Organization", False),
        ("participating_organization_ref", "Organization", False),
        ("network_refs", "Organization", True),
        ("location_refs", "Location", False),
    ),
    "PractitionerRole": (
        ("organization_ref", "Organization", False),
        ("network_refs", "Organization", True),
        ("location_refs", "Location", False),
        ("practitioner_ref", "Practitioner", False),
    ),
    "Location": (("managing_organization_ref", "Organization", False),),
    "Organization": (("part_of_ref", "Organization", False),),
}


async def _missing_targets(
    directory: Any,
    dataset_id: str,
    scanned_types: set[str],
) -> tuple[dict[str, list[str]], set[str]]:
    from process import provider_directory_uhc_scan as uhc_scan

    target_types = tuple(rt for rt in REFERENCE_TARGET_TYPES if rt in scanned_types)
    existing_by_type: dict[str, set[str]] = {rt: set() for rt in target_types}
    referenced_by_type: dict[str, set[str]] = {rt: set() for rt in target_types}
    required_network_org_ids: set[str] = set()

    for resource_type in scanned_types:
        needs_existing = resource_type in existing_by_type
        field_specs = _REFERENCE_SPECS_BY_SOURCE.get(resource_type, ())
        if not needs_existing and not field_specs:
            continue
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, resource_type):
            if needs_existing:
                resource_id = directory._clean_text(stored_row.get("resource_id"))
                if resource_id:
                    existing_by_type[resource_type].add(resource_id)
            if field_specs:
                _collect_field_refs(directory, stored_row, field_specs, referenced_by_type, required_network_org_ids)

    missing_by_type = {
        target_type: sorted(referenced_by_type[target_type] - existing_by_type[target_type])
        for target_type in target_types
    }
    return missing_by_type, required_network_org_ids


def _model_for_target_type(directory: Any, target_type: str) -> Any:
    return {
        "Organization": directory.ProviderDirectoryOrganization,
        "Location": directory.ProviderDirectoryLocation,
        "Practitioner": directory.ProviderDirectoryPractitioner,
    }[target_type]


def _parse_target_row(
    directory: Any,
    target_type: str,
    resource_url: str,
    resource_by_field: dict[str, Any],
    *,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any] | None:
    model = _model_for_target_type(directory, target_type)
    acquisition = directory.FHIRAcquisitionContext(
        self_url=resource_url,
        fetch_url=resource_url,
        fetch_mode="rest_read",
        semantic_projection_as_of=semantic_as_of,
    )
    parsed = directory.parse_fhir_resource(
        SOURCE_ID,
        resource_by_field,
        resource_url=resource_url,
        acquisition=acquisition,
        run_id=run_id,
    )
    if parsed is None or parsed[0] is not model:
        return None
    return parsed[1]


async def _fetch_target_rows(
    directory: Any,
    source_record: dict[str, Any],
    target_type: str,
    missing_ids: list[str],
    required_ids: set[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[list[dict[str, Any]], list[str], list[str], str | None]:
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    request_timeout = directory._source_resource_timeout(source_record, target_type, timeout)
    parsed_rows: list[dict[str, Any]] = []
    fetched_ids: list[str] = []
    dangling_ids: list[str] = []

    for resource_id in missing_ids:
        resource_url = f"{API_BASE}/{target_type}/{urllib.parse.quote(resource_id, safe='')}"
        status, resource_by_field, error, _ = await directory._fetch_source_json(
            source_record, resource_url, timeout=request_timeout
        )
        if status in {404, 410} and not error and resource_id not in required_ids:
            dangling_ids.append(resource_id)
            continue
        if (
            status != 200
            or error
            or not isinstance(resource_by_field, dict)
            or resource_by_field.get("resourceType") != target_type
            or resource_by_field.get("id") != resource_id
        ):
            return (
                parsed_rows,
                fetched_ids,
                dangling_ids,
                f"{REFERENCE_CLOSURE_FETCH_FAILED_ERROR}:{target_type}/{resource_id}",
            )
        parsed_row = _parse_target_row(
            directory, target_type, resource_url, resource_by_field, semantic_as_of=semantic_as_of, run_id=run_id
        )
        if parsed_row is None:
            return (
                parsed_rows,
                fetched_ids,
                dangling_ids,
                f"{REFERENCE_CLOSURE_FETCH_FAILED_ERROR}:{target_type}/{resource_id}",
            )
        fetched_ids.append(resource_id)
        parsed_rows.append(parsed_row)
    return parsed_rows, fetched_ids, dangling_ids, None


@dataclasses.dataclass(frozen=True)
class _ClosureContext:
    directory: Any
    source_record: dict[str, Any]
    persist: Any
    timeout: int
    run_id: str | None


async def _close_target_type(
    ctx: _ClosureContext,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    target_type: str,
    missing_ids: list[str],
    required_ids: set[str],
) -> None:
    parsed_rows, fetched_ids, dangling_ids, fetch_error = await _fetch_target_rows(
        ctx.directory,
        ctx.source_record,
        target_type,
        missing_ids,
        required_ids,
        timeout=ctx.timeout,
        run_id=ctx.run_id,
    )
    written = await ctx.persist(_model_for_target_type(ctx.directory, target_type), parsed_rows) if parsed_rows else 0
    count_by_type[target_type] = count_by_type.get(target_type, 0) + written
    diagnostics_by_type[target_type]["bcbs_ri_reference_closure"] = {
        "missing_ids": missing_ids,
        "fetched_ids": fetched_ids,
        "dangling_ids": dangling_ids,
        "rows_written": written,
    }
    if fetch_error is not None:
        diagnostics_by_type[target_type]["error"] = fetch_error
        return
    _LOGGER.info(
        "BCBSRI %s reference closure persisted %d rows (fetched=%d dangling=%d)",
        target_type,
        written,
        len(fetched_ids),
        len(dangling_ids),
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
    """Direct-read missing referenced Organizations, Locations, and Practitioners after complete scans."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type or not directory.is_source_storage_required():
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    target_types = [rt for rt in REFERENCE_TARGET_TYPES if rt in diagnostics_by_type]
    if not target_types:
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        for target_type in target_types:
            diagnostics_by_type[target_type]["error"] = REFERENCE_CLOSURE_STORAGE_ERROR
        return
    missing_by_type, required_network_org_ids = await _missing_targets(directory, dataset_id, set(diagnostics_by_type))
    ctx = _ClosureContext(
        directory=directory, source_record=source_record, persist=persist, timeout=timeout, run_id=run_id
    )
    for target_type in target_types:
        missing_ids = missing_by_type.get(target_type) or []
        if not missing_ids:
            continue
        await _close_target_type(
            ctx,
            diagnostics_by_type,
            count_by_type,
            target_type=target_type,
            missing_ids=missing_ids,
            required_ids=required_network_org_ids if target_type == "Organization" else set(),
        )
