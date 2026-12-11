# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Priority Health public 1upHealth FHIR R4 Provider Directory helpers."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "priority-health"
SOURCE_ID = "pdfhir_b754385efb92555b6aa885ca"
API_BASE = "https://api.priorityfhir.com/r4/public"
DOC_URL = "https://www.priorityhealth.com/developers"
MANUAL_URL = "https://www.priorityhealth.com/provider/manual/data-exchange/api"

FETCH_ORDER = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
    "OrganizationAffiliation",
    "InsurancePlan",
    "HealthcareService",
    "Endpoint",
)
RESOURCES = FETCH_ORDER
EXPECTED_NONEMPTY_RESOURCES = (
    "Organization",
    "OrganizationAffiliation",
    "Location",
    "Practitioner",
    "PractitionerRole",
)

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 4

PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_NETWORK_REFERENCE_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"
PRIORITY_IDENTIFIER_SYSTEM = "https://api.priorityfhir.com/r4"
US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
PRIORITY_PROVIDER_SYSTEM = "https://www.priorityhealth.com/provider"

ORGANIZATION_INCOMPLETE_ERROR = "priority_health_organization_incomplete_before_network_index"
NETWORK_INDEX_EMPTY_ERROR = "priority_health_network_index_empty"
NETWORK_CLOSURE_STORAGE_ERROR = "priority_health_network_closure_storage_required"

_API_BASE_PARTS = urlsplit(API_BASE)
_API_BASE_ORG_PREFIX = f"{_API_BASE_PARTS.path.rstrip('/')}/"
_RELATIVE_ORG_REF_RE = re.compile(r"^organization/([A-Za-z0-9.-]{1,64})$", re.IGNORECASE)
_NETWORK_REF_URLS = frozenset(
    {
        PLANNET_NETWORK_REFERENCE_URL.lower(),
        PLANNET_NETWORK_REFERENCE_URL.replace("http://", "https://", 1).lower(),
    }
)
_NEW_PATIENTS_URLS = frozenset(
    {
        PLANNET_NEW_PATIENTS_URL.lower(),
        PLANNET_NEW_PATIENTS_URL.replace("http://", "https://", 1).lower(),
    }
)


@dataclass
class _NetworkIndex:
    """In-process lookup from Priority Health network identifier codes to Organization IDs."""

    dataset_id: str | None = None
    run_id: str | None = None
    is_loaded_from_storage: bool = False
    org_id_by_network_code: dict[str, str] = field(default_factory=dict)
    network_name_by_code: dict[str, str] = field(default_factory=dict)


_NETWORK_INDEX_BY_SOURCE_ID: dict[str, _NetworkIndex] = {}


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Priority Health Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def is_organization_network_index_required(directory: Any, source_record: dict[str, Any]) -> bool:
    """Return whether OrganizationAffiliation depends on completed Organization network indexing."""
    return is_source(directory, source_record)


def reset_network_index(source_id: str | None = None) -> None:
    """Clear in-process Priority Health network-index state for one or all sources."""
    if source_id is None:
        _NETWORK_INDEX_BY_SOURCE_ID.clear()
    else:
        _NETWORK_INDEX_BY_SOURCE_ID.pop(source_id, None)


def _normalized_url(raw_url: Any) -> str:
    if not isinstance(raw_url, str):
        return ""
    return raw_url.strip().split("|", 1)[0].rstrip("/").lower()


def _canonical_org_ref(raw_reference: Any) -> str | None:
    if not isinstance(raw_reference, str):
        return None
    cleaned = raw_reference.strip()
    if not cleaned:
        return None
    if "://" in cleaned:
        parts = urlsplit(cleaned)
        if (
            parts.scheme.lower() != _API_BASE_PARTS.scheme.lower()
            or parts.netloc.lower() != _API_BASE_PARTS.netloc.lower()
            or parts.query
            or parts.fragment
            or not parts.path.startswith(_API_BASE_ORG_PREFIX)
        ):
            return None
        relative_reference = parts.path[len(_API_BASE_ORG_PREFIX) :]
    else:
        relative_reference = cleaned
    match = _RELATIVE_ORG_REF_RE.fullmatch(relative_reference)
    if not match:
        return None
    return f"Organization/{match[1]}"


def _is_network_type_codes(type_codes: Any) -> bool:
    if not isinstance(type_codes, list):
        return False
    for entry in type_codes:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("code") or "").strip().lower() == "ntwk":
            return True
        for coding in entry.get("coding") or []:
            if isinstance(coding, dict) and str(coding.get("code") or "").strip().lower() == "ntwk":
                return True
    return False


def _has_network_profile(meta: Any) -> bool:
    if not isinstance(meta, dict):
        return False
    profiles = meta.get("profile")
    if not isinstance(profiles, list):
        return False
    return any(_normalized_url(profile) == PLANNET_NETWORK_PROFILE.lower() for profile in profiles)


def _extract_network_codes(identifiers: Any) -> list[str]:
    if not isinstance(identifiers, list):
        return []
    preferred_codes: list[str] = []
    fallback_codes: list[str] = []
    for identifier_by_field in identifiers:
        if not isinstance(identifier_by_field, dict):
            continue
        raw_value = identifier_by_field.get("value")
        if not isinstance(raw_value, str) or not raw_value.strip():
            continue
        code = raw_value.strip().upper()
        system = str(identifier_by_field.get("system") or "").strip().rstrip("/").lower()
        if system == PRIORITY_IDENTIFIER_SYSTEM.lower():
            if code not in preferred_codes:
                preferred_codes.append(code)
        elif system not in {US_NPI_SYSTEM.lower(), PRIORITY_PROVIDER_SYSTEM.lower()} and code not in fallback_codes:
            fallback_codes.append(code)
    return preferred_codes or fallback_codes


def _record_network_org_into_index(
    index: _NetworkIndex,
    *,
    resource_id: Any,
    name: Any,
    type_codes: Any,
    identifiers: Any,
    meta: Any = None,
) -> None:
    if not isinstance(resource_id, str) or not resource_id.strip():
        return
    if not (_is_network_type_codes(type_codes) or _has_network_profile(meta)):
        return
    clean_id = resource_id.strip()
    clean_name = name.strip() if isinstance(name, str) and name.strip() else ""
    for code in _extract_network_codes(identifiers):
        index.org_id_by_network_code.setdefault(code, clean_id)
        if clean_name:
            index.network_name_by_code.setdefault(code, clean_name)


async def _load_network_index_from_storage(
    directory: Any,
    dataset_id: str,
    *,
    run_id: str | None = None,
) -> _NetworkIndex:
    from process import provider_directory_uhc_scan as uhc_scan

    index = _NetworkIndex(dataset_id=dataset_id, run_id=run_id, is_loaded_from_storage=True)
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        _record_network_org_into_index(
            index,
            resource_id=stored_row.get("resource_id"),
            name=stored_row.get("name"),
            type_codes=stored_row.get("type_codes"),
            identifiers=stored_row.get("identifiers"),
            meta=stored_row.get("fhir_meta") or stored_row.get("meta"),
        )
    _NETWORK_INDEX_BY_SOURCE_ID[SOURCE_ID] = index
    _LOGGER.info(
        "Priority Health network index loaded from candidate storage: codes=%d",
        len(index.org_id_by_network_code),
    )
    return index


def _reset_stale_network_index(
    directory: Any,
    *,
    resource_type: str,
    dataset_id: str | None,
    run_id: str | None,
    has_org_in_scan: bool,
) -> None:
    if resource_type == "Organization":
        _NETWORK_INDEX_BY_SOURCE_ID[SOURCE_ID] = _NetworkIndex(dataset_id=dataset_id, run_id=run_id)
        return
    if resource_type != "OrganizationAffiliation":
        return
    existing = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    if existing is None:
        return
    if dataset_id and existing.dataset_id and existing.dataset_id != dataset_id:
        reset_network_index(SOURCE_ID)
        return
    if run_id and existing.run_id != run_id:
        reset_network_index(SOURCE_ID)
        return
    # An index this scan did not build is reusable only from storage with a dataset or run identity to match.
    if not has_org_in_scan and (not directory.is_source_storage_required() or not (dataset_id or run_id)):
        reset_network_index(SOURCE_ID)


def _blocked_fetch_result(directory: Any, model: type, resume_state: Any, error_code: str, *, fetch_mode: str) -> Any:
    return directory.ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=resume_state.rows_processed if resume_state else 0,
        rows_written=0,
        pages_fetched=resume_state.pages_processed if resume_state else 0,
        complete=False,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=True,
        error=error_code,
        fetch_mode=fetch_mode,
    )


def blocked_dependent_scan(directory: Any, runner: Any, resource_type: str) -> Any:
    """Reset stale network mappings on scan boundaries and block unready OrganizationAffiliation scans."""
    if not is_source(directory, runner.source_record):
        return None
    _reset_stale_network_index(
        directory,
        resource_type=resource_type,
        dataset_id=directory._clean_text(runner.source_record.get("_endpoint_dataset_id")),
        run_id=directory._clean_text(getattr(runner.options, "run_id", None)),
        has_org_in_scan="Organization" in runner.diagnostic_by_resource,
    )
    if (
        resource_type != "OrganizationAffiliation"
        or runner.options.per_resource_limit > 0
        or runner.options.page_limit > 0
    ):
        return None
    model = directory.ProviderDirectoryOrganizationAffiliation
    org_diagnostic = runner.diagnostic_by_resource.get("Organization")
    is_org_complete = bool(
        isinstance(org_diagnostic, dict)
        and directory._is_resource_diagnostic_acquisition_complete(org_diagnostic)
        and not org_diagnostic.get("error")
        and not org_diagnostic.get("bounded")
    )
    if not is_org_complete:
        return _blocked_fetch_result(directory, model, None, ORGANIZATION_INCOMPLETE_ERROR, fetch_mode="rest")
    if not directory.is_source_storage_required():
        index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
        if index is None or not index.org_id_by_network_code:
            return _blocked_fetch_result(directory, model, None, NETWORK_INDEX_EMPTY_ERROR, fetch_mode="rest")
    return None


async def prepare_network_index(
    directory: Any,
    *,
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    checkpoint_context: Any,
    resume_state: Any,
) -> Any:
    """Verify Organization completion and load the network code index before OrganizationAffiliation."""
    if not is_source(directory, source_record):
        return None
    dataset_id = directory._clean_text(
        getattr(checkpoint_context, "dataset_id", None) or source_record.get("_endpoint_dataset_id")
    )
    run_id = directory._clean_text(getattr(checkpoint_context, "owner_run_id", None))
    if resource_type == "Organization":
        _reset_stale_network_index(
            directory, resource_type=resource_type, dataset_id=dataset_id, run_id=run_id, has_org_in_scan=False
        )
        return None
    if resource_type != "OrganizationAffiliation":
        return None
    org_checkpoint = await directory._fetch_pagination_checkpoint(checkpoint_context, "Organization")
    if directory._clean_text(org_checkpoint.get("state")) != directory.PAGINATION_CHECKPOINT_COMPLETE:
        return _blocked_fetch_result(
            directory, model, resume_state, ORGANIZATION_INCOMPLETE_ERROR, fetch_mode="checkpointed_paged"
        )
    if directory.is_source_storage_required():
        if not dataset_id:
            return _blocked_fetch_result(
                directory, model, resume_state, NETWORK_CLOSURE_STORAGE_ERROR, fetch_mode="checkpointed_paged"
            )
        existing = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
        if existing is None or not existing.is_loaded_from_storage or existing.dataset_id != dataset_id:
            await _load_network_index_from_storage(directory, dataset_id, run_id=run_id)
    else:
        is_resumed_without_storage = bool(
            getattr(checkpoint_context, "retry_of_run_id", None)
            or directory._clean_text(org_checkpoint.get("retry_of_run_id"))
            or (
                directory._clean_text(org_checkpoint.get("owner_run_id"))
                not in {None, getattr(checkpoint_context, "owner_run_id", None)}
            )
        )
        if is_resumed_without_storage:
            return _blocked_fetch_result(
                directory, model, resume_state, NETWORK_CLOSURE_STORAGE_ERROR, fetch_mode="checkpointed_paged"
            )
        existing = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
        if existing is not None and run_id and existing.run_id != run_id:
            reset_network_index(SOURCE_ID)
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    if index is None or not index.org_id_by_network_code:
        return _blocked_fetch_result(
            directory, model, resume_state, NETWORK_INDEX_EMPTY_ERROR, fetch_mode="checkpointed_paged"
        )
    return None


def _existing_network_ref_keys(extensions: list[Any]) -> set[str]:
    keys: set[str] = set()
    for extension_by_field in extensions:
        if not isinstance(extension_by_field, dict):
            continue
        if _normalized_url(extension_by_field.get("url")) not in _NETWORK_REF_URLS:
            continue
        value_reference = extension_by_field.get("valueReference")
        if not isinstance(value_reference, dict):
            continue
        canonical_ref = _canonical_org_ref(value_reference.get("reference"))
        if canonical_ref is not None:
            keys.add(canonical_ref)
    return keys


def _from_network_refs(extension_by_field: dict[str, Any]) -> list[str]:
    if _normalized_url(extension_by_field.get("url")) not in _NEW_PATIENTS_URLS:
        return []
    nested_extensions = extension_by_field.get("extension")
    if not isinstance(nested_extensions, list):
        return []
    refs: list[str] = []
    for nested in nested_extensions:
        if not isinstance(nested, dict) or str(nested.get("url") or "").strip() != "fromNetwork":
            continue
        value_reference = nested.get("valueReference")
        if not isinstance(value_reference, dict):
            continue
        canonical_ref = _canonical_org_ref(value_reference.get("reference"))
        if canonical_ref is not None:
            refs.append(canonical_ref)
    return refs


def promote_new_patient_networks(resource: dict[str, Any]) -> dict[str, Any]:
    """Promote PractitionerRole newpatients.fromNetwork references into Plan-Net network-reference extensions."""
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource
    seen_keys = _existing_network_ref_keys(raw_extensions)
    promoted_extensions: list[dict[str, Any]] = []
    for extension_by_field in raw_extensions:
        if not isinstance(extension_by_field, dict):
            continue
        for canonical_ref in _from_network_refs(extension_by_field):
            if canonical_ref in seen_keys:
                continue
            seen_keys.add(canonical_ref)
            promoted_extensions.append(
                {
                    "url": PLANNET_NETWORK_REFERENCE_URL,
                    "valueReference": {"reference": canonical_ref},
                }
            )
    if not promoted_extensions:
        return resource
    return {**resource, "extension": [*raw_extensions, *promoted_extensions]}


def _affiliation_network_code(network_by_field: dict[str, Any]) -> str | None:
    identifier = network_by_field.get("identifier")
    if not isinstance(identifier, dict):
        return None
    raw_value = identifier.get("value")
    if not isinstance(raw_value, str) or not raw_value.strip():
        return None
    return raw_value.strip().upper()


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    """Attach Organization/<id> references to identifier-only OrganizationAffiliation.network entries."""
    networks = resource.get("network")
    if not isinstance(networks, list):
        return resource
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    if index is None or not index.org_id_by_network_code:
        return resource
    has_changes = False
    seen_ref_keys: set[str] = set()
    normalized_networks: list[Any] = []
    for network_by_field in networks:
        if not isinstance(network_by_field, dict):
            normalized_networks.append(network_by_field)
            continue
        raw_reference = network_by_field.get("reference")
        if isinstance(raw_reference, str) and raw_reference.strip():
            existing_ref = _canonical_org_ref(raw_reference)
            if existing_ref is not None:
                seen_ref_keys.add(existing_ref)
            normalized_networks.append(network_by_field)
            continue
        code = _affiliation_network_code(network_by_field)
        org_id = index.org_id_by_network_code.get(code) if code else None
        if org_id is None:
            normalized_networks.append(network_by_field)
            continue
        ref_key = f"Organization/{org_id}"
        has_changes = True
        if ref_key in seen_ref_keys:
            continue
        seen_ref_keys.add(ref_key)
        normalized_networks.append({**network_by_field, "reference": ref_key})
    if not has_changes:
        return resource
    return {**resource, "network": normalized_networks}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Index Priority Health network Organizations and normalize role/affiliation network references."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "Organization":
        existing = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
        if existing is None or not existing.is_loaded_from_storage:
            index = (
                existing if existing is not None else _NETWORK_INDEX_BY_SOURCE_ID.setdefault(SOURCE_ID, _NetworkIndex())
            )
            _record_network_org_into_index(
                index,
                resource_id=resource.get("id"),
                name=resource.get("name"),
                type_codes=resource.get("type"),
                identifiers=resource.get("identifier"),
                meta=resource.get("meta"),
            )
        return resource, resource_url
    if resource_type == "PractitionerRole":
        return promote_new_patient_networks(resource), resource_url
    if resource_type == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), resource_url
    return resource, resource_url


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
    """Record indexed Priority Health network summary and clear in-process network-index state."""
    del persist, count_by_type, timeout, run_id
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record):
        return
    try:
        if not diagnostics_by_type or not all(
            uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()
        ):
            return
        org_diagnostic = diagnostics_by_type.get("Organization")
        index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
        if org_diagnostic is not None and index is not None and index.org_id_by_network_code:
            org_diagnostic["priority_health_networks"] = {
                "indexed_network_codes": sorted(index.org_id_by_network_code),
                "indexed_network_count": len(index.org_id_by_network_code),
            }
    finally:
        reset_network_index(SOURCE_ID)
