# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Paramount Health Care public Aidbox Plan-Net FHIR Provider Directory helpers."""

from __future__ import annotations

import hashlib
import logging
import os
import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode, urljoin, urlsplit

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "paramount"
SOURCE_ID = "pdfhir_2c2a37b41cc5cdfac666f556"
API_BASE = "https://portal.aidbox.myparamount.org/fhir"
DOC_URL = "https://portal.aidbox.myparamount.org/#/login"
PAYER_ORG_ID = "0f0dcf1e-2c45-444e-beff-236af0f6c190"

RESOURCES = (
    "InsurancePlan",
    "Organization",
    "HealthcareService",
    "Practitioner",
    "OrganizationAffiliation",
    "Location",
    "PractitionerRole",
)
PARTITIONED_RESOURCES = (
    "Organization",
    "HealthcareService",
    "Practitioner",
    "OrganizationAffiliation",
    "Location",
    "PractitionerRole",
)
NETWORK_DEPENDENT_RESOURCES = frozenset({"OrganizationAffiliation", "PractitionerRole"})

PAGE_COUNT = 1000
PARTITION_PAGE_COUNT = 2000
WINDOW_PAGES = 10
BIDIRECTIONAL_MIN_PAGES = 40
MIDPOINT_OVERLAP_PAGES = 2
REQUEST_TIMEOUT_SECONDS = 90
REQUEST_INTERVAL_SECONDS = 0.05
CONCURRENCY_ENV = "HLTHPRT_PARAMOUNT_CONCURRENCY"
DEFAULT_CONCURRENCY = 4
DEEP_PAGE_CONCURRENCY = 2
DEEP_OFFSET_THRESHOLD = 360_000
MAX_CONCURRENCY = 8
PARTITION_PLAN_KEY = "paramount_partition_plan"

PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_NETWORK_REF_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_QUALIFICATION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/qualification"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
INSURANCE_PRODUCT_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/InsuranceProductTypeCS"
NUCC_TAXONOMY_SYSTEM = "http://nucc.org/provider-taxonomy"
PARAMOUNT_ORG_NETWORK_TAG_SYSTEM = "urn:paramount:provider-group-network-tag"
PARAMOUNT_NETWORK_CODE_SYSTEM = "urn:paramount:network-code"

NETWORK_CLOSURE_STORAGE_ERROR = "paramount_network_closure_storage_required"
NETWORK_INDEX_PREREQUISITE_ERROR = "paramount_organization_scan_required_for_network_index"

_CANONICAL_HOST = "portal.aidbox.myparamount.org"
_CANONICAL_PATH_PREFIX = "/fhir/"
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_VALID_ACTIVE_FILTERS = frozenset({None, "true", "false", "missing"})


@dataclass
class _NetworkIndex:
    """In-memory and candidate-resumable map from dual-tagged provider groups to canonical networks."""

    dataset_id: str | None = None
    is_loaded_from_storage: bool = False
    network_ids_by_org_id: dict[str, tuple[str, ...]] = field(default_factory=dict)
    display_by_network_id: dict[str, str] = field(default_factory=dict)
    active_network_ids: set[str] = field(default_factory=set)


_NETWORK_INDEX_BY_SOURCE_ID: dict[str, _NetworkIndex] = {}


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Paramount Aidbox Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def partition_concurrency() -> int:
    """Return bounded worker concurrency for Paramount partitioned scans."""
    raw_setting = os.getenv(CONCURRENCY_ENV, "").strip()
    if raw_setting:
        try:
            parsed = int(raw_setting)
        except ValueError:
            parsed = DEFAULT_CONCURRENCY
    else:
        parsed = DEFAULT_CONCURRENCY
    return max(1, min(MAX_CONCURRENCY, parsed))


def request_concurrency(directory: Any, source_records: list[dict[str, Any]]) -> int:
    """Size the verified host pool when scanning only the Paramount source."""
    if not source_records or not all(is_source(directory, entry) for entry in source_records):
        return 0
    return max(DEFAULT_CONCURRENCY, partition_concurrency())


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Treat Paramount sorted page and continuation requests as retry-deferrable."""
    if directory._has_fhir_continuation_query(url):
        return True
    parts = urlsplit(url)
    query_lower = parts.query.lower()
    if "_sort=" in query_lower or "page=" in query_lower:
        return True
    resource_type = parts.path.rstrip("/").rsplit("/", 1)[-1]
    return resource_type in PARTITIONED_RESOURCES and "_count=" in query_lower


def resolved_next_url(api_base: str | None, current_url: str, next_link: str) -> str:
    """Resolve root-relative Aidbox continuation links strictly onto the canonical API base."""
    del api_base
    stripped = (next_link or "").strip()
    if not stripped:
        raise ValueError("paramount_next_url_empty")
    anchor = f"{API_BASE}/" if stripped.startswith("/") else (current_url or f"{API_BASE}/")
    candidate = urljoin(anchor, stripped)
    parsed = urlsplit(candidate)
    if (
        parsed.scheme != "https"
        or parsed.hostname != _CANONICAL_HOST
        or parsed.port not in {None, 443}
        or parsed.username is not None
        or parsed.password is not None
        or not parsed.path.startswith(_CANONICAL_PATH_PREFIX)
    ):
        raise ValueError("paramount_next_url_outside_api_base")
    return candidate


def build_partition_url(
    resource_type: str,
    *,
    page: int,
    page_count: int,
    sort_dir: str = "asc",
    active_filter: str | None = None,
) -> str:
    """Build a deterministic Aidbox sorted page URL with _total=none."""
    if active_filter not in _VALID_ACTIVE_FILTERS:
        raise ValueError(f"paramount_invalid_active_filter:{active_filter}")
    sort_token = "_id" if sort_dir == "asc" else "-_id"
    params: list[tuple[str, str]] = []
    if active_filter == "missing":
        params.append(("active:missing", "true"))
    elif active_filter in {"true", "false"}:
        params.append(("active", active_filter))
    params.extend(
        [
            ("_count", str(max(1, int(page_count)))),
            ("_sort", sort_token),
            ("_total", "none"),
            ("page", str(max(1, int(page)))),
        ]
    )
    return f"{API_BASE}/{resource_type}?{urlencode(params)}"


def canonical_network_id(display_name: str) -> str:
    """Derive a stable HL7 R4 Organization ID for one Paramount network display label."""
    slug = _SLUG_RE.sub("-", display_name.strip().lower()).strip("-")
    if not slug:
        slug = "default"
    if len(slug) <= 44:
        return f"paramount-network-{slug}"
    # Long labels can share a 44-character prefix; a digest of the full slug keeps them distinct.
    digest = hashlib.sha256(slug.encode("utf-8")).hexdigest()[:8]
    return f"paramount-network-{slug[:35].rstrip('-')}-{digest}"


def reset_network_index(source_id: str | None = None) -> None:
    """Clear in-process Paramount network index state for one or all sources."""
    if source_id is None:
        _NETWORK_INDEX_BY_SOURCE_ID.clear()
    else:
        _NETWORK_INDEX_BY_SOURCE_ID.pop(source_id, None)


def _normalize_resource_url(resource_type: str | None, resource_url: str | None) -> str | None:
    if not isinstance(resource_url, str) or not resource_url.strip():
        return resource_url
    stripped = resource_url.strip()
    if stripped.startswith(_CANONICAL_PATH_PREFIX):
        return urljoin(f"{API_BASE}/", stripped)
    if resource_type and stripped.startswith(f"{resource_type}/"):
        return f"{API_BASE}/{stripped}"
    return stripped


def _organization_reference_id(reference: Any) -> str | None:
    if not isinstance(reference, str):
        return None
    stripped = reference.strip()
    if not stripped:
        return None
    parsed = urlsplit(stripped)
    if parsed.query or parsed.fragment:
        return None
    if parsed.scheme or parsed.netloc:
        if (
            parsed.scheme != "https"
            or parsed.hostname != _CANONICAL_HOST
            or parsed.port not in {None, 443}
            or not parsed.path.startswith(f"{_CANONICAL_PATH_PREFIX}Organization/")
        ):
            return None
        remainder = parsed.path[len(f"{_CANONICAL_PATH_PREFIX}Organization/") :]
        return remainder if remainder and "/" not in remainder else None
    segments = [segment for segment in parsed.path.split("/") if segment]
    if len(segments) == 2 and segments[0] == "Organization" and segments[1]:
        return segments[1]
    return None


def _inferred_product_type_coding(plan_name: str) -> tuple[str, str] | None:
    lowered = " ".join(plan_name.lower().split())
    if not lowered:
        return None
    if "medicaid" in lowered:
        return ("medi", "Medicaid")
    if "medicare" in lowered:
        if "supplement" in lowered or "supp" in lowered:
            return ("medisupp", "Medicare Supplement")
        return ("mediadv", "Medicare Advantage")
    if "exchange" in lowered or "marketplace" in lowered:
        return ("qhp", "Qualified Health Plan")
    if "ppo" in lowered:
        return ("commppo", "Commercial PPO")
    if "pos" in lowered:
        return ("commpos", "Commercial POS")
    if "hmo" in lowered:
        return ("commhmo", "Commercial HMO")
    return None


def _has_only_generic_medi_type(raw_types: Any) -> bool:
    if not isinstance(raw_types, list) or not raw_types:
        return False
    codes: set[str] = set()
    for concept in raw_types:
        if not isinstance(concept, dict):
            return False
        codings = concept.get("coding")
        if not isinstance(codings, list) or not codings:
            return False
        for coding in codings:
            if not isinstance(coding, dict):
                return False
            code = str(coding.get("code") or "").strip().lower()
            if not code:
                return False
            codes.add(code)
    return codes == {"medi"}


def _normalize_insurance_plan(resource: dict[str, Any]) -> dict[str, Any]:
    raw_name = resource.get("name")
    if not isinstance(raw_name, str) or not _has_only_generic_medi_type(resource.get("type")):
        return resource
    inferred = _inferred_product_type_coding(raw_name)
    if inferred is None or inferred[0] == "medi":
        return resource
    code, display = inferred
    return {
        **resource,
        "type": [
            {
                "coding": [
                    {
                        "system": INSURANCE_PRODUCT_TYPE_SYSTEM,
                        "code": code,
                        "display": display,
                    }
                ]
            }
        ],
    }


def _split_organization_type_entries(raw_types: Any) -> tuple[list[dict[str, Any]], list[str], bool]:
    if not isinstance(raw_types, list):
        return [], [], False
    retained_types: list[dict[str, Any]] = []
    ntwk_displays: list[str] = []
    has_non_ntwk = False
    for entry in raw_types:
        if not isinstance(entry, dict):
            retained_types.append(entry)
            continue
        codings = entry.get("coding")
        if not isinstance(codings, list):
            retained_types.append(entry)
            continue
        kept_codings: list[Any] = []
        for coding in codings:
            code = str(coding.get("code") or "").strip().lower() if isinstance(coding, dict) else ""
            if code == "ntwk":
                display = " ".join(str(coding.get("display") or "").split())
                if display and display.lower() != "network":
                    ntwk_displays.append(display)
            else:
                if code:
                    has_non_ntwk = True
                kept_codings.append(coding)
        if kept_codings:
            retained_types.append({**entry, "coding": kept_codings})
    return retained_types, sorted(set(ntwk_displays)), has_non_ntwk


def _record_group_networks(
    index: _NetworkIndex,
    *,
    org_id: str,
    is_active: bool,
    ntwk_displays: list[str],
) -> tuple[str, ...]:
    canonical_ids: list[str] = []
    for display in ntwk_displays:
        net_id = canonical_network_id(display)
        if net_id not in canonical_ids:
            canonical_ids.append(net_id)
        index.display_by_network_id.setdefault(net_id, display)
        if is_active:
            index.active_network_ids.add(net_id)
    network_ids = tuple(canonical_ids)
    if network_ids:
        index.network_ids_by_org_id[org_id] = network_ids
    return network_ids


def _append_network_tag_identifiers(raw_identifiers: Any, displays: list[str]) -> list[Any]:
    identifiers = list(raw_identifiers) if isinstance(raw_identifiers, list) else []
    existing_displays = {
        str(entry.get("value") or "").strip()
        for entry in identifiers
        if isinstance(entry, dict) and str(entry.get("system") or "").strip() == PARAMOUNT_ORG_NETWORK_TAG_SYSTEM
    }
    for display in displays:
        if display not in existing_displays:
            identifiers.append(
                {
                    "use": "secondary",
                    "system": PARAMOUNT_ORG_NETWORK_TAG_SYSTEM,
                    "value": display,
                }
            )
            existing_displays.add(display)
    return identifiers


def _normalize_organization(resource: dict[str, Any]) -> dict[str, Any]:
    org_id = str(resource.get("id") or "").strip()
    raw_types = resource.get("type")
    if org_id == PAYER_ORG_ID and not raw_types:
        return {
            **resource,
            "type": [{"coding": [{"system": ORG_TYPE_SYSTEM, "code": "payer", "display": "Payer"}]}],
        }
    retained_types, ntwk_displays, has_non_ntwk = _split_organization_type_entries(raw_types)
    if not has_non_ntwk or not ntwk_displays or not org_id:
        return resource
    existing_index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    if existing_index is None or not existing_index.is_loaded_from_storage:
        index = (
            existing_index
            if existing_index is not None
            else _NETWORK_INDEX_BY_SOURCE_ID.setdefault(SOURCE_ID, _NetworkIndex())
        )
        _record_group_networks(
            index,
            org_id=org_id,
            is_active=resource.get("active") is not False,
            ntwk_displays=ntwk_displays,
        )
    updated_identifiers = _append_network_tag_identifiers(resource.get("identifier"), ntwk_displays)
    return {**resource, "type": retained_types, "identifier": updated_identifiers}


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    raw_networks = resource.get("network")
    if index is None or not isinstance(raw_networks, list) or not raw_networks:
        return resource
    remapped_networks: list[Any] = []
    seen_refs: set[str] = set()
    has_changes = False
    for entry in raw_networks:
        if not isinstance(entry, dict):
            remapped_networks.append(entry)
            continue
        org_id = _organization_reference_id(entry.get("reference"))
        mapped_ids = index.network_ids_by_org_id.get(org_id) if org_id else None
        if not mapped_ids:
            remapped_networks.append(entry)
            continue
        has_changes = True
        for net_id in mapped_ids:
            net_ref = f"Organization/{net_id}"
            if net_ref in seen_refs:
                continue
            seen_refs.add(net_ref)
            net_entry_by_field: dict[str, Any] = {"reference": net_ref}
            display = index.display_by_network_id.get(net_id)
            if display:
                net_entry_by_field["display"] = display
            remapped_networks.append(net_entry_by_field)
    return {**resource, "network": remapped_networks} if has_changes else resource


def _qualification_nucc_concepts(raw_extensions: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_extensions, list):
        return []
    concepts: list[dict[str, Any]] = []
    for ext in raw_extensions:
        if not isinstance(ext, dict) or str(ext.get("url") or "").strip() != PLANNET_QUALIFICATION_URL:
            continue
        for nested in ext.get("extension") or []:
            if not isinstance(nested, dict) or nested.get("url") != "code":
                continue
            concept = nested.get("valueCodeableConcept")
            if not isinstance(concept, dict):
                continue
            nucc_codings = [
                coding
                for coding in concept.get("coding") or []
                if isinstance(coding, dict)
                and str(coding.get("system") or "").strip().lower() == NUCC_TAXONOMY_SYSTEM
                and str(coding.get("code") or "").strip()
            ]
            if nucc_codings:
                concepts.append({"coding": nucc_codings})
    return concepts


def _has_network_reference_extension(raw_extensions: Any) -> bool:
    if not isinstance(raw_extensions, list):
        return False
    return any(
        isinstance(ext, dict) and str(ext.get("url") or "").strip().lower() == PLANNET_NETWORK_REF_URL.lower()
        for ext in raw_extensions
    )


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    updated_by_field = resource
    raw_extensions = resource.get("extension")
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    org_ref = resource.get("organization")
    org_id = _organization_reference_id(org_ref.get("reference")) if isinstance(org_ref, dict) else None
    mapped_ids = index.network_ids_by_org_id.get(org_id) if (index is not None and org_id) else None
    if mapped_ids and not _has_network_reference_extension(raw_extensions):
        extensions = list(raw_extensions) if isinstance(raw_extensions, list) else []
        for net_id in mapped_ids:
            ref_by_field: dict[str, Any] = {"reference": f"Organization/{net_id}"}
            display = index.display_by_network_id.get(net_id) if index is not None else None
            if display:
                ref_by_field["display"] = display
            extensions.append({"url": PLANNET_NETWORK_REF_URL, "valueReference": ref_by_field})
        updated_by_field = {**updated_by_field, "extension": extensions}
    promoted_concepts = _qualification_nucc_concepts(raw_extensions)
    if promoted_concepts:
        specialties = (
            list(updated_by_field.get("specialty")) if isinstance(updated_by_field.get("specialty"), list) else []
        )
        existing_codes = {
            str(coding.get("code") or "").strip().upper()
            for concept in specialties
            if isinstance(concept, dict)
            for coding in concept.get("coding") or []
            if isinstance(coding, dict)
        }
        added_concepts = [
            concept
            for concept in promoted_concepts
            if any(str(coding.get("code") or "").strip().upper() not in existing_codes for coding in concept["coding"])
        ]
        if added_concepts:
            updated_by_field = {**updated_by_field, "specialty": [*specialties, *added_concepts]}
    return updated_by_field


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize Paramount Plan-Net payloads and root-relative fullUrls without mutating inputs."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType") if isinstance(resource.get("resourceType"), str) else None
    normalized_url = _normalize_resource_url(resource_type, resource_url)
    if resource_type == "InsurancePlan":
        return _normalize_insurance_plan(resource), normalized_url
    if resource_type == "Organization":
        return _normalize_organization(resource), normalized_url
    if resource_type == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), normalized_url
    if resource_type == "PractitionerRole":
        return _normalize_practitioner_role(resource), normalized_url
    return resource, normalized_url


def _extract_stored_network_tags(identifiers: Any) -> list[str]:
    if not isinstance(identifiers, list):
        return []
    displays: list[str] = []
    for entry in identifiers:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("system") or "").strip() != PARAMOUNT_ORG_NETWORK_TAG_SYSTEM:
            continue
        display = " ".join(str(entry.get("value") or "").split())
        if display and display not in displays:
            displays.append(display)
    return displays


async def _load_network_index_from_storage(directory: Any, dataset_id: str) -> _NetworkIndex:
    from process import provider_directory_uhc_scan as uhc_scan

    index = _NetworkIndex(dataset_id=dataset_id, is_loaded_from_storage=True)
    async for stored_org in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        org_id = stored_org.get("resource_id")
        if not isinstance(org_id, str) or not org_id:
            continue
        displays = _extract_stored_network_tags(stored_org.get("identifiers"))
        if displays:
            _record_group_networks(
                index,
                org_id=org_id,
                is_active=stored_org.get("active") is not False,
                ntwk_displays=displays,
            )
    _NETWORK_INDEX_BY_SOURCE_ID[SOURCE_ID] = index
    _LOGGER.info(
        "Paramount network index loaded from candidate storage: orgs=%d networks=%s",
        len(index.network_ids_by_org_id),
        sorted(index.display_by_network_id),
    )
    return index


async def prepare_network_index(
    directory: Any,
    *,
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    checkpoint_context: Any,
    resume_state: Any,
) -> Any | None:
    """Ensure the Paramount dual-tagged provider-group network index is loaded before role/affiliation scans."""
    if not is_source(directory, source_record) or resource_type not in NETWORK_DEPENDENT_RESOURCES:
        return None
    if checkpoint_context is not None:
        org_checkpoint = await directory._fetch_pagination_checkpoint(checkpoint_context, "Organization")
        if directory._clean_text(org_checkpoint.get("state")) != directory.PAGINATION_CHECKPOINT_COMPLETE:
            # Roles and affiliations scanned before every tagged group is stored would persist without networks.
            return _blocked_fetch_result(directory, model, resume_state)
    dataset_id = directory._clean_text(
        getattr(checkpoint_context, "dataset_id", None) or source_record.get("_endpoint_dataset_id")
    )
    existing = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
    if directory.is_source_storage_required() and dataset_id:
        if existing is not None and existing.is_loaded_from_storage and existing.dataset_id == dataset_id:
            return None
        await _load_network_index_from_storage(directory, dataset_id)
        return None
    if existing is not None:
        return None
    return _blocked_fetch_result(directory, model, resume_state)


def _blocked_fetch_result(directory: Any, model: type, resume_state: Any) -> Any:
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
        error=NETWORK_INDEX_PREREQUISITE_ERROR,
        fetch_mode="checkpointed_paged",
    )


def _canonical_network_organization_resource(
    *,
    network_id: str,
    display_name: str,
    is_active: bool,
) -> dict[str, Any]:
    return {
        "resourceType": "Organization",
        "id": network_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": PARAMOUNT_NETWORK_CODE_SYSTEM, "value": network_id}],
        "active": is_active,
        "type": [{"coding": [{"system": ORG_TYPE_SYSTEM, "code": "ntwk", "display": "Network"}]}],
        "name": display_name,
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}", "display": "Paramount"},
    }


def _parsed_canonical_network_rows(
    directory: Any,
    source_record: dict[str, Any],
    index: _NetworkIndex,
    run_id: str | None,
) -> list[dict[str, Any]]:
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    parsed_rows: list[dict[str, Any]] = []
    for net_id, display_name in sorted(index.display_by_network_id.items()):
        raw_org = _canonical_network_organization_resource(
            network_id=net_id,
            display_name=display_name,
            is_active=net_id in index.active_network_ids,
        )
        org_url = f"{API_BASE}/Organization/{net_id}"
        acquisition = directory.FHIRAcquisitionContext(
            self_url=org_url,
            fetch_url=f"{API_BASE}/Organization",
            fetch_mode="rest_bundle",
            semantic_projection_as_of=semantic_as_of,
        )
        parsed = directory.parse_fhir_resource(
            SOURCE_ID,
            raw_org,
            resource_url=org_url,
            acquisition=acquisition,
            run_id=run_id,
        )
        if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
            raise RuntimeError(f"paramount_canonical_network_parse_failed:{net_id}")
        parsed_rows.append(parsed[1])
    return parsed_rows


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
    """Persist canonical Paramount plannet-Network Organization rows after completed collection scans."""
    del timeout
    from process import provider_directory_paramount_partition as paramount_partition
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record):
        return
    checkpoint_ctx = source_record.get("_pagination_checkpoint_context")
    root_run_id = getattr(checkpoint_ctx, "acquisition_root_run_id", None) or run_id
    try:
        if not diagnostics_by_type or not all(
            uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()
        ):
            return
        org_diagnostic = diagnostics_by_type.get("Organization")
        if org_diagnostic is None:
            return
        dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
        index = _NETWORK_INDEX_BY_SOURCE_ID.get(SOURCE_ID)
        if directory.is_source_storage_required():
            if not dataset_id:
                org_diagnostic["error"] = NETWORK_CLOSURE_STORAGE_ERROR
                return
            if index is None or not index.is_loaded_from_storage or index.dataset_id != dataset_id:
                index = await _load_network_index_from_storage(directory, dataset_id)
        if index is None or not index.display_by_network_id:
            return
        parsed_rows = _parsed_canonical_network_rows(directory, source_record, index, run_id)
        written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
        count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
        org_diagnostic["paramount_networks"] = {
            "canonical_network_ids": sorted(index.display_by_network_id),
            "provider_group_count": len(index.network_ids_by_org_id),
            "rows_written": written,
        }
        _LOGGER.info(
            "Paramount canonical network Organization closure persisted %d rows (networks=%s)",
            written,
            sorted(index.display_by_network_id),
        )
    finally:
        reset_network_index(SOURCE_ID)
        paramount_partition.release_runtime(SOURCE_ID, root_run_id)


def _is_valid_partition_entry(part: Any, seen_ids: set[str]) -> bool:
    if (
        not isinstance(part, dict)
        or not isinstance(part.get("id"), str)
        or not part["id"]
        or part["id"] in seen_ids
        or part.get("s") not in {"a", "c"}
        or part.get("d") not in {"asc", "desc"}
        or part.get("af") not in _VALID_ACTIVE_FILTERS
        or type(part.get("sp")) is not int
        or part["sp"] < 1
        or (part.get("ep") is not None and (type(part.get("ep")) is not int or part["ep"] < part["sp"]))
        or type(part.get("cp")) is not int
        or part["cp"] < part["sp"]
        or type(part.get("p")) is not int
        or part["p"] < 0
        or type(part.get("r")) is not int
        or part["r"] < 0
    ):
        return False
    return True


def validate_partition_plan(plan: Any, resource_type: str, page_count_cap: int) -> dict[str, Any]:
    """Validate a persisted Paramount bidirectional page-partition plan before resuming."""
    if (
        not isinstance(plan, dict)
        or plan.get("version") != 1
        or plan.get("resource_type") != resource_type
        or type(plan.get("page_count")) is not int
        or not 1 <= plan["page_count"] <= page_count_cap
        or not isinstance(plan.get("partitions"), list)
        or not plan["partitions"]
        or not isinstance(plan.get("slices"), dict)
        or not plan["slices"]
    ):
        raise ValueError("paramount_partition_plan_invalid")
    seen_ids: set[str] = set()
    for part in plan["partitions"]:
        if not _is_valid_partition_entry(part, seen_ids):
            raise ValueError("paramount_partition_plan_invalid")
        seen_ids.add(part["id"])
    return plan


def _build_window_entries(
    *,
    slice_key: str,
    sort_dir: str,
    active_filter: str | None,
    max_page: int,
    window_pages: int,
    is_open_tail: bool,
) -> list[dict[str, Any]]:
    partitions: list[dict[str, Any]] = []
    page_start = 1
    window_idx = 0
    while page_start <= max_page:
        page_end = min(max_page, page_start + window_pages - 1)
        is_tail = is_open_tail and page_end >= max_page
        partitions.append(
            {
                "id": f"{slice_key}:{sort_dir}:w{window_idx}",
                "sl": slice_key,
                "d": sort_dir,
                "af": active_filter,
                "s": "a",
                "sp": page_start,
                "ep": None if is_tail else page_end,
                "cp": page_start,
                "p": 0,
                "r": 0,
            }
        )
        page_start = page_end + 1
        window_idx += 1
    return partitions


def build_slice_partitions(
    *,
    slice_key: str,
    active_filter: str | None,
    expected_total: int,
    page_count: int,
    window_pages: int = WINDOW_PAGES,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build single-direction or bidirectional _id-sorted page windows for one slice."""
    total_pages = max(1, (max(0, int(expected_total)) + page_count - 1) // page_count)
    is_bidirectional = total_pages > BIDIRECTIONAL_MIN_PAGES
    if not is_bidirectional:
        partitions = _build_window_entries(
            slice_key=slice_key,
            sort_dir="asc",
            active_filter=active_filter,
            max_page=total_pages,
            window_pages=window_pages,
            is_open_tail=True,
        )
        next_asc_page = total_pages + 1
    else:
        half_pages = (total_pages + 1) // 2 + MIDPOINT_OVERLAP_PAGES
        partitions = [
            *_build_window_entries(
                slice_key=slice_key,
                sort_dir="asc",
                active_filter=active_filter,
                max_page=half_pages,
                window_pages=window_pages,
                is_open_tail=False,
            ),
            *_build_window_entries(
                slice_key=slice_key,
                sort_dir="desc",
                active_filter=active_filter,
                max_page=half_pages,
                window_pages=window_pages,
                is_open_tail=False,
            ),
        ]
        next_asc_page = half_pages + 1
    slice_meta_by_field = {
        "active_filter": active_filter,
        "expected_total": int(expected_total),
        "bidirectional": is_bidirectional,
        "next_asc_page": next_asc_page,
        "asc_max_id": None,
        "desc_min_id": None,
        "asc_exhausted": False,
        "desc_exhausted": False,
    }
    return partitions, slice_meta_by_field
