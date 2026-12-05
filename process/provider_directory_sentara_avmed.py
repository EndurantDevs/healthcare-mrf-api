# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Sentara Health Plans / Optima Health / AvMed public Plan-Net FHIR Provider Directory helpers."""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any
from urllib.parse import parse_qsl, urljoin, urlsplit

from process.provider_directory_projection_fhir_values import is_valid_npi

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "sentara-avmed"
ORG_NAME = "Sentara Health Plans / Optima Health / AvMed"
PAYER_ORGANIZATION_NAME = "Sentara Health Plans"
SOURCE_ID = "pdfhir_9f506b78e8a6b7b9c6e1a733"
API_BASE = "https://shpp.interop.sentara.com/shpp/api/plannet"
DOC_URL = "https://www.sentara.com/en/health-plans/vendor/machine-readable-data"
AVMED_DOC_URL = "https://www.avmed.org/en/for-developers"
# AvMed's documented base serves the same backend (identical ordered IDs, links rewritten to API_BASE);
# it is deliberately not registered so the shared directory is acquired once.
AVMED_ALIAS_API_BASE = "https://avmp.interop.avmed.com/avmp/api/plannet"

RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
)
FETCH_ORDER = (
    "InsurancePlan",
    "HealthcareService",
    "OrganizationAffiliation",
    "Organization",
    "Practitioner",
    "Location",
    "PractitionerRole",
)
EXPECTED_NONEMPTY_RESOURCES = RESOURCES

PAGE_COUNT = 1000
PAGE_COUNT_CAPS: dict[str, int] = {
    "InsurancePlan": 250,
    "HealthcareService": 250,
    "OrganizationAffiliation": 250,
    "Organization": 250,
    "Location": 1000,
    "Practitioner": 1000,
    "PractitionerRole": 1000,
}
MAX_CONTINUATION_PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 90
REQUEST_INTERVAL_SECONDS = 0.1
RESOURCE_SCAN_CONCURRENCY = 4
PAST_END_CONFIRM_DELAY_SECONDS = 0.5

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
NON_NPI_IDENTIFIER_SYSTEM = "https://shpp.interop.sentara.com/shpp/api/plannet/identifier/provider-id"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_ORGANIZATION_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Organization"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"

ORGANIZATION_CLOSURE_STORAGE_ERROR = "sentara_avmed_organization_closure_storage_required"
ORGANIZATION_FETCH_FAILED_ERROR = "sentara_avmed_organization_fetch_failed"

_ALLOWED_CONTINUATION_QUERY_KEYS = frozenset({"_count", "page"})
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_API_BASE_PARTS = urlsplit(API_BASE)
_RESOURCE_SET = frozenset(RESOURCES)


def is_api_base(api_base: str | None) -> bool:
    """Match only the canonical Sentara / Optima Health / AvMed Plan-Net base."""
    return isinstance(api_base, str) and api_base.rstrip("/") == API_BASE


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Sentara / Optima Health / AvMed Provider Directory source."""
    return is_api_base(
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    )


def is_request_url(url: str) -> bool:
    """Scope no-redirect HTTPS transport strictly to the canonical Plan-Net base."""
    if not isinstance(url, str) or not url:
        return False
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    return bool(
        parsed.scheme == "https"
        and parsed.hostname == _API_BASE_PARTS.hostname
        and port in {None, 443}
        and parsed.username is None
        and parsed.password is None
        and not parsed.fragment
        and (parsed.path == _API_BASE_PARTS.path or parsed.path.startswith(f"{_API_BASE_PARTS.path}/"))
    )


def request_headers() -> dict[str, str]:
    """Return gateway-accepted browser headers for anonymous Plan-Net fetches."""
    return {"User-Agent": BROWSER_USER_AGENT}


def _positive_int(raw_value: str) -> int | None:
    if not raw_value or not raw_value.isdigit():
        return None
    parsed = int(raw_value)
    return parsed if parsed > 0 else None


def _collection_resource_for_path(path: str) -> str | None:
    prefix = f"{_API_BASE_PARTS.path}/"
    if not path.startswith(prefix):
        return None
    remainder = path[len(prefix) :]
    if "/" in remainder or remainder not in _RESOURCE_SET:
        return None
    return remainder


def _parse_page_query(query: str) -> tuple[int | None, int | None] | None:
    """Parse strict (_count, page) search parameters; return None on unexpected keys or duplicates."""
    values_by_key: dict[str, int] = {}
    for key, raw_value in parse_qsl(query, keep_blank_values=True):
        if key not in _ALLOWED_CONTINUATION_QUERY_KEYS or key in values_by_key:
            return None
        parsed_value = _positive_int(raw_value)
        if parsed_value is None:
            return None
        values_by_key[key] = parsed_value
    return values_by_key.get("_count"), values_by_key.get("page")


def _collection_continuation_resource(url: str) -> str | None:
    """Return the collection resource name when url is a page >= 2 search continuation."""
    if not is_request_url(url):
        return None
    parsed = urlsplit(url)
    resource_type = _collection_resource_for_path(parsed.path)
    if resource_type is None:
        return None
    query_values = _parse_page_query(parsed.query)
    if query_values is None:
        return None
    _count_value, page_value = query_values
    if page_value is None or page_value < 2:
        return None
    return resource_type


def _is_hipaas_not_found_payload(payload: Any, resource_type: str) -> bool:
    """Match only HiPaaS zero-match / past-end collection 404 bodies, never gateway 404s."""
    if not isinstance(payload, dict) or set(payload.keys()) != {"message"}:
        return False
    return str(payload.get("message") or "").strip() == f"{resource_type} not found"


def _empty_searchset_bundle(url: str) -> dict[str, Any]:
    return {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [],
        "link": [{"relation": "self", "url": url}],
    }


def resolved_next_url(api_base: str | None, current_url: str, next_link: str) -> str:
    """Validate same-collection strictly advancing page continuation links."""
    if not is_api_base(api_base) or not isinstance(next_link, str) or not next_link.strip():
        raise ValueError("untrusted_sentara_avmed_pagination_link")
    candidate = urljoin(current_url, next_link.strip())
    if "\\" in candidate or any(ord(ch) < 33 for ch in candidate):
        raise ValueError("untrusted_sentara_avmed_pagination_link")
    try:
        parsed_current = urlsplit(current_url)
        parsed_next = urlsplit(candidate)
    except ValueError as exc:
        raise ValueError("untrusted_sentara_avmed_pagination_link") from exc
    if (
        not is_request_url(candidate)
        or "%" in parsed_next.path
        or parsed_next.path != parsed_current.path
        or _collection_resource_for_path(parsed_next.path) is None
    ):
        raise ValueError("untrusted_sentara_avmed_pagination_link")
    current_params = _parse_page_query(parsed_current.query)
    next_params = _parse_page_query(parsed_next.query)
    if current_params is None or next_params is None:
        raise ValueError("untrusted_sentara_avmed_pagination_link")
    current_count, current_page = current_params
    next_count, next_page = next_params
    expected_page = (current_page or 1) + 1
    if next_page != expected_page:
        raise ValueError("untrusted_sentara_avmed_pagination_link")
    # A next link must keep the requested page size, or page-number boundaries shift between pages.
    if next_count != current_count or (next_count is not None and next_count > MAX_CONTINUATION_PAGE_COUNT):
        raise ValueError("untrusted_sentara_avmed_pagination_link")
    return candidate


async def _fetch_once(
    directory: Any,
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    extra_headers = request_headers()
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
            extra_headers=extra_headers,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        extra_headers=extra_headers,
        allow_gzip=True,
    )


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous Plan-Net JSON and confirm clean past-end 404 continuations."""
    del source_record
    status, response_payload, error, elapsed_ms = await _fetch_once(directory, url, timeout=timeout)
    continuation_resource = _collection_continuation_resource(url)
    if (
        continuation_resource is not None
        and status == 404
        and error is None
        and _is_hipaas_not_found_payload(response_payload, continuation_resource)
    ):
        await asyncio.sleep(PAST_END_CONFIRM_DELAY_SECONDS)
        confirm_status, confirm_payload, confirm_error, confirm_elapsed = await _fetch_once(
            directory, url, timeout=timeout
        )
        total_elapsed = elapsed_ms + confirm_elapsed
        if (
            confirm_status == 404
            and confirm_error is None
            and _is_hipaas_not_found_payload(confirm_payload, continuation_resource)
        ):
            return 200, _empty_searchset_bundle(url), None, total_elapsed
        return confirm_status, confirm_payload, confirm_error, total_elapsed
    return status, response_payload, error, elapsed_ms


def _is_valueless_identifier(identifier: dict[str, Any]) -> bool:
    return not any(
        identifier.get(field) not in (None, "", [], {}) for field in ("value", "type", "use", "assigner", "period")
    )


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


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Strip valueless identifier stubs and quarantine non-Luhn us-npi values."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    return _normalize_identifiers(resource), resource_url


def canonical_network_organization_resource(
    resource_id: str,
    name: str,
    *,
    part_of_ref: str | None = None,
) -> dict[str, Any]:
    """Build a plannet-Network Organization derived from live InsurancePlan network references."""
    payload: dict[str, Any] = {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "active": True,
        "type": [
            {
                "coding": [
                    {
                        "system": ORG_TYPE_SYSTEM,
                        "code": "ntwk",
                        "display": "Network",
                    }
                ]
            }
        ],
        "name": name,
    }
    if part_of_ref:
        payload["partOf"] = {"reference": part_of_ref, "type": "Organization"}
    return payload


def canonical_payer_organization_resource(
    resource_id: str,
    name: str = PAYER_ORGANIZATION_NAME,
) -> dict[str, Any]:
    """Build a plannet-Organization payer row derived from InsurancePlan ownedBy/administeredBy."""
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_ORGANIZATION_PROFILE]},
        "active": True,
        "type": [
            {
                "coding": [
                    {
                        "system": ORG_TYPE_SYSTEM,
                        "code": "payer",
                        "display": "Payer",
                    }
                ]
            }
        ],
        "name": name,
    }


def _safe_organization_id(directory: Any, reference: Any) -> str | None:
    if not isinstance(reference, str) or not reference.strip():
        return None
    identity = directory._organization_reference_identity(reference)
    if not identity or not identity.startswith("organization/"):
        return None
    resource_id = identity.split("/", 1)[1].strip()
    if resource_id in {"", ".", ".."} or not _SAFE_RESOURCE_ID_RE.fullmatch(resource_id):
        return None
    return resource_id


async def _missing_insurance_plan_organizations(
    directory: Any,
    dataset_id: str,
) -> tuple[dict[str, tuple[str, str | None]], list[str]]:
    """Collect missing InsurancePlan network and payer Organization IDs from candidate storage."""
    from process import provider_directory_uhc_scan as uhc_scan

    existing_org_ids: set[str] = set()
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        resource_id = directory._clean_text(stored_row.get("resource_id"))
        if resource_id:
            existing_org_ids.add(resource_id)

    network_names_by_id: dict[str, list[str]] = {}
    network_owner_by_id: dict[str, str] = {}
    payer_ids: set[str] = set()
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "InsurancePlan"):
        plan_name = directory._clean_text(stored_row.get("name"))
        owned_id = _safe_organization_id(directory, stored_row.get("owned_by_ref"))
        admin_id = _safe_organization_id(directory, stored_row.get("administered_by_ref"))
        for payer_id in (owned_id, admin_id):
            if payer_id and payer_id not in existing_org_ids:
                payer_ids.add(payer_id)
        owner_ref = f"Organization/{owned_id}" if owned_id else None
        for reference in stored_row.get("network_refs") or ():
            network_id = _safe_organization_id(directory, reference)
            if not network_id or network_id in existing_org_ids:
                continue
            plan_names = network_names_by_id.setdefault(network_id, [])
            if plan_name:
                plan_names.append(plan_name)
            if owner_ref and network_id not in network_owner_by_id:
                network_owner_by_id[network_id] = owner_ref

    missing_network_by_id: dict[str, tuple[str, str | None]] = {}
    for network_id in sorted(network_names_by_id):
        unique_names = sorted(set(network_names_by_id[network_id]))
        network_name = " / ".join(unique_names) or f"{PAYER_ORGANIZATION_NAME} network {network_id}"
        missing_network_by_id[network_id] = (network_name, network_owner_by_id.get(network_id))
    missing_payers = sorted(payer_ids - set(missing_network_by_id))
    return missing_network_by_id, missing_payers


async def _resolve_missing_organization(
    directory: Any,
    source_record: dict[str, Any],
    org_id: str,
    *,
    fallback_resource: dict[str, Any],
    timeout: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """Fetch a referenced Organization or fall back only after a HiPaaS `Organization not found` 404."""
    org_url = f"{API_BASE}/Organization/{org_id}"
    status, response_by_field, error, _ = await directory._fetch_source_json(source_record, org_url, timeout=timeout)
    if (
        status == 200
        and not error
        and isinstance(response_by_field, dict)
        and response_by_field.get("resourceType") == "Organization"
        and response_by_field.get("id") == org_id
    ):
        return response_by_field, "rest_read"
    if status == 404 and not error and _is_hipaas_not_found_payload(response_by_field, "Organization"):
        return fallback_resource, "rest_bundle"
    return None, None


def _parse_organization_row(
    directory: Any,
    org_id: str,
    raw_org: dict[str, Any],
    *,
    fetch_mode: str,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any]:
    org_url = f"{API_BASE}/Organization/{org_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=org_url if fetch_mode == "rest_read" else f"{API_BASE}/Organization",
        fetch_mode=fetch_mode,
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
        raise RuntimeError(f"sentara_avmed_organization_parse_failed:{org_id}")
    return parsed[1]


async def _build_missing_organization_rows(
    directory: Any,
    source_record: dict[str, Any],
    missing_networks: dict[str, tuple[str, str | None]],
    missing_payers: list[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[list[dict[str, Any]] | None, dict[str, list[str]], str | None]:
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    parsed_rows: list[dict[str, Any]] = []
    outcome_ids_by_bucket: dict[str, list[str]] = {
        "fetched_network_ids": [],
        "synthesized_network_ids": [],
        "fetched_payer_ids": [],
        "synthesized_payer_ids": [],
    }
    candidates: list[tuple[str, str, dict[str, Any]]] = [
        (payer_id, "payer", canonical_payer_organization_resource(payer_id)) for payer_id in missing_payers
    ]
    candidates.extend(
        (network_id, "network", canonical_network_organization_resource(network_id, name, part_of_ref=part_of_ref))
        for network_id, (name, part_of_ref) in missing_networks.items()
    )
    for org_id, kind, fallback_resource in candidates:
        raw_org, fetch_mode = await _resolve_missing_organization(
            directory,
            source_record,
            org_id,
            fallback_resource=fallback_resource,
            timeout=timeout,
        )
        if raw_org is None or fetch_mode is None:
            return None, outcome_ids_by_bucket, f"{ORGANIZATION_FETCH_FAILED_ERROR}:{org_id}"
        bucket = f"{'fetched' if fetch_mode == 'rest_read' else 'synthesized'}_{kind}_ids"
        outcome_ids_by_bucket[bucket].append(org_id)
        parsed_rows.append(
            _parse_organization_row(
                directory,
                org_id,
                raw_org,
                fetch_mode=fetch_mode,
                semantic_as_of=semantic_as_of,
                run_id=run_id,
            )
        )
    return parsed_rows, outcome_ids_by_bucket, None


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
    """Resolve or synthesize missing InsurancePlan network and payer Organizations after scan."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    org_diagnostic = diagnostics_by_type.get("Organization")
    if (
        org_diagnostic is None
        or "InsurancePlan" not in diagnostics_by_type
        or not directory.is_source_storage_required()
    ):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        org_diagnostic["error"] = ORGANIZATION_CLOSURE_STORAGE_ERROR
        return
    missing_networks, missing_payers = await _missing_insurance_plan_organizations(directory, dataset_id)
    if not missing_networks and not missing_payers:
        return
    parsed_rows, outcome_ids, fetch_error = await _build_missing_organization_rows(
        directory,
        source_record,
        missing_networks,
        missing_payers,
        timeout=timeout,
        run_id=run_id,
    )
    if fetch_error is not None or parsed_rows is None:
        org_diagnostic["error"] = fetch_error or ORGANIZATION_FETCH_FAILED_ERROR
        return
    written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["sentara_avmed_organizations"] = {
        "resolved_network_ids": sorted(missing_networks),
        "resolved_payer_ids": missing_payers,
        **outcome_ids,
        "rows_written": written,
    }
    _LOGGER.info(
        "Sentara/AvMed Organization closure persisted %d rows (networks=%d payers=%d)",
        written,
        len(missing_networks),
        len(missing_payers),
    )
