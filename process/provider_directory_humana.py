# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Humana directory gateway and collection-scoped continuations."""

import re
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

SOURCE_ID = "pdfhir_00a3d35311756763d420b0d6"
API_BASE = "https://apis.humana.com/v1/provider-directory-fhir"
LEGACY_BASE = "https://fhir.humana.com/api"
KEY_HEADER = "X-APIKEY"
RESOURCES = ("HealthcareService", "InsurancePlan", "Location", "Organization", "Practitioner", "PractitionerRole")
REQUEST_PATHS = frozenset(f"{API_BASE}/{name}" for name in (*RESOURCES, "metadata"))
_REFERENCE_RESOURCE_TYPES = frozenset((*RESOURCES, "Endpoint", "OrganizationAffiliation"))
_REFERENCE_PREFIXES = (f"{LEGACY_BASE}/", f"{API_BASE}/")
_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_SINGLE_REF_FIELDS = (
    "practitioner",
    "organization",
    "participatingOrganization",
    "partOf",
    "managingOrganization",
    "providedBy",
    "ownedBy",
    "administeredBy",
)
_LIST_REF_FIELDS = (
    "location",
    "healthcareService",
    "network",
    "insurancePlan",
    "endpoint",
    "coverageArea",
)
_PLAN_BACKBONE_REF_FIELDS = ("network", "coverageArea")


def next_url(current_url: str, link: str) -> str:
    """Replace only the retired collection prefix, preserving the opaque query verbatim."""
    collection = current_url.partition("?")[0]
    resource = collection.rsplit("/", 1)[-1]
    target, _, query = link.partition("?")
    if (
        resource not in RESOURCES
        or collection != f"{API_BASE}/{resource}"
        or target not in {collection, f"{LEGACY_BASE}/{resource}", ""}
        or "#" in link
        or "\\" in link
        or any(ord(char) < 33 or ord(char) > 126 for char in link)
    ):
        raise ValueError("untrusted_pagination_link")
    tokens = parse_qs(query, keep_blank_values=True).get("_continuationToken", [])
    if len(tokens) != 1 or not tokens[0]:
        raise ValueError("untrusted_pagination_link")
    return f"{collection}?{query}"


def gateway_override(directory, seed_row_by_field):
    """Keep the original source identity while using the gateway's searchable collections."""
    supported_resources = list(RESOURCES)
    return {
        "api_base": API_BASE,
        "canonical_api_base": API_BASE,
        "source_identity_api_base": LEGACY_BASE,
        "plan_name": None,
        "requires_registration": True,
        "requires_api_key": True,
        "auth_type": "api_key",
        "last_validated_status": "valid",
        "endpoints": {
            field: f"{API_BASE}/{resource}?_total=none" if resource in RESOURCES else None
            for resource, field in directory.RESOURCE_ENDPOINT_FIELDS.items()
        },
        "metadata": {
            "provider_directory_override": "humana_directory_gateway",
            "provider_directory_override_reason": "Carrier-wide FHIR gateway with API key access.",
            "provider_directory_previous_api_base": directory._clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": API_BASE,
            "provider_directory_confirmed_metadata_url": f"{API_BASE}/metadata",
            "provider_directory_supported_resources": supported_resources,
            "provider_directory_fully_enumerable_resources": supported_resources,
            "provider_directory_expected_nonempty_resources": supported_resources,
            "provider_directory_coverage_mode": "carrier_directory",
            "provider_directory_directory_scope": "carrier",
            "provider_directory_plan_provenance_neutralized": True,
            "provider_directory_acquisition_enabled": True,
            "provider_directory_original_alias": {
                "org_name": directory._clean_text(seed_row_by_field.get("org_name")),
                "plan_name": directory._clean_text(seed_row_by_field.get("plan_name")),
                "api_base": directory._canonical_base(seed_row_by_field.get("api_base")),
            },
        },
    }


def _smaller_continuation(url, payload):
    """Change only a literal page size, keeping the issued cursor byte for byte."""
    fault = payload.get("fault") if isinstance(payload, dict) else None
    detail = fault.get("detail") if isinstance(fault, dict) else None
    if not isinstance(detail, dict) or detail.get("errorcode") != "protocol.http.TooBigBody":
        return None
    try:
        next_url(url, url)
    except ValueError:
        return None
    collection, _, query = url.partition("?")
    counts = parse_qs(query, keep_blank_values=True).get("_count", [])
    if len(counts) != 1 or counts[0] not in {"100", "10"}:
        return None
    parts = query.split("&")
    field = f"_count={counts[0]}"
    if field not in parts:
        return None
    parts[parts.index(field)] = "_count=10" if counts[0] == "100" else "_count=1"
    return f"{collection}?{'&'.join(parts)}"


async def retry_oversized_page(directory, source, url, result, timeout):
    """Retry a gateway size fault through normal admission, stopping at one resource."""
    base = directory._canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if base != API_BASE:
        return result
    while result[0] == 502 and result[2] is None and directory._source_retry_after_seconds(result[1]) is None:
        smaller = _smaller_continuation(url, result[1])
        if not smaller:
            break
        elapsed = result[3]
        url = smaller
        result = await directory._fetch_source_json_once(source, url, timeout=timeout)
        result = directory._source_fetch_result_with_elapsed(result, elapsed + result[3])
    return result


def _relative_humana_reference(raw_reference: Any) -> str | None:
    if not isinstance(raw_reference, str):
        return None
    stripped = raw_reference.strip()
    matched_prefix = next((prefix for prefix in _REFERENCE_PREFIXES if stripped.startswith(prefix)), None)
    if matched_prefix is None:
        return None
    parsed = urlsplit(stripped)
    if parsed.query or parsed.fragment:
        return None
    remainder = stripped[len(matched_prefix) :]
    segments = [unquote(segment) for segment in remainder.split("/") if segment]
    if len(segments) != 2 or remainder.startswith("/") or remainder.endswith("/"):
        return None
    ref_type, ref_id = segments
    if ref_type not in _REFERENCE_RESOURCE_TYPES or not _FHIR_ID_RE.fullmatch(ref_id):
        return None
    return f"{ref_type}/{ref_id}"


def _normalize_ref_object(ref_by_field: Any) -> tuple[Any, bool]:
    if not isinstance(ref_by_field, dict):
        return ref_by_field, False
    relative = _relative_humana_reference(ref_by_field.get("reference"))
    if relative is None:
        return ref_by_field, False
    return {**ref_by_field, "reference": relative}, True


def _normalize_references(raw_references: Any) -> tuple[Any, bool]:
    if not isinstance(raw_references, list):
        return raw_references, False
    has_changes = False
    normalized_refs: list[Any] = []
    for entry in raw_references:
        updated, is_changed = _normalize_ref_object(entry)
        has_changes = has_changes or is_changed
        normalized_refs.append(updated)
    return (normalized_refs, True) if has_changes else (raw_references, False)


def _normalize_extensions(raw_extensions: Any) -> tuple[Any, bool]:
    if not isinstance(raw_extensions, list):
        return raw_extensions, False
    has_changes = False
    updated_list: list[Any] = []
    for ext_by_field in raw_extensions:
        if not isinstance(ext_by_field, dict):
            updated_list.append(ext_by_field)
            continue
        updated_ext = ext_by_field
        is_ext_changed = False
        if "valueReference" in ext_by_field:
            norm_ref, is_ref_changed = _normalize_ref_object(ext_by_field.get("valueReference"))
            if is_ref_changed:
                updated_ext = {**updated_ext, "valueReference": norm_ref}
                is_ext_changed = True
        if "extension" in ext_by_field:
            norm_nested, is_nested_changed = _normalize_extensions(ext_by_field.get("extension"))
            if is_nested_changed:
                updated_ext = {**updated_ext, "extension": norm_nested}
                is_ext_changed = True
        has_changes = has_changes or is_ext_changed
        updated_list.append(updated_ext)
    return (updated_list, True) if has_changes else (raw_extensions, False)


def _normalize_plan_backbones(raw_entries: Any) -> tuple[Any, bool]:
    if not isinstance(raw_entries, list):
        return raw_entries, False
    has_changes = False
    updated_entries: list[Any] = []
    for entry in raw_entries:
        if not isinstance(entry, dict):
            updated_entries.append(entry)
            continue
        updated_entry = entry
        is_entry_changed = False
        for field_name in _PLAN_BACKBONE_REF_FIELDS:
            if field_name not in entry:
                continue
            norm_refs, is_refs_changed = _normalize_references(entry.get(field_name))
            if is_refs_changed:
                updated_entry = {**updated_entry, field_name: norm_refs}
                is_entry_changed = True
        has_changes = has_changes or is_entry_changed
        updated_entries.append(updated_entry)
    return (updated_entries, True) if has_changes else (raw_entries, False)


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Rewrite Humana legacy and gateway absolute references to canonical relative ResourceType/id form."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    updated: dict[str, Any] | None = None
    for field_name in _SINGLE_REF_FIELDS:
        if field_name in resource:
            norm_ref, is_changed = _normalize_ref_object(resource[field_name])
            if is_changed:
                updated = dict(resource) if updated is None else updated
                updated[field_name] = norm_ref
    for field_name in _LIST_REF_FIELDS:
        if field_name in resource:
            norm_refs, is_changed = _normalize_references(resource[field_name])
            if is_changed:
                updated = dict(resource) if updated is None else updated
                updated[field_name] = norm_refs
    if resource.get("resourceType") == "InsurancePlan":
        for backbone_field in ("plan", "coverage"):
            if backbone_field in resource:
                norm_entries, is_changed = _normalize_plan_backbones(resource[backbone_field])
                if is_changed:
                    updated = dict(resource) if updated is None else updated
                    updated[backbone_field] = norm_entries
    if "extension" in resource:
        norm_exts, is_changed = _normalize_extensions(resource["extension"])
        if is_changed:
            updated = dict(resource) if updated is None else updated
            updated["extension"] = norm_exts
    return (updated if updated is not None else resource), resource_url
