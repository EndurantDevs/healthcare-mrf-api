# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Medical Mutual of Ohio public FHIR Provider Directory helpers."""

from __future__ import annotations

import re
import urllib.parse
from typing import Any

ENTRY_ID = "medmutual"
SOURCE_ID = "pdfhir_b31c3e0a0afeeffb55745e0a"
API_BASE = "https://fhirprovider.medmutual.com/provider/R4"
METADATA_URL = "https://fhirprovider.medmutual.com/provider/metadata"
DOC_URL = "https://www.medmutual.com/About-Medical-Mutual/Interoperability-Information"
PORTAL_URL = "https://fdp.edifecsfedcloud.com/#/portal/medical.mutual.of.ohio/home"

RESOURCES = (
    "Organization",
    "Location",
    "HealthcareService",
    "Practitioner",
    "PractitionerRole",
    "OrganizationAffiliation",
    "InsurancePlan",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = (
    "Organization",
    "Location",
    "HealthcareService",
    "Practitioner",
    "PractitionerRole",
    "OrganizationAffiliation",
    "InsurancePlan",
)

PAGE_COUNT = 200
REQUEST_TIMEOUT_SECONDS = 90
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 3

EXPIRED_CONTINUATION_ERROR = "medmutual_expired_continuation"
UNTRUSTED_PAGINATION_ERROR = "untrusted_medmutual_pagination_link"

PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
PLANNET_NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"
ACCEPTING_PATIENTS_CS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"

_EDIFECS_NEW_PATIENTS_URLS = frozenset(
    {
        "http://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/plannet-newpatients-extension",
        "https://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/plannet-newpatients-extension",
    }
)
_EDIFECS_ACCEPTING_SUB_URLS = frozenset(
    {
        "acceptingpatients",
        "http://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/plannet-acceptingpatients-extension",
        "https://hl7.org/fhir/us/davinci-pdex-plan-net/structuredefinition/plannet-acceptingpatients-extension",
    }
)
_ALLOWED_CONTINUATION_QUERY_NAMES = frozenset({"_getpages", "_getpagesoffset", "_count", "_bundletype", "_pretty"})
_ALLOWED_CONTINUATION_PATHS = frozenset({"/provider/R4", "/fhir-server/R4"})
_GETPAGES_TOKEN_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_CANONICAL_BASE_PARTS = urllib.parse.urlsplit(API_BASE)
_CANONICAL_HOST = (_CANONICAL_BASE_PARTS.hostname or "").lower()
_CANONICAL_PATH = _CANONICAL_BASE_PARTS.path.rstrip("/")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Medical Mutual of Ohio Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _is_valid_current_url(current_url: str) -> bool:
    try:
        parsed_current = urllib.parse.urlsplit(current_url)
        current_port = parsed_current.port
    except ValueError:
        return False
    current_path = parsed_current.path.rstrip("/")
    is_base_or_collection = current_path == _CANONICAL_PATH or (
        current_path.startswith(f"{_CANONICAL_PATH}/") and current_path[len(_CANONICAL_PATH) + 1 :] in RESOURCES
    )
    return bool(
        parsed_current.scheme.lower() == "https"
        and (parsed_current.hostname or "").lower() == _CANONICAL_HOST
        and current_port in {None, 443}
        and parsed_current.username is None
        and parsed_current.password is None
        and not parsed_current.fragment
        and is_base_or_collection
    )


def _is_trusted_continuation_origin(parsed_next: urllib.parse.SplitResult) -> bool:
    try:
        next_port = parsed_next.port
    except ValueError:
        return False
    if parsed_next.username is not None or parsed_next.password is not None or parsed_next.fragment:
        return False
    next_scheme = parsed_next.scheme.lower()
    next_host = (parsed_next.hostname or "").lower()
    next_path = parsed_next.path.rstrip("/")
    if next_host == _CANONICAL_HOST:
        return next_scheme == "https" and next_port in {None, 443} and next_path == _CANONICAL_PATH
    if next_host.endswith(".local") and len(next_host) > len(".local"):
        return next_scheme in {"http", "https"} and next_path in _ALLOWED_CONTINUATION_PATHS
    return False


def _is_valid_continuation_query(query_text: str) -> bool:
    query_pairs = urllib.parse.parse_qsl(query_text, keep_blank_values=True)
    if not query_pairs:
        return False
    if any(param_name.lower() not in _ALLOWED_CONTINUATION_QUERY_NAMES for param_name, _ in query_pairs):
        return False
    getpages_tokens = [param_val for param_name, param_val in query_pairs if param_name.lower() == "_getpages"]
    offset_tokens = [param_val for param_name, param_val in query_pairs if param_name.lower() == "_getpagesoffset"]
    count_tokens = [param_val for param_name, param_val in query_pairs if param_name.lower() == "_count"]
    bundletype_tokens = [param_val for param_name, param_val in query_pairs if param_name.lower() == "_bundletype"]
    pretty_tokens = [param_val for param_name, param_val in query_pairs if param_name.lower() == "_pretty"]
    has_valid_token = len(getpages_tokens) == 1 and bool(_GETPAGES_TOKEN_RE.fullmatch(getpages_tokens[0]))
    has_valid_offset = len(offset_tokens) == 1 and offset_tokens[0].isascii() and offset_tokens[0].isdigit()
    has_valid_count = not count_tokens or (
        len(count_tokens) == 1
        and count_tokens[0].isascii()
        and count_tokens[0].isdigit()
        and 1 <= int(count_tokens[0]) <= PAGE_COUNT
    )
    has_valid_bundletype = not bundletype_tokens or bundletype_tokens == ["searchset"]
    has_valid_pretty = not pretty_tokens or (len(pretty_tokens) == 1 and pretty_tokens[0].lower() in {"true", "false"})
    return has_valid_token and has_valid_offset and has_valid_count and has_valid_bundletype and has_valid_pretty


def resolved_next_url(api_base: str, current_url: str, next_link: str) -> str:
    """Validate and rewrite HAPI _getpages continuation links onto the canonical public base."""
    if api_base != API_BASE or not _is_valid_current_url(current_url):
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    joined_url = urllib.parse.urljoin(current_url, next_link)
    parsed_next = urllib.parse.urlsplit(joined_url)
    if not _is_trusted_continuation_origin(parsed_next) or not _is_valid_continuation_query(parsed_next.query):
        raise ValueError(UNTRUSTED_PAGINATION_ERROR)
    return f"{API_BASE}?{parsed_next.query}"


def _canonical_resource_url(resource: dict[str, Any], resource_url: str | None) -> str | None:
    resource_type = resource.get("resourceType")
    resource_id = resource.get("id")
    if (
        isinstance(resource_type, str)
        and resource_type in RESOURCES
        and isinstance(resource_id, str)
        and _SAFE_RESOURCE_ID_RE.fullmatch(resource_id.strip())
    ):
        canonical_url = f"{API_BASE}/{resource_type}/{resource_id.strip()}"
        if not resource_url or not resource_url.startswith(f"{API_BASE}/"):
            return canonical_url
    return resource_url


def _has_network_profile(resource: dict[str, Any]) -> bool:
    meta_by_field = resource.get("meta")
    if not isinstance(meta_by_field, dict):
        return False
    profiles = meta_by_field.get("profile")
    if not isinstance(profiles, list):
        return False
    target_profile = PLANNET_NETWORK_PROFILE.lower()
    return any(
        isinstance(profile_uri, str) and profile_uri.strip().split("|", 1)[0].rstrip("/").lower() == target_profile
        for profile_uri in profiles
    )


def _has_network_type_code(type_entries: list[Any]) -> bool:
    """Only the Plan-Net OrgTypeCS ntwk coding counts; text or another system's ntwk does not."""
    org_type_system = ORG_TYPE_SYSTEM.lower()
    for concept_by_field in type_entries:
        if not isinstance(concept_by_field, dict):
            continue
        codings = concept_by_field.get("coding")
        if not isinstance(codings, list):
            continue
        for coding_by_field in codings:
            if (
                isinstance(coding_by_field, dict)
                and str(coding_by_field.get("system") or "").strip().rstrip("/").lower() == org_type_system
                and str(coding_by_field.get("code") or "").strip().lower() == "ntwk"
            ):
                return True
    return False


def _normalize_network_organization(resource: dict[str, Any]) -> dict[str, Any]:
    """Ensure plannet-Network Organizations carry the canonical Plan-Net ntwk type coding."""
    if not _has_network_profile(resource):
        return resource
    raw_types = resource.get("type")
    type_entries = list(raw_types) if isinstance(raw_types, list) else []
    if _has_network_type_code(type_entries):
        return resource
    type_entries.append(
        {
            "coding": [
                {
                    "system": ORG_TYPE_SYSTEM,
                    "code": "ntwk",
                    "display": "Network",
                }
            ]
        }
    )
    return {**resource, "type": type_entries}


def _normalized_url_key(raw_url: Any) -> str:
    return str(raw_url or "").strip().split("|", 1)[0].rstrip("/").lower()


def _extract_boolean_accepting_patients(nested_extensions: list[Any]) -> tuple[bool | None, list[Any]]:
    accepting_flag: bool | None = None
    remaining_extensions: list[Any] = []
    for sub_extension in nested_extensions:
        if (
            isinstance(sub_extension, dict)
            and _normalized_url_key(sub_extension.get("url")) in _EDIFECS_ACCEPTING_SUB_URLS
            and isinstance(sub_extension.get("valueBoolean"), bool)
        ):
            if accepting_flag is None:
                accepting_flag = sub_extension["valueBoolean"]
            continue
        remaining_extensions.append(sub_extension)
    return accepting_flag, remaining_extensions


def _normalize_new_patients_extensions(resource: dict[str, Any]) -> dict[str, Any]:
    """Normalize Edifecs boolean plannet-newpatients extensions to standard Plan-Net newpatients."""
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource
    has_changes = False
    normalized_extensions: list[Any] = []
    for extension_by_field in raw_extensions:
        if not isinstance(extension_by_field, dict):
            normalized_extensions.append(extension_by_field)
            continue
        ext_url_key = _normalized_url_key(extension_by_field.get("url"))
        nested_extensions = extension_by_field.get("extension")
        if ext_url_key not in _EDIFECS_NEW_PATIENTS_URLS or not isinstance(nested_extensions, list):
            normalized_extensions.append(extension_by_field)
            continue
        accepting_flag, remaining_extensions = _extract_boolean_accepting_patients(nested_extensions)
        if accepting_flag is None:
            normalized_extensions.append(extension_by_field)
            continue
        has_changes = True
        normalized_extensions.append(
            {
                "url": PLANNET_NEW_PATIENTS_URL,
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": ACCEPTING_PATIENTS_CS_URL,
                                    "code": "newpt" if accepting_flag else "nopt",
                                }
                            ]
                        },
                    },
                    *remaining_extensions,
                ],
            }
        )
    if not has_changes:
        return resource
    return {**resource, "extension": normalized_extensions}


def _is_undefined_display_placeholder(reference_by_field: Any) -> bool:
    if not isinstance(reference_by_field, dict):
        return False
    if reference_by_field.get("reference"):
        return False
    return str(reference_by_field.get("display") or "").strip().lower() == "undefined"


def _normalize_insurance_plan(resource: dict[str, Any]) -> dict[str, Any]:
    """Strip placeholder ownedBy/administeredBy entries whose only field is display='undefined'."""
    updated_plan_by_field: dict[str, Any] | None = None
    for ref_field in ("ownedBy", "administeredBy"):
        if _is_undefined_display_placeholder(resource.get(ref_field)):
            if updated_plan_by_field is None:
                updated_plan_by_field = dict(resource)
            updated_plan_by_field.pop(ref_field, None)
    return updated_plan_by_field if updated_plan_by_field is not None else resource


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize Medical Mutual resources and canonicalize leaked internal fullUrl hosts."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    canonical_url = _canonical_resource_url(resource, resource_url)
    resource_type = resource.get("resourceType")
    if resource_type == "Organization":
        return _normalize_network_organization(resource), canonical_url
    if resource_type in {"PractitionerRole", "HealthcareService"}:
        return _normalize_new_patients_extensions(resource), canonical_url
    if resource_type == "InsurancePlan":
        return _normalize_insurance_plan(resource), canonical_url
    return resource, canonical_url
