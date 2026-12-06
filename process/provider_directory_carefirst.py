# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CareFirst BlueCross BlueShield public CMS Interop 1.0 FHIR Provider Directory connector."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from process.provider_directory_identifier_policy import explicit_npi, identifier_descriptor
from process.provider_directory_projection_fhir_values import is_valid_npi

_LOGGER = logging.getLogger(__name__)

DOC_URL = "https://developer.carefirst.com/product/fhir-provider-directory"
RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
FETCH_ORDER = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
    "OrganizationAffiliation",
)
PAGE_COUNT = 250
MAX_CONTINUATION_PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.25
RESOURCE_SCAN_CONCURRENCY = 3
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

NETWORK_REFERENCE_EXTENSION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"
ACCEPTING_PATIENTS_CS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
CAREFIRST_NETWORK_ID_SYSTEM = "https://carefirst.com/internal/NetworkId"
CAREFIRST_NETWORK_CODE_SYSTEM = "https://carefirst.com/internal/NetworkCode"
CAREFIRST_ROLE_ID_SYSTEM = "https://carefirst.com/internal/PractitionerRoleID"
CAREFIRST_PRN_SYSTEM = "https://carefirst.com/internal/PRN"

ORGANIZATION_INCOMPLETE_ERROR = "carefirst_organization_incomplete_before_network_index"
NETWORK_INDEX_EMPTY_ERROR = "carefirst_network_index_empty"
NETWORK_CLOSURE_STORAGE_ERROR = "carefirst_network_closure_storage_required"

_ALLOWED_CONTINUATION_QUERY_KEYS = frozenset({"_count", "identifier", "ct", "_total"})
_NETWORK_CODE_RE = re.compile(r"^[A-Za-z0-9]{1,16}$")
_NPI_DIGITS_RE = re.compile(r"^[0-9]{10}$")
# Some feeds serialize NPIs as floats ("1234567893.0").
_FLOAT_NPI_RE = re.compile(r"^([0-9]{10})\.0$")
# Same NPI descriptor tokens as the shared identifier policy.
_NPI_DESCRIPTOR_TOKENS = ("npi", "national provider")

KNOWN_NETWORK_NAMES: dict[str, str] = {
    "A01": "A01 - CareFirst BlueCross BlueShield Medicare Advantage (HMO)",
    "A02": "A02 - CareFirst BlueCross BlueShield Medicare Advantage (PPO)",
    "C01": "C01 - Blue Essential Network",
}


@dataclass(frozen=True)
class CareFirstLob:
    """Immutable descriptor for one public CareFirst CMS Interop 1.0 FHIR endpoint."""

    entry_id: str
    key: str
    identifier_code: str
    org_name: str
    api_base: str
    source_id: str
    inverted_network_org: bool
    single_network_name: str | None = None
    prn_as_npi: bool = False


MAPD = CareFirstLob(
    entry_id="carefirst-mapd",
    key="mapd",
    identifier_code="MAPD",
    org_name="CareFirst BlueCross BlueShield Medicare Advantage",
    api_base="https://mapd-apix.carefirst.com/extfhirproviderdir/v1",
    source_id="pdfhir_a1c7f84e185636a4848e8571",
    inverted_network_org=True,
)
EGWP = CareFirstLob(
    entry_id="carefirst-egwp",
    key="egwp",
    identifier_code="EGWP",
    org_name="CareFirst BlueCross BlueShield Employer Group Waiver Plan",
    api_base="https://egwp-apix.carefirst.com/extfhirproviderdir/v1",
    source_id="pdfhir_fcd982558c3af5a5d741de09",
    inverted_network_org=True,
)
DSNP = CareFirstLob(
    entry_id="carefirst-dsnp",
    key="dsnp",
    identifier_code="DSNP",
    org_name="CareFirst BlueCross BlueShield Medicare Advantage Dual Prime",
    api_base="https://dsnp-apix.carefirst.com/extfhirproviderdir/v1",
    source_id="pdfhir_742c39df275b6f9b7c28c315",
    inverted_network_org=False,
    single_network_name="CareFirst BlueCross BlueShield Medicare Advantage Dual Prime",
    prn_as_npi=True,
)
CHPMD = CareFirstLob(
    entry_id="carefirst-chpmd",
    key="chpmd",
    identifier_code="CHPMD",
    org_name="CareFirst BlueCross BlueShield Community Health Plan Maryland",
    api_base="https://chpmd-apix.carefirst.com/extfhirproviderdir/v1",
    source_id="pdfhir_960b6f3905fee195393274dc",
    inverted_network_org=False,
    single_network_name="CareFirst BlueCross BlueShield Community Health Plan Maryland",
    prn_as_npi=True,
)

LOBS: tuple[CareFirstLob, ...] = (MAPD, EGWP, DSNP, CHPMD)
API_BASES: tuple[str, ...] = tuple(lob.api_base for lob in LOBS)
API_BASE_SET: frozenset[str] = frozenset(API_BASES)
SOURCE_IDS: frozenset[str] = frozenset(lob.source_id for lob in LOBS)
_LOB_BY_API_BASE: dict[str, CareFirstLob] = {lob.api_base: lob for lob in LOBS}
_LOB_BY_SOURCE_ID: dict[str, CareFirstLob] = {lob.source_id: lob for lob in LOBS}


@dataclass
class _NetworkIndex:
    """Mapping from per-provider CareFirst plannet-Network rows to canonical LOB networks."""

    dataset_id: str | None = None
    loaded_from_storage: bool = False
    canonical_id_by_org_uuid: dict[str, str] = field(default_factory=dict)
    canonical_ids_by_role_id: dict[str, set[str]] = field(default_factory=dict)
    network_name_by_canonical_id: dict[str, str] = field(default_factory=dict)
    network_code_by_canonical_id: dict[str, str] = field(default_factory=dict)
    active_canonical_ids: set[str] = field(default_factory=set)


_NETWORK_INDEX_BY_SOURCE_ID: dict[str, _NetworkIndex] = {}


def lob_for_api_base(api_base: str | None) -> CareFirstLob | None:
    """Return the CareFirst LOB descriptor matching a canonical API base, if any."""
    if not isinstance(api_base, str):
        return None
    return _LOB_BY_API_BASE.get(api_base.rstrip("/"))


def lob_for_source_id(source_id: str | None) -> CareFirstLob | None:
    """Return the CareFirst LOB descriptor matching a source ID, if any."""
    if not isinstance(source_id, str):
        return None
    return _LOB_BY_SOURCE_ID.get(source_id)


def is_api_base(api_base: str | None) -> bool:
    """Return whether a canonical base matches one of the four CareFirst FHIR endpoints."""
    return lob_for_api_base(api_base) is not None


def is_request_url(url: str) -> bool:
    """Scope no-redirect fallback handling strictly to CareFirst's four public FHIR bases."""
    if not isinstance(url, str) or not url:
        return False
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    if (
        parsed.scheme != "https"
        or port not in {None, 443}
        or parsed.username is not None
        or parsed.password is not None
    ):
        return False
    for lob in LOBS:
        base = urlsplit(lob.api_base)
        if parsed.hostname == base.hostname and (parsed.path == base.path or parsed.path.startswith(f"{base.path}/")):
            return True
    return False


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match any of the four canonical CareFirst public Provider Directory bases."""
    base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return is_api_base(base)


def is_organization_network_index_required(directory: Any, source_record: dict[str, Any]) -> bool:
    """Return whether PractitionerRole and OrganizationAffiliation depend on Organization completion."""
    base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    lob = lob_for_api_base(base)
    return bool(lob is not None and lob.inverted_network_org)


def request_headers() -> dict[str, str]:
    """Return gateway-accepted browser User-Agent headers for anonymous CareFirst FHIR fetches."""
    return {"User-Agent": BROWSER_USER_AGENT}


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous CareFirst FHIR JSON with gzip compression across session and fallback paths."""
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


def _validate_continuation_param(lob: CareFirstLob, key: str, raw_value: str) -> str | None:
    """Validate one continuation query parameter and return its category when counted."""
    if key not in _ALLOWED_CONTINUATION_QUERY_KEYS:
        raise ValueError("untrusted_carefirst_pagination_link")
    if key == "ct":
        if not raw_value:
            raise ValueError("untrusted_carefirst_pagination_link")
        return "ct"
    if key == "identifier":
        if raw_value != lob.identifier_code:
            raise ValueError("untrusted_carefirst_pagination_link")
        return None
    if key == "_count":
        if not raw_value.isascii() or not raw_value.isdigit() or not 1 <= int(raw_value) <= MAX_CONTINUATION_PAGE_COUNT:
            raise ValueError("untrusted_carefirst_pagination_link")
        return "_count"
    return None


def _validate_continuation_query(lob: CareFirstLob, query: str) -> None:
    """Verify exact CareFirst continuation query parameters without rewriting cursor bytes."""
    query_items = parse_qsl(query, keep_blank_values=True)
    if not query_items:
        raise ValueError("untrusted_carefirst_pagination_link")
    ct_count = 0
    page_count_params = 0
    for raw_key, raw_value in query_items:
        category = _validate_continuation_param(lob, raw_key.lower(), raw_value)
        ct_count += category == "ct"
        page_count_params += category == "_count"
    if ct_count != 1 or page_count_params > 1:
        raise ValueError("untrusted_carefirst_pagination_link")


def _resolved_continuation_candidate(
    lob: CareFirstLob,
    base: Any,
    following: Any,
    following_port: int | None,
    resource_type: str,
    next_link: str,
) -> str:
    """Accept only root-relative or exact same-origin paths for the current resource type."""
    if "%" in following.path or any(segment in {".", ".."} for segment in following.path.split("/")):
        raise ValueError("untrusted_carefirst_pagination_link")
    if not following.query or following.fragment:
        raise ValueError("untrusted_carefirst_pagination_link")
    if not following.scheme and not following.netloc:
        if following.path != f"/{resource_type}":
            raise ValueError("untrusted_carefirst_pagination_link")
        return f"{lob.api_base}/{resource_type}?{following.query}"
    is_same_origin = (
        following.scheme == "https"
        and following.hostname == base.hostname
        and following_port in {None, 443}
        and following.username is None
        and following.password is None
        and following.path == f"{base.path}/{resource_type}"
    )
    if not is_same_origin:
        raise ValueError("untrusted_carefirst_pagination_link")
    return next_link


def resolved_next_url(api_base: str, current_url: str, next_link: str) -> str:
    """Resolve and strictly validate CareFirst root-relative or same-origin ct continuation links."""
    lob = lob_for_api_base(api_base)
    if (
        lob is None
        or not isinstance(current_url, str)
        or not isinstance(next_link, str)
        or not next_link
        or "\\" in next_link
        or "#" in next_link
        or any(ord(character) < 33 for character in next_link)
    ):
        raise ValueError("untrusted_carefirst_pagination_link")
    base = urlsplit(lob.api_base)
    try:
        current = urlsplit(current_url)
        following = urlsplit(next_link)
        current_port = current.port
        following_port = following.port
    except ValueError:
        raise ValueError("untrusted_carefirst_pagination_link") from None
    is_trusted_current = (
        current.scheme == "https"
        and current.hostname == base.hostname
        and current_port in {None, 443}
        and current.username is None
        and current.password is None
        and not current.fragment
    )
    resource_type = current.path.removeprefix(base.path + "/")
    if not is_trusted_current or resource_type not in RESOURCES:
        raise ValueError("untrusted_carefirst_pagination_link")
    candidate_url = _resolved_continuation_candidate(lob, base, following, following_port, resource_type, next_link)
    _validate_continuation_query(lob, following.query)
    return candidate_url


def canonical_network_id(lob: CareFirstLob, network_code: str | None = None) -> str:
    """Build the deterministic HL7 FHIR R4 resource ID for a CareFirst canonical network."""
    if network_code is None:
        return f"carefirst-{lob.key}-network"
    return f"carefirst-{lob.key}-{network_code.lower()}"


def canonical_network_name(network_code: str, observed_name: str | None = None) -> str:
    """Return the normalized display name for a CareFirst MAPD/EGWP network code."""
    normalized_code = network_code.upper()
    if normalized_code in KNOWN_NETWORK_NAMES:
        return KNOWN_NETWORK_NAMES[normalized_code]
    cleaned = " ".join((observed_name or "").split())
    if cleaned:
        prefix_tight = f"{normalized_code}-"
        if cleaned.upper().startswith(prefix_tight) and not cleaned.upper().startswith(f"{normalized_code} - "):
            remainder = cleaned[len(prefix_tight) :].strip()
            if remainder:
                return f"{normalized_code} - {remainder}"
        return cleaned
    return f"{normalized_code} - CareFirst Network"


def _parse_network_identifier(value: Any) -> tuple[str, str] | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    prefix, separator, raw_code = stripped.rpartition("-")
    if not separator or not prefix or not raw_code or not _NETWORK_CODE_RE.fullmatch(raw_code):
        return None
    return prefix, raw_code.upper()


def _is_raw_network_type_codes(type_codes: Any) -> bool:
    if not isinstance(type_codes, list):
        return False
    for entry in type_codes:
        if isinstance(entry, dict):
            if (entry.get("code") or "").strip().lower() == "ntwk":
                return True
            for coding in entry.get("coding") or []:
                if isinstance(coding, dict) and (coding.get("code") or "").strip().lower() == "ntwk":
                    return True
    return False


def _extract_network_id_value(identifiers: Any) -> str | None:
    if not isinstance(identifiers, list):
        return None
    for identifier_by_field in identifiers:
        if not isinstance(identifier_by_field, dict):
            continue
        if (identifier_by_field.get("system") or "").strip() == CAREFIRST_NETWORK_ID_SYSTEM:
            value = identifier_by_field.get("value")
            if isinstance(value, str) and value.strip():
                return value.strip()
    return None


def _record_network_org_into_index(
    index: _NetworkIndex,
    lob: CareFirstLob,
    *,
    resource_id: Any,
    active: Any,
    name: Any,
    type_codes: Any,
    identifiers: Any,
) -> None:
    if not isinstance(resource_id, str) or not resource_id or not _is_raw_network_type_codes(type_codes):
        return
    parsed = _parse_network_identifier(_extract_network_id_value(identifiers))
    if parsed is None:
        return
    role_prefix, network_code = parsed
    canonical_id = canonical_network_id(lob, network_code)
    index.canonical_id_by_org_uuid[resource_id] = canonical_id
    if active is not False:
        index.canonical_ids_by_role_id.setdefault(role_prefix, set()).add(canonical_id)
        index.active_canonical_ids.add(canonical_id)
    index.network_name_by_canonical_id.setdefault(
        canonical_id,
        canonical_network_name(network_code, name if isinstance(name, str) else None),
    )
    index.network_code_by_canonical_id.setdefault(canonical_id, network_code)


def reset_network_index(source_id: str | None = None) -> None:
    """Clear in-process CareFirst network-index state for one or all sources."""
    if source_id is None:
        _NETWORK_INDEX_BY_SOURCE_ID.clear()
    else:
        _NETWORK_INDEX_BY_SOURCE_ID.pop(source_id, None)


async def _load_network_index_from_storage(
    directory: Any,
    lob: CareFirstLob,
    dataset_id: str,
) -> _NetworkIndex:
    from process import provider_directory_uhc_scan as uhc_scan

    index = _NetworkIndex(dataset_id=dataset_id, loaded_from_storage=True)
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        _record_network_org_into_index(
            index,
            lob,
            resource_id=stored_row.get("resource_id"),
            active=stored_row.get("active"),
            name=stored_row.get("name"),
            type_codes=stored_row.get("type_codes"),
            identifiers=stored_row.get("identifiers"),
        )
    _NETWORK_INDEX_BY_SOURCE_ID[lob.source_id] = index
    _LOGGER.info(
        "CareFirst network index loaded from candidate storage: source_id=%s org_uuids=%d role_ids=%d networks=%s",
        lob.source_id,
        len(index.canonical_id_by_org_uuid),
        len(index.canonical_ids_by_role_id),
        sorted(index.network_name_by_canonical_id),
    )
    return index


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
    """Block MAPD/EGWP role and affiliation scans before fetching if Organization did not finish."""
    lob = lob_for_source_id(runner.source_record.get("source_id"))
    if (
        lob is None
        or not lob.inverted_network_org
        or resource_type not in {"PractitionerRole", "OrganizationAffiliation"}
        or runner.options.per_resource_limit > 0
        or runner.options.page_limit > 0
    ):
        return None
    model = (
        directory.ProviderDirectoryPractitionerRole
        if resource_type == "PractitionerRole"
        else directory.ProviderDirectoryOrganizationAffiliation
    )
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
        index = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
        if index is None or not index.network_name_by_canonical_id:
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
    """Ensure MAPD/EGWP Organization finished and load its canonical network index before roles/affiliations."""
    lob = lob_for_source_id(source_record.get("source_id"))
    if (
        lob is None
        or not lob.inverted_network_org
        or resource_type not in {"PractitionerRole", "OrganizationAffiliation"}
    ):
        return None
    org_checkpoint = await directory._fetch_pagination_checkpoint(checkpoint_context, "Organization")
    if directory._clean_text(org_checkpoint.get("state")) != directory.PAGINATION_CHECKPOINT_COMPLETE:
        return _blocked_fetch_result(
            directory, model, resume_state, ORGANIZATION_INCOMPLETE_ERROR, fetch_mode="checkpointed_paged"
        )
    if directory.is_source_storage_required():
        dataset_id = directory._clean_text(
            getattr(checkpoint_context, "dataset_id", None) or source_record.get("_endpoint_dataset_id")
        )
        if not dataset_id:
            return _blocked_fetch_result(
                directory, model, resume_state, NETWORK_CLOSURE_STORAGE_ERROR, fetch_mode="checkpointed_paged"
            )
        existing = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
        if existing is None or not existing.loaded_from_storage or existing.dataset_id != dataset_id:
            await _load_network_index_from_storage(directory, lob, dataset_id)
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
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
    if index is None or not index.network_name_by_canonical_id:
        return _blocked_fetch_result(
            directory, model, resume_state, NETWORK_INDEX_EMPTY_ERROR, fetch_mode="checkpointed_paged"
        )
    return None


def _normalize_resource_url(lob: CareFirstLob, resource_type: str | None, resource_url: str | None) -> str | None:
    if not isinstance(resource_url, str) or not resource_type:
        return resource_url
    stripped = resource_url.strip()
    if stripped.startswith(f"/{resource_type}/"):
        return f"{lob.api_base}{stripped}"
    return resource_url


def _extract_role_id(resource: dict[str, Any]) -> str | None:
    for identifier_by_field in resource.get("identifier") or []:
        if not isinstance(identifier_by_field, dict):
            continue
        if (identifier_by_field.get("system") or "").strip() == CAREFIRST_ROLE_ID_SYSTEM:
            value = identifier_by_field.get("value")
            if isinstance(value, str) and value.strip():
                return value.strip()
    return None


def _split_accepting_patient_codes(concept: Any) -> list[str]:
    codings = concept.get("coding") if isinstance(concept, dict) else None
    codes: list[str] = []
    for coding in codings or []:
        raw_code = coding.get("code") if isinstance(coding, dict) else None
        if not isinstance(raw_code, str):
            continue
        for part in raw_code.split(","):
            cleaned = part.strip()
            if cleaned and cleaned not in codes:
                codes.append(cleaned)
    return codes


def _extract_accepting_patient_parts(nested: list[Any]) -> tuple[list[str], list[Any]]:
    codes: list[str] = []
    other_nested_extensions: list[Any] = []
    for sub_extension in nested:
        if not isinstance(sub_extension, dict) or (sub_extension.get("url") or "").strip() != "acceptingPatients":
            other_nested_extensions.append(sub_extension)
            continue
        for code in _split_accepting_patient_codes(sub_extension.get("valueCodeableConcept")):
            if code not in codes:
                codes.append(code)
    return codes, other_nested_extensions


def _normalize_accepting_patients_extensions(extensions: list[Any]) -> tuple[list[Any], bool]:
    has_changes = False
    normalized_extensions: list[Any] = []
    for extension_by_field in extensions:
        if not isinstance(extension_by_field, dict):
            normalized_extensions.append(extension_by_field)
            continue
        ext_url = (extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        nested = extension_by_field.get("extension")
        if ext_url != ACCEPTING_PATIENTS_CS_URL.lower() or not isinstance(nested, list):
            normalized_extensions.append(extension_by_field)
            continue
        codes, other_nested_extensions = _extract_accepting_patient_parts(nested)
        if not codes:
            normalized_extensions.append(extension_by_field)
            continue
        has_changes = True
        for code in codes:
            normalized_extensions.append(
                {
                    "url": PLANNET_NEW_PATIENTS_URL,
                    "extension": [
                        {
                            "url": "acceptingPatients",
                            "valueCodeableConcept": {"coding": [{"code": code}]},
                        },
                        *other_nested_extensions,
                    ],
                }
            )
    return (normalized_extensions, True) if has_changes else (extensions, False)


def _existing_network_references(resource: dict[str, Any]) -> set[str]:
    refs: set[str] = set()
    for entry in resource.get("network") or []:
        if isinstance(entry, dict) and isinstance(entry.get("reference"), str):
            refs.add(entry["reference"].strip())
    for ext in resource.get("extension") or []:
        if not isinstance(ext, dict):
            continue
        ext_url = (ext.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        if ext_url == NETWORK_REFERENCE_EXTENSION_URL.lower():
            val_ref = ext.get("valueReference")
            if isinstance(val_ref, dict) and isinstance(val_ref.get("reference"), str):
                refs.add(val_ref["reference"].strip())
    return refs


def _normalize_practitioner_role(lob: CareFirstLob, resource: dict[str, Any]) -> dict[str, Any]:
    raw_extensions = resource.get("extension")
    extensions = list(raw_extensions) if isinstance(raw_extensions, list) else []
    normalized_extensions, has_changes = _normalize_accepting_patients_extensions(extensions)
    canonical_ids: list[str] = []
    if lob.inverted_network_org:
        index = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
        role_id = _extract_role_id(resource)
        if index is not None and role_id:
            canonical_ids = sorted(index.canonical_ids_by_role_id.get(role_id, ()))
    elif lob.single_network_name:
        canonical_ids = [canonical_network_id(lob)]
    if canonical_ids:
        existing_refs = _existing_network_references(resource)
        added_extensions = [
            {
                "url": NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": f"Organization/{cid}"},
            }
            for cid in canonical_ids
            if f"Organization/{cid}" not in existing_refs
        ]
        if added_extensions:
            normalized_extensions = [*normalized_extensions, *added_extensions]
            has_changes = True
    if not has_changes:
        return resource
    return {**resource, "extension": normalized_extensions}


def _organization_reference_id(reference: Any, api_base: str) -> str | None:
    if not isinstance(reference, str):
        return None
    stripped = reference.strip()
    if not stripped:
        return None
    try:
        parsed = urlsplit(stripped)
        port = parsed.port
    except ValueError:
        return None
    if parsed.query or parsed.fragment:
        return None
    if parsed.scheme or parsed.netloc:
        base = urlsplit(api_base)
        if (
            parsed.scheme != "https"
            or parsed.hostname != base.hostname
            or port not in {None, 443}
            or parsed.username is not None
            or parsed.password is not None
        ):
            return None
        prefix = f"{base.path.rstrip('/')}/Organization/"
        if not parsed.path.startswith(prefix):
            return None
        remainder = parsed.path[len(prefix) :]
        return remainder if remainder and "/" not in remainder else None
    segments = [segment for segment in parsed.path.split("/") if segment]
    if len(segments) == 2 and segments[0] == "Organization" and segments[1]:
        return segments[1]
    return None


def _normalize_organization_affiliation(lob: CareFirstLob, resource: dict[str, Any]) -> dict[str, Any]:
    if not lob.inverted_network_org:
        return resource
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
    raw_networks = resource.get("network")
    if index is None or not isinstance(raw_networks, list) or not raw_networks:
        return resource
    remapped_networks: list[Any] = []
    seen_canonical_refs: set[str] = set()
    has_changes = False
    for entry in raw_networks:
        if not isinstance(entry, dict):
            remapped_networks.append(entry)
            continue
        org_id = _organization_reference_id(entry.get("reference"), lob.api_base)
        canonical_id = index.canonical_id_by_org_uuid.get(org_id) if org_id else None
        if canonical_id is None:
            remapped_networks.append(entry)
            continue
        has_changes = True
        canonical_ref = f"Organization/{canonical_id}"
        if canonical_ref in seen_canonical_refs:
            continue
        seen_canonical_refs.add(canonical_ref)
        canonical_name = index.network_name_by_canonical_id.get(canonical_id)
        updated_network_by_field = {"reference": canonical_ref}
        if canonical_name:
            updated_network_by_field["display"] = canonical_name
        remapped_networks.append(updated_network_by_field)
    if not has_changes:
        return resource
    return {**resource, "network": remapped_networks}


def _normalize_prn_npi(lob: CareFirstLob, resource: dict[str, Any]) -> dict[str, Any]:
    if explicit_npi(resource, valid_only=True) is not None:
        return resource
    identifiers = resource.get("identifier")
    if not isinstance(identifiers, list):
        return resource
    for identifier_by_field in identifiers:
        if not isinstance(identifier_by_field, dict):
            continue
        raw_value = identifier_by_field.get("value")
        if not isinstance(raw_value, str):
            continue
        candidate = raw_value.strip()
        is_prn_npi = lob.prn_as_npi and (identifier_by_field.get("system") or "").strip() == CAREFIRST_PRN_SYSTEM
        descriptor = identifier_descriptor(identifier_by_field)
        is_typed_npi = any(token in descriptor for token in _NPI_DESCRIPTOR_TOKENS)
        float_match = _FLOAT_NPI_RE.fullmatch(candidate) if candidate.isascii() else None
        if float_match is not None and (is_prn_npi or is_typed_npi):
            candidate = float_match.group(1)
        elif not is_prn_npi:
            continue
        if candidate.isascii() and _NPI_DIGITS_RE.fullmatch(candidate) and is_valid_npi(candidate):
            return {
                **resource,
                "identifier": [{"system": US_NPI_SYSTEM, "value": candidate}, *identifiers],
            }
    return resource


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize CareFirst resource payloads and root-relative fullUrls without mutating inputs."""
    lob = lob_for_source_id(source_id)
    if lob is None or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType") if isinstance(resource.get("resourceType"), str) else None
    normalized_url = _normalize_resource_url(lob, resource_type, resource_url)
    normalized = resource
    if resource_type == "Organization":
        if lob.inverted_network_org:
            existing = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
            if existing is None or not existing.loaded_from_storage:
                index = (
                    existing
                    if existing is not None
                    else _NETWORK_INDEX_BY_SOURCE_ID.setdefault(lob.source_id, _NetworkIndex())
                )
                _record_network_org_into_index(
                    index,
                    lob,
                    resource_id=resource.get("id"),
                    active=resource.get("active"),
                    name=resource.get("name"),
                    type_codes=resource.get("type"),
                    identifiers=resource.get("identifier"),
                )
        elif lob.prn_as_npi:
            normalized = _normalize_prn_npi(lob, resource)
    elif resource_type == "Practitioner":
        normalized = _normalize_prn_npi(lob, resource)
    elif resource_type == "PractitionerRole":
        normalized = _normalize_practitioner_role(lob, resource)
    elif resource_type == "OrganizationAffiliation":
        normalized = _normalize_organization_affiliation(lob, resource)
    return normalized, normalized_url


def _canonical_network_organization_resource(
    *,
    resource_id: str,
    name: str,
    lob: CareFirstLob,
    network_code: str | None = None,
    is_active: bool = True,
) -> dict[str, Any]:
    identifiers: list[dict[str, Any]] = [
        {"type": {"coding": [{"code": "LOB"}]}, "value": lob.identifier_code},
    ]
    if network_code is not None:
        identifiers.append({"system": CAREFIRST_NETWORK_CODE_SYSTEM, "value": network_code})
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": identifiers,
        "active": is_active,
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


async def _canonical_network_specs(
    directory: Any,
    lob: CareFirstLob,
    source_record: dict[str, Any],
    org_diagnostic: dict[str, Any],
) -> list[tuple[str, str, str | None, bool]]:
    """Resolve the canonical plannet-Network Organization definitions for a completed CareFirst scan."""
    if not lob.inverted_network_org:
        return [(canonical_network_id(lob), lob.single_network_name, None, True)] if lob.single_network_name else []
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    index = _NETWORK_INDEX_BY_SOURCE_ID.get(lob.source_id)
    if directory.is_source_storage_required():
        if not dataset_id:
            org_diagnostic["error"] = NETWORK_CLOSURE_STORAGE_ERROR
            return []
        if index is None or not index.loaded_from_storage or index.dataset_id != dataset_id:
            index = await _load_network_index_from_storage(directory, lob, dataset_id)
    if index is None or not index.network_name_by_canonical_id:
        org_diagnostic["error"] = NETWORK_INDEX_EMPTY_ERROR
        return []
    return [
        (
            canonical_id,
            display_name,
            index.network_code_by_canonical_id.get(canonical_id),
            canonical_id in index.active_canonical_ids,
        )
        for canonical_id, display_name in sorted(index.network_name_by_canonical_id.items())
    ]


def _parsed_canonical_network_rows(
    directory: Any,
    lob: CareFirstLob,
    source_record: dict[str, Any],
    canonical_specs: list[tuple[str, str, str | None, bool]],
    run_id: str | None,
) -> list[dict[str, Any]]:
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    parsed_rows: list[dict[str, Any]] = []
    for canonical_id, display_name, network_code, is_active in canonical_specs:
        raw_org = _canonical_network_organization_resource(
            resource_id=canonical_id,
            name=display_name,
            lob=lob,
            network_code=network_code,
            is_active=is_active,
        )
        org_url = f"{lob.api_base}/Organization/{canonical_id}"
        acquisition = directory.FHIRAcquisitionContext(
            self_url=org_url,
            fetch_url=f"{lob.api_base}/Organization",
            fetch_mode="rest_bundle",
            semantic_projection_as_of=semantic_as_of,
        )
        parsed = directory.parse_fhir_resource(
            lob.source_id,
            raw_org,
            resource_url=org_url,
            acquisition=acquisition,
            run_id=run_id,
        )
        if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
            raise RuntimeError("carefirst_canonical_network_parse_failed")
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
    """Persist canonical CareFirst plannet-Network Organization rows after completed collection scans."""
    del timeout
    from process import provider_directory_uhc_scan as uhc_scan

    lob = lob_for_source_id(source_record.get("source_id"))
    if lob is None:
        return
    try:
        if not diagnostics_by_type or not all(
            uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()
        ):
            return
        org_diagnostic = diagnostics_by_type.get("Organization")
        if org_diagnostic is None:
            return
        canonical_specs = await _canonical_network_specs(directory, lob, source_record, org_diagnostic)
        if not canonical_specs:
            return
        parsed_rows = _parsed_canonical_network_rows(directory, lob, source_record, canonical_specs, run_id)
        written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
        count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
        org_diagnostic["carefirst_networks"] = {
            "canonical_network_ids": [spec[0] for spec in canonical_specs],
            "rows_written": written,
        }
    finally:
        reset_network_index(lob.source_id)
