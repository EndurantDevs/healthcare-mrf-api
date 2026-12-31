# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Payer-specific provider-directory seed normalization overrides (batch 1)."""

from __future__ import annotations

import re
import urllib.parse
from typing import Any

from process import provider_directory_cigna as cigna
from process import provider_directory_source_selection as source_selection
from process.ext.utils import is_matching_host
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.normalization.primitives import _canonical_base, _clean_text
from process.importers.provider_directory.normalization.urls import _has_exact_url_host
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES

__all__ = (
    "_aetna_provider_directory_data_seed_rows",
    "_aetna_provider_directory_override",
    "_alohr_provider_directory_override",
    "_amerihealth_caritas_api_plan_code",
    "_amerihealth_caritas_override_metadata",
    "_amerihealth_caritas_plan_code",
    "_amerihealth_caritas_provider_directory_base",
    "_amerihealth_caritas_provider_directory_override",
    "_caresource_provider_directory_override",
    "_centene_provider_directory_override",
    "_cigna_provider_directory_override",
    "_is_amerihealth_caritas_provider_api_base",
    "_molina_provider_directory_override",
    "_payer_alias_key",
    "_source_override_endpoint_fields",
    "_uhc_provider_directory_override",
    "_uhc_provider_directory_override_metadata",
)


def _source_override_endpoint_fields(api_base: str) -> dict[str, str]:
    return {
        endpoint_field: f"{api_base.rstrip('/')}/{resource_type}"
        for resource_type, endpoint_field in monolith_attr("RESOURCE_ENDPOINT_FIELDS").items()
    }


def _payer_alias_key(value: Any) -> str:
    text = (monolith_override("_clean_text", _clean_text)(value) or "").lower()
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def _aetna_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    aetna_base = monolith_attr("AETNA_PROVIDER_DIRECTORY_BASE")
    aetna_data_base = monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE")
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    if api_base == aetna_data_base:
        return None
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    exact_host = monolith_override("_has_exact_url_host", _has_exact_url_host)
    should_override = (
        api_base == "https://fhir-ehr.cerner.com/r4/aetna"
        or api_base == aetna_base
        or (api_host == "vteapif1.aetna.com" and "/fhirdirectory/" in api_path and "/patientaccess" in api_path)
        or any(exact_host(url, "developerportal.aetna.com") for url in (portal_url, source_url))
    )
    if not should_override:
        return None
    auth_type = clean_text(seed_row_by_field.get("auth_type"))
    if (auth_type or "").strip().lower() in {"", "n/a", "na", "none", "open", "public"}:
        auth_type = "OAuth2/SMART"
    return {
        "api_base": aetna_base,
        "canonical_api_base": aetna_base,
        "requires_registration": True,
        "auth_type": auth_type,
        "last_validated_status": "auth_required",
        "endpoints": _source_override_endpoint_fields(aetna_base),
        "metadata": {
            "provider_directory_override": "aetna_apif1_providerdirectory",
            "provider_directory_override_reason": (
                "Aetna developer portal metadata is open, but resource reads require OAuth client credentials."
            ),
            "provider_directory_confirmed_base": aetna_base,
            "provider_directory_confirmed_token_url": monolith_attr("AETNA_PROVIDER_DIRECTORY_TOKEN_URL"),
            "provider_directory_equivalent_api_bases": [aetna_data_base],
            "provider_directory_supported_resources": list(monolith_attr("AETNA_MEDICAID_SUPPORTED_RESOURCES")),
            "provider_directory_coverage_mode": "targeted",
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_previous_api_base": clean_text(seed_row_by_field.get("api_base")),
        },
    }


def _aetna_provider_directory_data_seed_rows(*, source_query: str | None = None) -> list[dict[str, Any]]:
    aetna_data_base = monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE")
    commercial_supported = monolith_attr("AETNA_COMMERCIAL_SUPPORTED_RESOURCES")
    commercial_seed_map = {
        "id": "aetna-provider-directory-commercial-medicare-bulk",
        "org_name": "Aetna",
        "plan_name": "Aetna Commercial and Medicare Provider Directory",
        "api_base": aetna_data_base,
        "auth_type": "OAuth2/SMART",
        "last_validated_status": "auth_required",
        "requires_registration": True,
        "source": "aetna-developer-portal",
        "source_detail": "official Aetna Commercial and Medicare Provider Directory FHIR server",
        "source_url": "https://developerportal.aetna.com/apis",
        "note": (
            "Supplemental Aetna source for Commercial and Medicare Provider Directory data. "
            "This base supports Bulk Data $export with OAuth2 client credentials."
        ),
        "metadata_json": {
            "provider_directory_override": "aetna_apif1_providerdirectorydata",
            "provider_directory_confirmed_base": aetna_data_base,
            "provider_directory_confirmed_token_url": monolith_attr("AETNA_PROVIDER_DIRECTORY_TOKEN_URL"),
            "provider_directory_equivalent_api_bases": [monolith_attr("AETNA_PROVIDER_DIRECTORY_BASE")],
            "provider_directory_supported_resources": list(commercial_supported),
            "provider_directory_coverage_mode": "full",
            "provider_directory_fully_enumerable_resources": list(commercial_supported),
            "provider_directory_resource_page_count_caps": {
                resource_type: 30 for resource_type in commercial_supported
            },
            "provider_directory_bulk_export_eligible": True,
            "provider_directory_bulk_export_omit_output_format": True,
            "provider_directory_bulk_export_auto_enabled": True,
            "provider_directory_bulk_export_output_hosts": ["storage.googleapis.com"],
            "provider_directory_bulk_export_range_resume": True,
            "provider_directory_bulk_export_output_concurrency": 8,
            "provider_directory_expected_nonempty_resources": sorted(
                monolith_attr("AETNA_COMMERCIAL_EXPECTED_NONEMPTY_RESOURCES")
            ),
        },
    }
    return [commercial_seed_map] if monolith_attr("_is_seed_row_query_match")(commercial_seed_map, source_query) else []


def _alohr_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    alohr_public = monolith_attr("ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE")
    alohr_fhir = monolith_attr("ALOHR_FHIR_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    exact_host = monolith_override("_has_exact_url_host", _has_exact_url_host)
    should_override = api_base in {alohr_public, alohr_fhir} or any(
        exact_host(url, host)
        for url in (portal_url, source_url)
        for host in ("alohr.esante.us", "developers.bcbsal.org")
    )
    if not should_override:
        return None
    return {
        "api_base": alohr_fhir,
        "canonical_api_base": alohr_fhir,
        "requires_registration": True,
        "auth_type": "OAuth2/SMART",
        "endpoints": _source_override_endpoint_fields(alohr_fhir),
        "metadata": {
            "provider_directory_override": "alohr_healthshare_providerdirectory",
            "provider_directory_override_reason": (
                "ALOHR serves open CapabilityStatement metadata at its HealthShare FHIR base, "
                "FHIR resource reads require auth, and public provider search is available through "
                "the ALOHR GraphQL directory connector."
            ),
            "provider_directory_previous_api_base": clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": alohr_fhir,
            "provider_directory_graphql_url": monolith_attr("ALOHR_GRAPHQL_URL"),
            "provider_directory_graphql_tenant_id": monolith_attr("ALOHR_TENANT_ID"),
        },
    }


def _cigna_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    return monolith_override("cigna", cigna).provider_directory_override(monolith_module(), seed_row_by_field)


def _caresource_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    caresource_base = monolith_attr("CARESOURCE_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    if api_base != caresource_base:
        return None
    supported_resources = list(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
    return {
        "api_base": caresource_base,
        "canonical_api_base": caresource_base,
        "requires_registration": False,
        "requires_api_key": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(caresource_base),
        "metadata": {
            "provider_directory_override": "caresource_public_provider_directory",
            "provider_directory_override_reason": (
                "CareSource publishes anonymous R4 Provider Directory metadata and resources "
                "at its CareEvolution orchestration endpoint; the catalog auth label is stale."
            ),
            "provider_directory_previous_api_base": monolith_override("_clean_text", _clean_text)(
                seed_row_by_field.get("api_base")
            ),
            "provider_directory_confirmed_base": caresource_base,
            "provider_directory_confirmed_metadata_url": monolith_attr("CARESOURCE_PROVIDER_DIRECTORY_METADATA_URL"),
            "provider_directory_supported_resources": supported_resources,
            "provider_directory_expected_nonempty_resources": sorted(
                monolith_attr("CARESOURCE_EXPECTED_NONEMPTY_RESOURCES")
            ),
            "provider_directory_fully_enumerable_resources": supported_resources,
            "provider_directory_coverage_mode": "carrier_directory",
            "provider_directory_directory_scope": "carrier",
            "provider_directory_acquisition_enabled": True,
        },
    }


def _centene_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    source_detail = (clean_text(seed_row_by_field.get("source_detail")) or "").lower()
    centene_bases = {
        monolith_attr("CENTENE_PARTNER_PORTAL_APIS_URL"),
        monolith_attr("CENTENE_PROVIDER_DIRECTORY_BASE"),
        monolith_attr("CENTENE_STALE_GENERIC_BASE"),
    }
    should_override = (
        api_base in centene_bases
        or "partners.centene.com/apis" in portal_url
        or "partners.centene.com/apis" in source_url
        or urllib.parse.urlsplit(api_base or "").netloc.lower() == "fhir.centene.com"
        or "partner portal" in source_detail
        and "centene" in source_detail
    )
    if not should_override:
        return None
    return monolith_override("source_selection", source_selection).centene.seed_override(
        monolith_module(),
        seed_row_by_field,
    )


def _amerihealth_caritas_api_plan_code(api_base: str | None) -> str | None:
    parsed_api_base = urllib.parse.urlsplit(_canonical_base(api_base) or "")
    if parsed_api_base.netloc.lower() != "api-ext.amerihealthcaritas.com":
        return None
    path_match = re.fullmatch(
        r"/([^/]+)/provider-api",
        parsed_api_base.path.rstrip("/"),
        re.IGNORECASE,
    )
    return monolith_override("_clean_text", _clean_text)(path_match.group(1)) if path_match else None


def _is_amerihealth_caritas_provider_api_base(api_base: str | None) -> bool:
    return bool(_amerihealth_caritas_api_plan_code(api_base))


def _amerihealth_caritas_plan_code(row: dict[str, Any]) -> str | None:
    api_plan_code = _amerihealth_caritas_api_plan_code(row.get("api_base"))
    if api_plan_code:
        return api_plan_code
    plan_codes_by_alias = monolith_attr("AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS")
    plan_name_key = _payer_alias_key(row.get("plan_name"))
    if plan_name_key in plan_codes_by_alias:
        return plan_codes_by_alias[plan_name_key]
    org_name_key = _payer_alias_key(row.get("org_name"))
    if org_name_key in plan_codes_by_alias:
        return plan_codes_by_alias[org_name_key]
    return None


def _amerihealth_caritas_provider_directory_base(plan_code: str) -> str:
    return f"{monolith_attr('AMERIHEALTH_CARITAS_PROVIDER_API_PREFIX')}/{plan_code}/provider-api"


def _amerihealth_caritas_override_metadata(
    seed_row: dict[str, Any],
    plan_code: str,
    alias_base: str,
    *,
    is_carrier_acquisition: bool,
) -> dict[str, Any]:
    """Build provenance while keeping carrier acquisition plan-neutral."""
    clean_text = monolith_override("_clean_text", _clean_text)
    supported_resources = list(monolith_attr("AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES"))
    metadata = {
        "provider_directory_override": "amerihealth_caritas_api_ext_provider_api",
        "provider_directory_override_reason": (
            "AmeriHealth Caritas publishes plan-specific public Provider Directory FHIR bases "
            "at api-ext.amerihealthcaritas.com; seed rows can point at stale Availity or "
            "fhir.amerihealthcaritas.com paths."
        ),
        "provider_directory_previous_api_base": clean_text(seed_row.get("api_base")),
        "provider_directory_confirmed_base": alias_base,
        "provider_directory_confirmed_metadata_url": f"{alias_base}/metadata",
        "provider_directory_confirmed_catalog_url": monolith_attr("AMERIHEALTH_CARITAS_DOC_URL"),
        "provider_directory_plan_code": (None if is_carrier_acquisition else plan_code),
        "provider_directory_supported_resources": supported_resources,
        "provider_directory_fully_enumerable_resources": (supported_resources if is_carrier_acquisition else []),
        "provider_directory_coverage_mode": ("carrier_directory" if is_carrier_acquisition else "probe_only"),
        "provider_directory_acquisition_enabled": is_carrier_acquisition,
    }
    if not is_carrier_acquisition:
        metadata["provider_directory_acquisition_blocked_reason"] = (
            "Exhaustive equivalence with the 0900 carrier directory is not "
            "established; this plan alias remains catalog/probe-only."
        )
        return metadata
    metadata.update(
        {
            "provider_directory_directory_scope": "carrier",
            "provider_directory_plan_provenance_neutralized": True,
            "provider_directory_original_alias": {
                "plan_code": plan_code,
                "org_name": clean_text(seed_row.get("org_name")),
                "plan_name": clean_text(seed_row.get("plan_name")),
                "api_base": alias_base,
            },
        }
    )
    return metadata


def _amerihealth_caritas_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    """Resolve a catalog alias without assigning graph rows to its product."""
    clean_text = monolith_override("_clean_text", _clean_text)
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_name = (clean_text(seed_row_by_field.get("org_name")) or "").lower()
    plan_code = _amerihealth_caritas_plan_code(seed_row_by_field)
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    matching_host = monolith_override("is_matching_host", is_matching_host)
    should_override = plan_code and (
        _is_amerihealth_caritas_provider_api_base(api_base)
        or "amerihealth caritas" in org_name
        or api_host in {"apps.availity.com", "fhir.amerihealthcaritas.com"}
        or matching_host(portal_url, "amerihealthcaritas.com")
        or matching_host(source_url, "amerihealthcaritas.com")
    )
    selection_mod = monolith_override("source_selection", source_selection)
    if not should_override or selection_mod.subject_token_fhir.is_api_base(api_base):
        return None
    provider_base = _amerihealth_caritas_provider_directory_base(plan_code)
    is_carrier_acquisition = plan_code == monolith_attr("AMERIHEALTH_CARITAS_CARRIER_ACQUISITION_PLAN_CODE")
    return {
        "api_base": provider_base,
        "canonical_api_base": provider_base,
        "org_name": (
            monolith_attr("AMERIHEALTH_CARITAS_CARRIER_ORG_NAME")
            if is_carrier_acquisition
            else clean_text(seed_row_by_field.get("org_name"))
        ),
        "plan_name": (None if is_carrier_acquisition else clean_text(seed_row_by_field.get("plan_name"))),
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": ("valid" if is_carrier_acquisition else "probe_only"),
        "endpoints": _source_override_endpoint_fields(provider_base),
        "metadata": _amerihealth_caritas_override_metadata(
            seed_row_by_field,
            plan_code,
            provider_base,
            is_carrier_acquisition=is_carrier_acquisition,
        ),
    }


def _molina_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    molina_portal = monolith_attr("MOLINA_DEVELOPER_PORTAL_URL")
    molina_base = monolith_attr("MOLINA_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_name = (clean_text(seed_row_by_field.get("org_name")) or "").lower()
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    exact_host = monolith_override("_has_exact_url_host", _has_exact_url_host)
    should_override = (
        api_base in {molina_portal, molina_base}
        or (api_host == "fhir.molinahealthcare.com" and api_path.rstrip("/") == "/provider-directory")
        or any(exact_host(url, "developer.interop.molinahealthcare.com") for url in (portal_url, source_url))
        or ("molina" in org_name and api_base == molina_portal)
    )
    if not should_override:
        return None
    return {
        "api_base": molina_base,
        "canonical_api_base": molina_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": {
            **_source_override_endpoint_fields(molina_base),
            "endpoint_insurance_plan": f"{molina_base}/InsurancePlan?status:not=entered-in-error",
            "endpoint_healthcare_service": f"{molina_base}/HealthcareService?name:missing=false",
            "endpoint_endpoint": f"{molina_base}/Endpoint?_id:missing=false",
        },
        "metadata": {
            "provider_directory_override": "molina_interop_providerdirectory",
            "provider_directory_override_reason": (
                "Molina's developer portal documents a public Provider Directory API, while the "
                "working FHIR metadata base is api.interop.molinahealthcare.com/providerdirectory; "
                "seed and retest rows can point at the portal or stale fhir.molinahealthcare.com host."
            ),
            "provider_directory_previous_api_base": clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": molina_base,
            "provider_directory_confirmed_catalog_url": molina_portal,
            "provider_directory_confirmed_metadata_url": monolith_attr("MOLINA_PROVIDER_DIRECTORY_METADATA_URL"),
            "provider_directory_supported_resources": list(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)),
            "provider_directory_resource_probe_caveat": (
                "Capability metadata omits collection routes that require explicit search parameters; "
                "all configured resource types retain the shared acquisition and pagination checks."
            ),
        },
    }


def _uhc_provider_directory_override_metadata(
    source_row: dict[str, Any],
) -> dict[str, Any]:
    """Build acquisition metadata for the public Optum FLEX endpoint."""
    supported_resources = list(monolith_attr("UHC_SUPPORTED_RESOURCES"))
    return {
        "provider_directory_override": "uhc_flex_optum_fhirpublic_r4",
        "provider_directory_override_reason": (
            "UnitedHealthcare publishes Provider Directory Core metadata under the Optum FLEX "
            "public R4 FHIR base; seed rows can point at the UHC interoperability landing page."
        ),
        "provider_directory_previous_api_base": monolith_override("_clean_text", _clean_text)(
            source_row.get("api_base")
        ),
        "provider_directory_confirmed_base": monolith_attr("UHC_PROVIDER_DIRECTORY_BASE"),
        "provider_directory_confirmed_catalog_url": monolith_attr("UHC_INTEROPERABILITY_APIS_URL"),
        "provider_directory_confirmed_metadata_url": monolith_attr("UHC_PROVIDER_DIRECTORY_METADATA_URL"),
        "provider_directory_resource_page_count_caps": {"InsurancePlan": 1},
        "provider_directory_supported_resources": supported_resources,
        "provider_directory_fully_enumerable_resources": list(supported_resources),
        "provider_directory_coverage_mode": "carrier_directory",
        "provider_directory_directory_scope": "carrier",
        "provider_directory_acquisition_enabled": True,
        "provider_directory_expected_nonempty_resources": sorted(monolith_attr("STATE_EXPECTED_NONEMPTY_RESOURCES")),
    }


def _uhc_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Normalize UHC portal and stale hosts to the public FLEX base."""
    clean_text = monolith_override("_clean_text", _clean_text)
    uhc_apis = monolith_attr("UHC_INTEROPERABILITY_APIS_URL")
    uhc_base = monolith_attr("UHC_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(source_row.get("api_base"))
    portal_url = (clean_text(source_row.get("portal_url")) or "").lower()
    source_url = (clean_text(source_row.get("source_url")) or "").lower()
    org_name = (clean_text(source_row.get("org_name")) or "").lower()
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    should_override = (
        api_base in {uhc_apis, f"{uhc_apis}/patient-access-api", uhc_base}
        or (api_host == "fhir.uhc.com" and api_path.rstrip("/") == "/v1/provider-directory")
        or "uhc.com/legal/interoperability-apis" in portal_url
        or "uhc.com/legal/interoperability-apis" in source_url
        or ("unitedhealthcare" in org_name and "uhc.com/legal/interoperability-apis" in (api_base or ""))
    )
    if not should_override:
        return None
    return {
        "api_base": uhc_base,
        "canonical_api_base": uhc_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(uhc_base),
        "metadata": _uhc_provider_directory_override_metadata(source_row),
    }
