# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Remaining payer seed overrides and source-row seed normalization helpers."""

from __future__ import annotations

import hashlib
import urllib.parse
from typing import Any

from process import provider_directory_humana as humana
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.normalization.payer_overrides import (
    _aetna_provider_directory_override,
    _alohr_provider_directory_override,
    _amerihealth_caritas_provider_directory_override,
    _caresource_provider_directory_override,
    _centene_provider_directory_override,
    _cigna_provider_directory_override,
    _molina_provider_directory_override,
    _payer_alias_key,
    _source_override_endpoint_fields,
    _uhc_provider_directory_override,
)
from process.importers.provider_directory.normalization.primitives import (
    _bool_from_seed,
    _canonical_base,
    _clean_text,
    _json_object,
    _now,
)
from process.importers.provider_directory.normalization.urls import (
    _has_exact_url_host,
    _rebased_derived_endpoint_fields,
    _resource_or_metadata_parent_base,
)
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES
from process.provider_directory_source_coverage import (
    INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE,
    MICHIGAN_PROVIDER_DIRECTORY_BASE,
    michigan_provider_directory_metadata,
)

__all__ = (
    "_el_dorado_provider_directory_metadata",
    "_el_dorado_provider_directory_override",
    "_hap_provider_directory_override",
    "_humana_provider_directory_override",
    "_iehp_provider_directory_override",
    "_maine_provider_directory_override",
    "_michigan_provider_directory_override",
    "_normalize_source_seed_base",
    "_scan_provider_directory_override",
    "_source_row_from_seed",
    "_source_seed_direct_fields",
    "_source_seed_endpoint_fields",
    "_source_seed_metadata",
    "_source_seed_override",
    "_source_seed_override_fields",
    "_stable_source_id",
    "_state_public_provider_directory_override",
    "_washington_provider_directory_override",
)


def _stable_source_id(row: dict[str, Any]) -> str:
    clean_text = monolith_override("_clean_text", _clean_text)
    parts = [
        clean_text(row.get("org_tin")) or "",
        clean_text(row.get("org_name")) or "",
        clean_text(row.get("plan_name")) or "",
        _canonical_base(row.get("api_base")) or "",
        clean_text(row.get("source")) or "",
    ]
    digest = monolith_override("hashlib", hashlib).sha256("|".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"pdfhir_{digest}"


def _el_dorado_provider_directory_metadata(
    api_base: str | None,
) -> dict[str, Any]:
    """Record the current registered endpoint and bounded legacy evidence."""
    el_dorado_base = monolith_attr("EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE")
    legacy_base = monolith_attr("EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE")
    return {
        "provider_directory_override": "el_dorado_registered_system_access_provider_directory",
        "provider_directory_override_reason": (
            "The county's April 2026 documentation names the registered "
            "system-access endpoint. US-dev probes returned HTTP 200 for its "
            "CapabilityStatement and HTTP 401 for Practitioner. The older "
            "payer/provider-directory endpoint remains bounded evidence only."
        ),
        "provider_directory_previous_api_base": api_base,
        "provider_directory_confirmed_base": el_dorado_base,
        "provider_directory_confirmed_metadata_url": f"{el_dorado_base}/metadata",
        "provider_directory_confirmed_catalog_url": monolith_attr("EL_DORADO_COUNTY_DEVELOPER_RESOURCES_URL"),
        "provider_directory_confirmed_doc_url": monolith_attr("EL_DORADO_COUNTY_PROVIDER_DIRECTORY_DOCUMENT_URL"),
        "provider_directory_documented_access_requirement": "registration-approval",
        "provider_directory_equivalent_api_bases": [legacy_base],
        "provider_directory_live_probe_checked_at": "2026-07-20",
        "provider_directory_documented_metadata_probe_status": 200,
        "provider_directory_documented_practitioner_probe_status": 401,
        "provider_directory_legacy_probe_base": legacy_base,
        "provider_directory_legacy_metadata_probe_status": 200,
        "provider_directory_legacy_practitioner_probe_status": 200,
        "provider_directory_legacy_probe_scope": "bounded_only",
    }


def _el_dorado_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Prefer the registered county endpoint while preserving source identity."""
    el_dorado_base = monolith_attr("EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE")
    legacy_base = monolith_attr("EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(source_row.get("api_base"))
    if api_base not in {el_dorado_base, legacy_base}:
        return None
    return {
        "api_base": el_dorado_base,
        "canonical_api_base": el_dorado_base,
        "source_identity_api_base": legacy_base,
        "requires_registration": True,
        "auth_type": "oauth2",
        "last_validated_status": "auth_required",
        "endpoints": _source_override_endpoint_fields(el_dorado_base),
        "metadata": _el_dorado_provider_directory_metadata(api_base),
    }


def _michigan_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Normalize the Michigan relay and direct endpoint to its public upstream."""
    interopstation_base = monolith_override(
        "INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE", INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE
    )
    michigan_base = monolith_override("MICHIGAN_PROVIDER_DIRECTORY_BASE", MICHIGAN_PROVIDER_DIRECTORY_BASE)
    api_base = _canonical_base(source_row.get("api_base"))
    if api_base not in {interopstation_base, michigan_base}:
        return None
    return {
        "api_base": michigan_base,
        "canonical_api_base": michigan_base,
        "source_identity_api_base": interopstation_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(michigan_base),
        "metadata": monolith_override("michigan_provider_directory_metadata", michigan_provider_directory_metadata)(
            monolith_override("_clean_text", _clean_text)(source_row.get("api_base"))
        ),
    }


def _washington_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Keep Washington probeable without restarting its opaque cursor lineage."""
    washington_base = monolith_attr("WASHINGTON_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(source_row.get("api_base"))
    if api_base != washington_base:
        return None
    return {
        "api_base": washington_base,
        "canonical_api_base": washington_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(washington_base),
        "metadata": {
            "provider_directory_override": "washington_probe_only",
            "provider_directory_override_reason": (
                "Washington exposes public FHIR samples, but its opaque HAPI cursor "
                "expires during full traversal and HealthcareService times out."
            ),
            "provider_directory_previous_api_base": monolith_override("_clean_text", _clean_text)(
                source_row.get("api_base")
            ),
            "provider_directory_confirmed_base": washington_base,
            "provider_directory_confirmed_metadata_url": f"{washington_base}/metadata",
            "provider_directory_supported_resources": list(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)),
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_coverage_mode": "probe_only",
            "provider_directory_acquisition_enabled": False,
            "provider_directory_acquisition_blocked_reason": (
                "Opaque cursors expire and restart from page one, checkpoint progress "
                "regresses, Bundle.total is unusable, and HealthcareService returns "
                "HTTP 504 even at _count=1. No exhaustive acquisition is verified."
            ),
        },
    }


def _state_public_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    return monolith_override("source_selection", source_selection).state_public_provider_directory_override(
        monolith_module(),
        seed_row_by_field,
    )


def _maine_provider_directory_override(seed_row: dict[str, Any]) -> dict[str, Any] | None:
    maine_base = monolith_attr("MAINE_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row.get("api_base"))
    if api_base != maine_base:
        return None
    return {
        "api_base": maine_base,
        "canonical_api_base": maine_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(maine_base),
        "metadata": {
            "provider_directory_override": "maine_public_resource_subset",
            "provider_directory_override_reason": (
                "Maine exposes five Provider Directory collections anonymously while "
                "InsurancePlan, HealthcareService, and Endpoint remain access-gated."
            ),
            "provider_directory_previous_api_base": monolith_override("_clean_text", _clean_text)(
                seed_row.get("api_base")
            ),
            "provider_directory_confirmed_base": maine_base,
            "provider_directory_confirmed_metadata_url": f"{maine_base}/metadata",
            "provider_directory_supported_resources": list(monolith_attr("MAINE_SUPPORTED_RESOURCES")),
            "provider_directory_expected_nonempty_resources": sorted(
                monolith_attr("STATE_EXPECTED_NONEMPTY_RESOURCES")
            ),
            "provider_directory_resource_probe_caveat": (
                "Capability metadata advertises OAuth, but the configured five-resource "
                "subset is publicly readable; excluded collections return HTTP 403."
            ),
        },
    }


def _hap_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    hap_doc_url = monolith_attr("HAP_PROVIDER_DIRECTORY_DOC_URL")
    hap_base = monolith_attr("HAP_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_key = _payer_alias_key(seed_row_by_field.get("org_name"))
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    should_override = (
        api_base in {hap_doc_url, hap_base}
        or (api_host == "api.hap.org" and api_path.rstrip("/") in {"/providerdirectoryapi", "/fhir/provider-directory"})
        or "api.hap.org/providerdirectoryapi" in portal_url
        or "api.hap.org/providerdirectoryapi" in source_url
        or org_key in {"hap", "health alliance plan"}
    )
    if not should_override:
        return None
    return {
        "api_base": hap_base,
        "canonical_api_base": hap_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(hap_base),
        "metadata": {
            "provider_directory_override": "hap_provider_directory_r4",
            "provider_directory_override_reason": (
                "HAP's developer portal publishes a public no-auth Provider Directory production "
                "base at provider-directory-r4.api.hap.org; seed rows can point at the docs page, "
                "a stale api.hap.org/fhir/provider-directory path, or contain only the HAP payer name."
            ),
            "provider_directory_previous_api_base": clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": hap_base,
            "provider_directory_confirmed_catalog_url": hap_doc_url,
            "provider_directory_confirmed_metadata_url": monolith_attr("HAP_PROVIDER_DIRECTORY_METADATA_URL"),
            "provider_directory_request_interval_seconds": 20,
            "provider_directory_supported_resources": [
                "InsurancePlan",
                "Location",
                "Organization",
                "Practitioner",
                "PractitionerRole",
            ],
        },
    }


def _humana_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    humana_mod = monolith_override("humana", humana)
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    source_detail = (clean_text(seed_row_by_field.get("source_detail")) or "").lower()
    should_override = (
        api_base == monolith_attr("HUMANA_PROVIDER_DIRECTORY_BASE")
        or api_base == humana_mod.LEGACY_BASE
        or bool(api_base and api_base.startswith(f"{humana_mod.LEGACY_BASE}/"))
        or any(
            _has_exact_url_host(url, "fhir.humana.com", required_path_prefix="/api") for url in (portal_url, source_url)
        )
        or ("humana" in source_detail and _has_exact_url_host(source_detail, "fhir.humana.com"))
    )
    if not should_override:
        return None
    return humana_mod.gateway_override(monolith_module(), seed_row_by_field)


def _iehp_provider_directory_override(seed_row: dict[str, Any]) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    iehp_base = monolith_attr("IEHP_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row.get("api_base"))
    org_name = (clean_text(seed_row.get("org_name")) or "").lower()
    portal_url = (clean_text(seed_row.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row.get("source_url")) or "").lower()
    should_override = (
        bool(api_base and api_base.startswith(iehp_base))
        or "fhir.iehp.org/provider-directory" in portal_url
        or "fhir.iehp.org/provider-directory" in source_url
        or "inland empire health plan" in org_name
    )
    if not should_override:
        return None
    return {
        "api_base": iehp_base,
        "canonical_api_base": iehp_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(iehp_base),
        "metadata": {
            "provider_directory_override": "iehp_public_provider_directory",
            "provider_directory_override_reason": (
                "IEHP publishes one public R4 Provider Directory base; seed aliases can contain "
                "double-slash resource paths that return HTTP 400."
            ),
            "provider_directory_previous_api_base": clean_text(seed_row.get("api_base")),
            "provider_directory_confirmed_base": iehp_base,
            "provider_directory_confirmed_metadata_url": monolith_attr("IEHP_PROVIDER_DIRECTORY_METADATA_URL"),
            "provider_directory_supported_resources": [
                "HealthcareService",
                "InsurancePlan",
                "Location",
                "Organization",
                "Practitioner",
                "PractitionerRole",
            ],
        },
    }


def _scan_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    scan_portal = monolith_attr("SCAN_DEVELOPER_PORTAL_URL")
    scan_base = monolith_attr("SCAN_PROVIDER_DIRECTORY_BASE")
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_name = (clean_text(seed_row_by_field.get("org_name")) or "").lower()
    exact_host = monolith_override("_has_exact_url_host", _has_exact_url_host)
    should_override = (
        api_base in {scan_portal, scan_base}
        or any(exact_host(url, "developer.scanhealthplan.com") for url in (portal_url, source_url))
        or ("scan health plan" in org_name and exact_host(api_base or "", "developer.scanhealthplan.com"))
    )
    if not should_override:
        return None
    return {
        "api_base": scan_base,
        "canonical_api_base": scan_base,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(scan_base),
        "metadata": {
            "provider_directory_override": "scan_providerdirectory_intersystems",
            "provider_directory_override_reason": (
                "SCAN's developer portal embeds the Provider Directory OpenAPI spec with "
                "providerdirectory.scanhealthplan.com as the FHIR server."
            ),
            "provider_directory_previous_api_base": clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": scan_base,
            "provider_directory_confirmed_catalog_url": scan_portal,
            "provider_directory_confirmed_doc_url": monolith_attr("SCAN_PROVIDER_DIRECTORY_DOC_URL"),
            "provider_directory_coverage_mode": "probe_only",
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_acquisition_enabled": True,
            "provider_directory_expected_nonempty_resources": list(monolith_attr("SCAN_EXPECTED_NONEMPTY_RESOURCES")),
            monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY"): {
                "enabled": True,
                "resources": monolith_attr("SCAN_LAST_UPDATED_PARTITION_RESOURCES"),
            },
            "provider_directory_blocked_reason": monolith_attr("PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON"),
        },
    }


def _source_seed_metadata(seed_row: dict[str, Any]) -> dict[str, Any]:
    clean_text = monolith_override("_clean_text", _clean_text)
    metadata = {
        "external_seed_id": clean_text(seed_row.get("id")),
        "note": clean_text(seed_row.get("note")),
    }
    seed_metadata = monolith_override("_json_object", _json_object)(seed_row.get("metadata_json"))
    if seed_metadata:
        metadata.update(seed_metadata)
        metadata["external_seed_id"] = clean_text(seed_row.get("id"))
        metadata["note"] = clean_text(seed_row.get("note"))
    if clean_text(seed_row.get("source")) == "amerihealth-caritas-developer-portal":
        metadata["provider_directory_replaces_stale_generic_api_bases"] = [
            monolith_attr("AMERIHEALTH_CARITAS_STALE_GENERIC_BASE")
        ]
        metadata["provider_directory_confirmed_catalog_url"] = monolith_attr("AMERIHEALTH_CARITAS_DOC_URL")
    return metadata


def _source_seed_override(seed_row: dict[str, Any]) -> dict[str, Any] | None:
    override_builders = (
        monolith_override("_aetna_provider_directory_override", _aetna_provider_directory_override),
        monolith_override("_alohr_provider_directory_override", _alohr_provider_directory_override),
        monolith_override("_cigna_provider_directory_override", _cigna_provider_directory_override),
        monolith_override("_caresource_provider_directory_override", _caresource_provider_directory_override),
        monolith_override("_centene_provider_directory_override", _centene_provider_directory_override),
        monolith_override(
            "_amerihealth_caritas_provider_directory_override", _amerihealth_caritas_provider_directory_override
        ),
        monolith_override("_molina_provider_directory_override", _molina_provider_directory_override),
        monolith_override("_uhc_provider_directory_override", _uhc_provider_directory_override),
        monolith_override("_el_dorado_provider_directory_override", _el_dorado_provider_directory_override),
        monolith_override("_michigan_provider_directory_override", _michigan_provider_directory_override),
        monolith_override("_washington_provider_directory_override", _washington_provider_directory_override),
        monolith_override("_state_public_provider_directory_override", _state_public_provider_directory_override),
        monolith_override("_maine_provider_directory_override", _maine_provider_directory_override),
        monolith_override("_hap_provider_directory_override", _hap_provider_directory_override),
        monolith_override("_humana_provider_directory_override", _humana_provider_directory_override),
        monolith_override("_iehp_provider_directory_override", _iehp_provider_directory_override),
        monolith_override("_scan_provider_directory_override", _scan_provider_directory_override),
    )
    return next(
        (override for builder in override_builders if (override := builder(seed_row))),
        None,
    )


def _normalize_source_seed_base(
    seed_row: dict[str, Any],
    api_base: str | None,
    canonical_api_base: str | None,
    metadata: dict[str, Any],
    endpoint_overrides: dict[str, Any],
) -> tuple[str | None, str | None, dict[str, Any]]:
    parent_api_base = _resource_or_metadata_parent_base(api_base)
    if parent_api_base and _canonical_base(parent_api_base) != canonical_api_base:
        previous_api_base = api_base
        metadata.setdefault("provider_directory_previous_api_base", api_base)
        metadata["provider_directory_base_normalization"] = "resource_or_metadata_parent_base"
        metadata["provider_directory_confirmed_base"] = parent_api_base
        endpoint_overrides = _rebased_derived_endpoint_fields(
            seed_row,
            endpoint_overrides,
            previous_api_base or "",
            parent_api_base,
        )
        api_base = parent_api_base
        canonical_api_base = _canonical_base(parent_api_base)
    return api_base, canonical_api_base, endpoint_overrides


def _source_seed_endpoint_fields(seed_row: dict[str, Any], endpoint_overrides: dict[str, Any]) -> dict[str, str | None]:
    clean_text = monolith_override("_clean_text", _clean_text)
    endpoint_fields = (
        "endpoint_insurance_plan",
        "endpoint_practitioner",
        "endpoint_practitioner_role",
        "endpoint_organization",
        "endpoint_organization_affiliation",
        "endpoint_location",
        "endpoint_healthcare_service",
        "endpoint_network",
        "endpoint_endpoint",
    )
    return {
        field_name: clean_text(
            endpoint_overrides.get(field_name) if field_name in endpoint_overrides else seed_row.get(field_name)
        )
        for field_name in endpoint_fields
    }


def _source_seed_direct_fields(seed_row: dict[str, Any]) -> dict[str, Any]:
    clean_text = monolith_override("_clean_text", _clean_text)
    clean_field_by_output = {
        "fhir_version": "fhir_version",
        "compliance_flag": "compliance_flag",
        "violation_type": "violation_type",
        "violation_detail": "violation_detail",
        "data_quality_flag": "data_quality_flag",
        "data_quality_sample_npi": "data_quality_sample_npi",
        "data_quality_practitioner_count": "data_quality_practitioner_count",
        "data_quality_checked": "data_quality_checked",
        "seed_source": "source",
        "seed_source_detail": "source_detail",
        "seed_source_url": "source_url",
        "seed_source_date": "source_date",
        "seed_row_id": "id",
        "id_provider_alt": "id_provider_alt",
        "team_status": "team_status",
    }
    bool_fields = (
        "is_medicare_advantage",
        "is_medicaid_mco",
        "is_chip",
        "is_qhp",
    )
    return {
        **{
            output_name: clean_text(seed_row.get(seed_name)) for output_name, seed_name in clean_field_by_output.items()
        },
        **{field_name: _bool_from_seed(seed_row.get(field_name)) for field_name in bool_fields},
    }


def _source_seed_override_fields(seed_row: dict[str, Any], override: dict[str, Any] | None) -> dict[str, Any]:
    clean_text = monolith_override("_clean_text", _clean_text)
    return {
        "org_name": (
            override.get("org_name")
            if override and "org_name" in override
            else clean_text(seed_row.get("org_name")) or "Unknown payer"
        ),
        "plan_name": (
            override.get("plan_name") if override and "plan_name" in override else clean_text(seed_row.get("plan_name"))
        ),
        "requires_registration": (
            bool(override["requires_registration"])
            if override and "requires_registration" in override
            else bool(_bool_from_seed(seed_row.get("requires_registration")))
        ),
        "requires_api_key": (
            bool(override["requires_api_key"])
            if override and "requires_api_key" in override
            else bool(_bool_from_seed(seed_row.get("requires_api_key")))
        ),
        "auth_type": (override.get("auth_type") if override else clean_text(seed_row.get("auth_type"))),
        "last_validated_status": (
            clean_text(override.get("last_validated_status"))
            if override and "last_validated_status" in override
            else clean_text(seed_row.get("last_validated_status"))
        ),
    }


def _source_row_from_seed(seed_row: dict[str, Any]) -> dict[str, Any]:
    """Run the source row from seed step within provider-directory ingestion."""
    clean_text = monolith_override("_clean_text", _clean_text)
    now = monolith_override("_now", _now)()
    api_base = clean_text(seed_row.get("api_base"))
    canonical_api_base = monolith_override("_canonical_base", _canonical_base)(api_base)
    metadata = monolith_override("_source_seed_metadata", _source_seed_metadata)(seed_row)
    override = monolith_override("_source_seed_override", _source_seed_override)(seed_row)
    if override:
        api_base = override["api_base"]
        canonical_api_base = override["canonical_api_base"]
        metadata = {**metadata, **override["metadata"]}
    endpoint_overrides = override.get("endpoints", {}) if override else {}
    api_base, canonical_api_base, endpoint_overrides = monolith_override(
        "_normalize_source_seed_base", _normalize_source_seed_base
    )(seed_row, api_base, canonical_api_base, metadata, endpoint_overrides)
    source_identity_api_base = (override.get("source_identity_api_base") if override else None) or api_base
    source_id = monolith_override("_stable_source_id", _stable_source_id)(
        {
            **seed_row,
            "api_base": source_identity_api_base,
        }
    )
    return {
        "source_id": source_id,
        "org_tin": clean_text(seed_row.get("org_tin")),
        **monolith_override("_source_seed_override_fields", _source_seed_override_fields)(seed_row, override),
        "portal_url": clean_text(seed_row.get("portal_url")),
        "api_base": api_base,
        "canonical_api_base": canonical_api_base,
        **monolith_override("_source_seed_endpoint_fields", _source_seed_endpoint_fields)(seed_row, endpoint_overrides),
        "last_validated": clean_text(seed_row.get("last_validated")),
        **monolith_override("_source_seed_direct_fields", _source_seed_direct_fields)(seed_row),
        "metadata_json": metadata,
        "created_at": now,
        "updated_at": now,
    }
