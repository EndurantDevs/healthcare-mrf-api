# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""FHIR CapabilityStatement and per-resource record parsers."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

from db.models import (
    ProviderDirectoryEndpoint,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryLocation,
    ProviderDirectoryOrganization,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryPractitioner,
    ProviderDirectoryPractitionerRole,
)
from process import provider_directory_selecthealth as selecthealth
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_module, monolith_override
from process.importers.provider_directory.normalization.fhir_fields import (
    _codings,
    _first_reference,
    _insurance_plan_network_references,
    _network_references,
    _normalized_identifiers,
    _normalized_insurance_plan_backbones,
    _normalized_insurance_plan_coverage,
    _plan_net_accepting_patients,
    _practitioner_role_completeness_fields,
    _references,
    _resource_id,
    _resource_npi,
)
from process.importers.provider_directory.normalization.fhir_profiles import (
    _address,
    _administrative_gender,
    _fax,
    _location_contact_fields,
    _name,
    _normalized_communications,
    _normalized_fhir_addresses,
    _normalized_human_names,
    _normalized_organization_contacts,
    _normalized_photo_metadata,
    _normalized_qualifications,
    _normalized_service_eligibility,
    _period,
    _phone,
    _practitioner_derived_profile_fields,
    _telecom,
)
from process.importers.provider_directory.normalization.primitives import (
    _clean_text,
    _now,
    _profile_text,
    _string_list,
)
from process.importers.provider_directory.normalization.urls import (
    _fhir_acquisition_fields,
    _sanitized_fhir_url_identity,
)
from process.importers.provider_directory.reverse_lookup.models import FHIRAcquisitionContext
from process.provider_directory_identifier_policy import (
    identifier_value as _identifier_value,
)
from process.provider_directory_identifier_policy import (
    tax_id as _tin,
)

__all__ = (
    "_capability_resource_support",
    "_fhir_resource_base_fields",
    "_parse_endpoint_resource",
    "_parse_healthcare_service_resource",
    "_parse_insurance_plan_resource",
    "_parse_location_resource",
    "_parse_organization_affiliation_resource",
    "_parse_organization_resource",
    "_parse_practitioner_resource",
    "_parse_practitioner_role_resource",
    "parse_capability",
    "parse_fhir_resource",
)


def _capability_resource_support(
    capability_payload: Mapping[str, Any],
) -> tuple[list[str], dict[str, list[str]]]:
    """Extract advertised resource types and their search parameters."""
    clean_text = monolith_override("_clean_text", _clean_text)
    rest_resources: list[str] = []
    search_params_by_resource: dict[str, list[str]] = {}
    for rest in capability_payload.get("rest") or []:
        if not isinstance(rest, dict):
            continue
        for resource in rest.get("resource") or []:
            if not isinstance(resource, dict):
                continue
            resource_type = clean_text(resource.get("type"))
            if not resource_type:
                continue
            rest_resources.append(resource_type)
            names = [
                str(search_parameter.get("name"))
                for search_parameter in resource.get("searchParam") or []
                if isinstance(search_parameter, dict) and clean_text(search_parameter.get("name"))
            ]
            search_params_by_resource[resource_type] = names
    return rest_resources, search_params_by_resource


def parse_capability(
    source_record: dict[str, Any],
    capability_payload: dict[str, Any],
    probe: dict[str, Any],
) -> dict[str, Any]:
    """Parse capability into normalized provider-directory records."""
    clean_text = monolith_override("_clean_text", _clean_text)
    rest_resources, search_params_by_resource = monolith_override(
        "_capability_resource_support", _capability_resource_support
    )(capability_payload)
    raw_software = capability_payload.get("software")
    software: dict[str, Any] = raw_software if isinstance(raw_software, dict) else {}
    raw_implementation = capability_payload.get("implementation")
    implementation: dict[str, Any] = raw_implementation if isinstance(raw_implementation, dict) else {}
    digest = (
        monolith_override("hashlib", hashlib)
        .sha256(json.dumps(capability_payload, sort_keys=True, default=str).encode("utf-8"))
        .hexdigest()
    )
    return {
        "source_id": source_record["source_id"],
        "api_base": source_record.get("api_base"),
        "metadata_url": probe.get("url"),
        "probe_status": probe["status"],
        "http_status": probe.get("http_status"),
        "response_time_ms": probe.get("response_time_ms"),
        "resource_type": clean_text(capability_payload.get("resourceType")),
        "fhir_version": clean_text(capability_payload.get("fhirVersion")),
        "software_name": clean_text(software.get("name")),
        "software_version": clean_text(software.get("version")),
        "implementation_url": clean_text(implementation.get("url")),
        "formats": capability_payload.get("format") or [],
        "supported_resources": sorted(set(rest_resources)),
        "search_params": search_params_by_resource,
        "auth_required": probe["status"] == "auth_required",
        "error": probe.get("error"),
        "capability_hash": digest,
        "probed_at": monolith_override("_now", _now)(),
        "run_id": probe.get("run_id"),
        "metadata_json": {
            "publisher": clean_text(capability_payload.get("publisher")),
            "date": clean_text(capability_payload.get("date")),
            "kind": clean_text(capability_payload.get("kind")),
        },
    }


def _fhir_resource_base_fields(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
    acquisition: FHIRAcquisitionContext | None,
    run_id: str | None,
) -> dict[str, Any]:
    observed_at = monolith_override("_now", _now)()
    return {
        "source_id": source_id,
        "resource_id": monolith_override("_resource_id", _resource_id)(resource),
        "resource_url": monolith_override("_sanitized_fhir_url_identity", _sanitized_fhir_url_identity)(resource_url),
        **monolith_override("_fhir_acquisition_fields", _fhir_acquisition_fields)(resource, acquisition),
        "last_seen_run_id": run_id,
        "observed_at": observed_at,
        "updated_at": observed_at,
    }


def _parse_insurance_plan_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    identifier_value = monolith_override("_identifier_value", _identifier_value)
    period_start, period_end = _period(resource)
    plan = next(
        (resource_item for resource_item in resource.get("plan") or [] if isinstance(resource_item, dict)),
        {},
    )
    identifier = identifier_value(plan, "planid", "plan-id", "hios", allow_systemless=True) or identifier_value(
        resource, "plan", "hios", "formulary_id", allow_systemless=True
    )
    return ProviderDirectoryInsurancePlan, {
        **base,
        "plan_identifier": identifier,
        "product_identifiers": _normalized_identifiers(resource.get("identifier")),
        "plan_backbones": _normalized_insurance_plan_backbones(resource),
        "coverage": _normalized_insurance_plan_coverage(resource),
        "status": clean_text(resource.get("status")),
        "name": clean_text(resource.get("name")),
        "aliases": resource.get("alias") or [],
        "type_codes": _codings(resource.get("type")),
        "owned_by_ref": _first_reference(resource.get("ownedBy")),
        "administered_by_ref": _first_reference(resource.get("administeredBy")),
        "network_refs": _insurance_plan_network_references(resource),
        "coverage_area_refs": _references(resource.get("coverageArea")),
        "plan_json": plan or None,
        "period_start": period_start,
        "period_end": period_end,
    }


def _parse_practitioner_resource(
    resource: dict[str, Any],
    base: dict[str, Any],
    acquisition: FHIRAcquisitionContext | None,
) -> tuple[type, dict[str, Any]]:
    family, given, full_name = _name(resource)
    return ProviderDirectoryPractitioner, {
        **base,
        "npi": _resource_npi(resource, source_id=base["source_id"]),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "names": _normalized_human_names(resource.get("name")),
        "family_name": family,
        "given_names": given,
        "full_name": full_name,
        "administrative_gender": _administrative_gender(resource),
        **_practitioner_derived_profile_fields(
            resource,
            as_of=(
                acquisition.semantic_projection_as_of
                if acquisition is not None and acquisition.semantic_projection_as_of is not None
                else base["observed_at"].date()
            ),
        ),
        "telecom": _telecom(resource),
        "addresses": _normalized_fhir_addresses(resource.get("address")),
        "qualification_codes": _codings(
            [
                resource_item.get("code")
                for resource_item in resource.get("qualification") or []
                if isinstance(resource_item, dict)
            ]
        ),
        "qualifications": _normalized_qualifications(resource.get("qualification")),
        "communication_codes": _codings(resource.get("communication")),
        "communications": _normalized_communications(resource.get("communication")),
        "photos": _normalized_photo_metadata(resource.get("photo")),
    }


def _parse_organization_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    return ProviderDirectoryOrganization, {
        **base,
        "npi": _resource_npi(resource, source_id=base["source_id"]),
        "tax_id": monolith_override("_tin", _tin)(resource, source_id=base["source_id"]),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "name": monolith_override("_clean_text", _clean_text)(resource.get("name")),
        "aliases": resource.get("alias") or [],
        "type_codes": _codings(resource.get("type")),
        "telecom": _telecom(resource),
        "address_json": resource.get("address") or [],
        "contacts": _normalized_organization_contacts(resource.get("contact")),
        "part_of_ref": _first_reference(resource.get("partOf")),
        "endpoint_refs": _references(resource.get("endpoint")),
    }


def _parse_location_resource(
    resource: dict[str, Any],
    base: dict[str, Any],
    *,
    normalize_location_contacts: bool,
) -> tuple[type, dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    telecom = _telecom(resource)
    address = _address(resource)
    telephone_number = _phone(telecom)
    fax_number = _fax(telecom)
    resource_row_map = {
        **base,
        "status": clean_text(resource.get("status")),
        "name": clean_text(resource.get("name")),
        "description": _profile_text(resource.get("description")),
        "mode": clean_text(resource.get("mode")),
        "type_codes": _codings(resource.get("type")),
        "physical_type_codes": _codings(resource.get("physicalType")),
        "managing_organization_ref": _first_reference(resource.get("managingOrganization")),
        "telephone_number": telephone_number,
        "fax_number": fax_number,
        "telecom": telecom,
        "addresses": _normalized_fhir_addresses(resource.get("address")),
        "hours_of_operation": [
            hours_entry for hours_entry in resource.get("hoursOfOperation") or [] if isinstance(hours_entry, dict)
        ],
        "availability_exceptions": _profile_text(resource.get("availabilityExceptions")),
        "photos": _normalized_photo_metadata(resource.get("photo")),
        **{key: address_value for key, address_value in address.items() if key != "address_json"},
    }
    if normalize_location_contacts:
        resource_row_map.update(_location_contact_fields(telephone_number, fax_number, address.get("country_code")))
    return ProviderDirectoryLocation, resource_row_map


def _parse_practitioner_role_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    resource = monolith_override("selecthealth", selecthealth).normalize_practitioner_role_resource(resource)
    period_start, period_end = _period(resource)
    return ProviderDirectoryPractitionerRole, {
        **base,
        "npi": _resource_npi(resource, source_id=base["source_id"], allow_id_fallback=False),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "practitioner_ref": _first_reference(resource.get("practitioner")),
        "organization_ref": _first_reference(resource.get("organization")),
        "location_refs": _references(resource.get("location")),
        "healthcare_service_refs": _references(resource.get("healthcareService")),
        "network_refs": _network_references(resource),
        "insurance_plan_refs": _references(resource.get("insurancePlan")),
        "endpoint_refs": _references(resource.get("endpoint")),
        "specialty_codes": _codings(resource.get("specialty")),
        "code_codes": _codings(resource.get("code")),
        "telecom": _telecom(resource),
        **_practitioner_role_completeness_fields(resource),
        "period_start": period_start,
        "period_end": period_end,
    }


def _parse_healthcare_service_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    return ProviderDirectoryHealthcareService, {
        **base,
        "provided_by_ref": _first_reference(resource.get("providedBy")),
        "accepting_patients": _plan_net_accepting_patients(resource),
        "npi": _resource_npi(resource, source_id=base["source_id"], allow_id_fallback=False),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "name": monolith_override("_clean_text", _clean_text)(resource.get("name")),
        "type_codes": _codings(resource.get("type")),
        "category_codes": _codings(resource.get("category")),
        "specialty_codes": _codings(resource.get("specialty")),
        "program_codes": _codings(resource.get("program")),
        "characteristic_codes": _codings(resource.get("characteristic")),
        "communication_codes": _codings(resource.get("communication")),
        "referral_method_codes": _codings(resource.get("referralMethod")),
        "service_provision_codes": _codings(resource.get("serviceProvisionCode")),
        "eligibility": _normalized_service_eligibility(resource.get("eligibility")),
        "appointment_required": resource.get("appointmentRequired")
        if isinstance(resource.get("appointmentRequired"), bool)
        else None,
        "location_refs": _references(resource.get("location")),
        "endpoint_refs": _references(resource.get("endpoint")),
        "telecom": _telecom(resource),
        "coverage_area_refs": _references(resource.get("coverageArea")),
        "available_time": [
            availability_entry
            for availability_entry in resource.get("availableTime") or []
            if isinstance(availability_entry, dict)
        ],
        "not_available": [
            exception_entry
            for exception_entry in resource.get("notAvailable") or []
            if isinstance(exception_entry, dict)
        ],
        "availability_exceptions": _profile_text(resource.get("availabilityExceptions")),
        "extra_details": _profile_text(resource.get("extraDetails")),
        "comment": _profile_text(resource.get("comment")),
        "photos": _normalized_photo_metadata(resource.get("photo")),
    }


def _parse_organization_affiliation_resource(
    resource: dict[str, Any], base: dict[str, Any]
) -> tuple[type, dict[str, Any]]:
    period_start, period_end = _period(resource)
    return ProviderDirectoryOrganizationAffiliation, {
        **base,
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "organization_ref": _first_reference(resource.get("organization")),
        "participating_organization_ref": _first_reference(resource.get("participatingOrganization")),
        "network_refs": _references(resource.get("network")),
        "insurance_plan_refs": _references(resource.get("insurancePlan")),
        "location_refs": _references(resource.get("location")),
        "healthcare_service_refs": _references(resource.get("healthcareService")),
        "endpoint_refs": _references(resource.get("endpoint")),
        "specialty_codes": _codings(resource.get("specialty")),
        "code_codes": _codings(resource.get("code")),
        "telecom": _telecom(resource),
        "period_start": period_start,
        "period_end": period_end,
    }


def _parse_endpoint_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    period_start, period_end = _period(resource)
    raw_connection_type = resource.get("connectionType")
    connection_type: dict[str, Any] = raw_connection_type if isinstance(raw_connection_type, dict) else {}
    contact = resource.get("contact") or []
    return ProviderDirectoryEndpoint, {
        **base,
        "status": clean_text(resource.get("status")),
        "connection_type_system": clean_text(connection_type.get("system")),
        "connection_type_code": clean_text(connection_type.get("code")),
        "connection_type_display": clean_text(connection_type.get("display")),
        "name": clean_text(resource.get("name")),
        "managing_organization_ref": _first_reference(resource.get("managingOrganization")),
        "contact": ([item for item in contact if isinstance(item, dict)] if isinstance(contact, list) else []),
        "period_start": period_start,
        "period_end": period_end,
        "payload_type_codes": _codings(resource.get("payloadType")),
        "payload_mime_types": _string_list(resource.get("payloadMimeType")),
        "address": clean_text(resource.get("address")),
        "header": _string_list(resource.get("header")),
    }


def parse_fhir_resource(
    source_id: str,
    resource: dict[str, Any],
    *,
    resource_url: str | None = None,
    acquisition: FHIRAcquisitionContext | None = None,
    run_id: str | None = None,
    normalize_location_contacts: bool = True,
) -> tuple[type, dict[str, Any]] | None:
    """Parse fhir resource into normalized provider-directory records."""
    resource, resource_url, acquisition = monolith_override(
        "source_selection", source_selection
    ).normalize_resource_and_acquisition(
        monolith_module(),
        source_id,
        resource,
        resource_url,
        acquisition,
    )
    base = monolith_override("_fhir_resource_base_fields", _fhir_resource_base_fields)(
        source_id, resource, resource_url, acquisition, run_id
    )
    resource_type = resource.get("resourceType")
    if resource_type == "InsurancePlan":
        return monolith_override("_parse_insurance_plan_resource", _parse_insurance_plan_resource)(resource, base)
    if resource_type == "Practitioner":
        return monolith_override("_parse_practitioner_resource", _parse_practitioner_resource)(
            resource, base, acquisition
        )
    if resource_type == "Organization":
        return monolith_override("_parse_organization_resource", _parse_organization_resource)(resource, base)
    if resource_type == "Location":
        return monolith_override("_parse_location_resource", _parse_location_resource)(
            resource,
            base,
            normalize_location_contacts=normalize_location_contacts,
        )
    if resource_type == "PractitionerRole":
        return monolith_override("_parse_practitioner_role_resource", _parse_practitioner_role_resource)(resource, base)
    if resource_type == "HealthcareService":
        return monolith_override("_parse_healthcare_service_resource", _parse_healthcare_service_resource)(
            resource, base
        )
    if resource_type == "OrganizationAffiliation":
        return monolith_override("_parse_organization_affiliation_resource", _parse_organization_affiliation_resource)(
            resource, base
        )
    if resource_type == "Endpoint":
        return monolith_override("_parse_endpoint_resource", _parse_endpoint_resource)(resource, base)
    return None
