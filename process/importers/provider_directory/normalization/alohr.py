# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ALOHR GraphQL provider and organization row normalization helpers."""

from __future__ import annotations

import datetime
import hashlib
import json
import re
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_logger, monolith_override
from process.importers.provider_directory.normalization.fhir_fields import _resource_id
from process.importers.provider_directory.normalization.fhir_resources import parse_fhir_resource
from process.importers.provider_directory.normalization.primitives import _canonical_base, _clean_text
from process.importers.provider_directory.pagination import _validated_semantic_projection_as_of
from process.importers.provider_directory.reverse_lookup.models import FHIRAcquisitionContext

__all__ = (
    "_alohr_address_items",
    "_alohr_location_resource",
    "_alohr_npi",
    "_alohr_practitioner_resource",
    "_alohr_provider_role_resource",
    "_alohr_resource_id",
    "_alohr_reviewed_boolean_extensions",
    "_alohr_specialty_codings",
    "_alohr_telecom",
    "_append_alohr_organization_rows",
    "_append_alohr_parsed_resource",
    "_append_alohr_provider_rows",
    "_uses_alohr_graphql_connector",
)


def _uses_alohr_graphql_connector(source: dict[str, Any]) -> bool:
    api_base = monolith_override("_canonical_base", _canonical_base)(
        source.get("api_base") or source.get("canonical_api_base")
    )
    if api_base in {
        monolith_attr("ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE"),
        monolith_attr("ALOHR_FHIR_PROVIDER_DIRECTORY_BASE"),
    }:
        return True
    raw_metadata = source.get("metadata_json")
    metadata: dict[str, Any] = raw_metadata if isinstance(raw_metadata, dict) else {}
    return metadata.get("provider_directory_graphql_tenant_id") == monolith_attr("ALOHR_TENANT_ID")


def _alohr_resource_id(prefix: str, *parts: Any) -> str:
    clean_text = monolith_override("_clean_text", _clean_text)
    cleaned_parts = [clean_text(part) or "" for part in parts]
    raw = "|".join(cleaned_parts)
    digest = monolith_override("hashlib", hashlib).sha256(raw.encode("utf-8")).hexdigest()[:16]
    candidate = clean_text(parts[0]) if parts else None
    if candidate and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", candidate):
        return candidate if prefix == "" else f"{prefix}-{candidate}"
    return f"{prefix}-{digest}" if prefix else digest


def _alohr_npi(value: Any) -> int | None:
    text = monolith_override("_clean_text", _clean_text)(value)
    if not text or not text.isdigit():
        return None
    try:
        return monolith_override("int", int)(text)
    except Exception as exc:
        monolith_logger().debug("Ignoring unparseable ALOHR NPI value: %s", exc)
        return None


def _alohr_telecom(*telecom_items: Any) -> list[dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    telecom_rows: list[dict[str, Any]] = []
    for telecom_item_by_field in telecom_items:
        if not telecom_item_by_field:
            continue
        if isinstance(telecom_item_by_field, list):
            nested_telecom_items = telecom_item_by_field
        elif isinstance(telecom_item_by_field, dict):
            contacts = telecom_item_by_field.get("contacts")
            nested_telecom_items = (
                [contacts] if isinstance(contacts, dict) else contacts if isinstance(contacts, list) else []
            )
        else:
            telecom_value = clean_text(telecom_item_by_field)
            if telecom_value:
                system = "email" if "@" in telecom_value else "phone"
                telecom_rows.append({"system": system, "value": telecom_value})
            continue
        for nested in nested_telecom_items:
            if not isinstance(nested, dict):
                continue
            system = clean_text(nested.get("system"))
            telecom_value = clean_text(nested.get("value"))
            if system and telecom_value:
                telecom_rows.append({"system": system, "value": telecom_value, "use": clean_text(nested.get("use"))})
    deduped_telecom_rows: list[dict[str, Any]] = []
    seen_telecom_keys: set[tuple[str | None, str | None, str | None]] = set()
    for telecom_item_by_field in telecom_rows:
        key = (
            telecom_item_by_field.get("system"),
            telecom_item_by_field.get("value"),
            telecom_item_by_field.get("use"),
        )
        if key in seen_telecom_keys:
            continue
        seen_telecom_keys.add(key)
        deduped_telecom_rows.append(
            {key: telecom_value for key, telecom_value in telecom_item_by_field.items() if telecom_value is not None}
        )
    return deduped_telecom_rows


def _alohr_specialty_codings(code: Any, display: Any) -> list[dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    clean_code = clean_text(code)
    clean_display = clean_text(display)
    if not clean_code and not clean_display:
        return []
    coding_by_field: dict[str, Any] = {}
    if clean_code:
        coding_by_field.update({"system": "http://nucc.org/provider-taxonomy", "code": clean_code})
    if clean_display:
        coding_by_field["display"] = clean_display
    return [coding_by_field]


def _alohr_address_items(address_item_by_field: dict[str, Any]) -> list[dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    raw_value = address_item_by_field.get("addresses")
    raw_addresses: list[Any] = raw_value if isinstance(raw_value, list) else []
    if not raw_addresses and isinstance(address_item_by_field.get("address"), dict):
        raw_addresses = [address_item_by_field["address"]]
    addresses: list[dict[str, Any]] = []
    seen_address_keys: set[tuple[str | None, ...]] = set()
    for raw in raw_addresses:
        if not isinstance(raw, dict):
            continue
        street1 = clean_text(raw.get("street1"))
        street2 = clean_text(raw.get("street2"))
        city = clean_text(raw.get("city"))
        state = clean_text(raw.get("state"))
        zip_code = clean_text(raw.get("zip"))
        if not any((street1, city, state, zip_code)):
            continue
        key = (street1, street2, city, state, zip_code)
        if key in seen_address_keys:
            continue
        seen_address_keys.add(key)
        address_by_field: dict[str, Any] = {
            "use": clean_text(raw.get("type")) or "work",
            "line": [address_value for address_value in (street1, street2) if address_value],
            "city": city,
            "state": state,
            "postalCode": zip_code,
            "country": "US",
        }
        if clean_text(raw.get("county")):
            address_by_field["district"] = clean_text(raw.get("county"))
        addresses.append(address_by_field)
    return addresses


def _alohr_location_resource(
    owner_id: str, owner_name: str | None, address: dict[str, Any], telecom: list[dict[str, Any]]
) -> dict[str, Any]:
    address_key = json.dumps(address, sort_keys=True)
    resource_id = _alohr_resource_id("loc", owner_id, address_key)
    return {
        "resourceType": "Location",
        "id": resource_id,
        "status": "active",
        "name": owner_name,
        "address": address,
        "telecom": telecom,
    }


def _append_alohr_parsed_resource(
    rows_by_model: dict[type, list[dict[str, Any]]],
    source_id: str,
    resource: dict[str, Any],
    *,
    run_id: str | None,
    semantic_projection_as_of: str | None = None,
) -> None:
    resource_type = monolith_override("_clean_text", _clean_text)(resource.get("resourceType")) or "Resource"
    resource_id = monolith_override("_resource_id", _resource_id)(resource)
    acquisition_cls = monolith_override("FHIRAcquisitionContext", FHIRAcquisitionContext)
    validate_as_of = monolith_override("_validated_semantic_projection_as_of", _validated_semantic_projection_as_of)
    parsed = monolith_override("parse_fhir_resource", parse_fhir_resource)(
        source_id,
        resource,
        resource_url=f"urn:healthporta:provider-directory:alohr:{resource_type}:{resource_id}",
        acquisition=acquisition_cls(
            fetch_url=monolith_attr("ALOHR_GRAPHQL_URL"),
            fetch_mode="graphql",
            semantic_projection_as_of=(
                datetime.date.fromisoformat(validate_as_of(semantic_projection_as_of))
                if semantic_projection_as_of is not None
                else None
            ),
        ),
        run_id=run_id,
        normalize_location_contacts=resource.get("resourceType") != "Location",
    )
    if parsed:
        model, parsed_resource_row = parsed
        rows_by_model.setdefault(model, []).append(parsed_resource_row)


def _alohr_reviewed_boolean_extensions(
    provider: dict[str, Any],
) -> list[dict[str, Any]]:
    """Map only explicit ALOHR booleans into reviewed local extensions."""

    extensions = []
    for extension_url, value in (
        ("https://healthporta.com/fhir/provider-directory/telehealth", provider.get("telehealth")),
        ("https://healthporta.com/fhir/provider-directory/accepting-medicaid", provider.get("acceptingMedicaid")),
    ):
        if isinstance(value, bool):
            extensions.append({"url": extension_url, "valueBoolean": value})
    return extensions


def _alohr_provider_role_resource(
    provider: dict[str, Any],
    provider_id: str,
    location_refs: list[dict[str, str]],
    specialty: list[dict[str, Any]],
    telecom: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build one role without requiring an address-backed Location."""

    return {
        "resourceType": "PractitionerRole",
        "id": _alohr_resource_id(
            "role",
            provider_id,
            ",".join(ref["reference"] for ref in location_refs),
        ),
        "active": True,
        "practitioner": {"reference": f"Practitioner/{provider_id}"},
        "location": location_refs,
        "specialty": [{"coding": specialty}] if specialty else [],
        "telecom": telecom,
        "extension": _alohr_reviewed_boolean_extensions(provider),
    }


def _alohr_practitioner_resource(
    provider: dict[str, Any],
    provider_id: str,
    full_name: str,
    telecom: list[dict[str, Any]],
    specialty: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build one normalized Practitioner from an ALOHR provider."""

    clean_text = monolith_override("_clean_text", _clean_text)
    first_name = clean_text(provider.get("firstName"))
    npi = clean_text(provider.get("npi"))
    identifiers = [{"system": "http://hl7.org/fhir/sid/us-npi", "value": npi}] if npi else []
    return {
        "resourceType": "Practitioner",
        "id": provider_id,
        "active": True,
        "identifier": identifiers,
        "name": [
            {
                "family": clean_text(provider.get("lastName")),
                "given": [first_name] if first_name else [],
                "text": full_name or None,
            }
        ],
        "telecom": telecom,
        "qualification": ([{"code": {"coding": specialty}}] if specialty else []),
        "communication": [
            {"coding": [{"display": language}]} for language in provider.get("languages") or [] if clean_text(language)
        ],
    }


def _append_alohr_provider_rows(
    rows_by_model: dict[type, list[dict[str, Any]]],
    source_id: str,
    provider: dict[str, Any],
    *,
    run_id: str | None,
    semantic_projection_as_of: str | None = None,
) -> None:
    """Append normalized Practitioner, Location, and role rows for ALOHR."""

    clean_text = monolith_override("_clean_text", _clean_text)
    append_parsed = monolith_override("_append_alohr_parsed_resource", _append_alohr_parsed_resource)
    provider_id = clean_text(provider.get("providerId")) or _alohr_resource_id(
        "prac", provider.get("npi"), provider.get("firstName"), provider.get("lastName")
    )
    full_name = " ".join(
        provider_value
        for provider_value in (clean_text(provider.get("firstName")), clean_text(provider.get("lastName")))
        if provider_value
    )
    telecom = _alohr_telecom(provider.get("phone"), provider.get("email"))
    specialty = _alohr_specialty_codings(provider.get("specialty"), provider.get("specialtyDescription"))
    practitioner_by_field = _alohr_practitioner_resource(provider, provider_id, full_name, telecom, specialty)
    append_parsed(
        rows_by_model,
        source_id,
        practitioner_by_field,
        run_id=run_id,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    location_refs: list[dict[str, str]] = []
    for address in _alohr_address_items(provider):
        location = _alohr_location_resource(provider_id, full_name or provider_id, address, telecom)
        append_parsed(
            rows_by_model,
            source_id,
            location,
            run_id=run_id,
            semantic_projection_as_of=semantic_projection_as_of,
        )
        location_refs.append({"reference": f"Location/{location['id']}"})
    role = _alohr_provider_role_resource(provider, provider_id, location_refs, specialty, telecom)
    append_parsed(
        rows_by_model,
        source_id,
        role,
        run_id=run_id,
        semantic_projection_as_of=semantic_projection_as_of,
    )


def _append_alohr_organization_rows(
    rows_by_model: dict[type, list[dict[str, Any]]],
    source_id: str,
    organization: dict[str, Any],
    *,
    run_id: str | None,
    semantic_projection_as_of: str | None = None,
) -> None:
    clean_text = monolith_override("_clean_text", _clean_text)
    append_parsed = monolith_override("_append_alohr_parsed_resource", _append_alohr_parsed_resource)
    org_id = clean_text(organization.get("orgId")) or _alohr_resource_id(
        "org", organization.get("npi"), organization.get("name")
    )
    contacts = []
    for organization_item_by_field in organization.get("contacts") or []:
        if isinstance(organization_item_by_field, dict):
            contacts.extend(organization_item_by_field.get("contacts") or [])
    contacts.extend(organization.get("organizationContact") or [])
    telecom = _alohr_telecom(contacts)
    specialty = _alohr_specialty_codings(organization.get("specialty"), organization.get("specialtyDescription"))
    identifiers = []
    if clean_text(organization.get("npi")):
        identifiers.append({"system": "http://hl7.org/fhir/sid/us-npi", "value": clean_text(organization.get("npi"))})
    organization_resource_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": identifiers,
        "name": clean_text(organization.get("name")),
        "type": [{"coding": specialty}] if specialty else [],
        "telecom": telecom,
        "address": _alohr_address_items(organization),
    }
    append_parsed(
        rows_by_model,
        source_id,
        organization_resource_by_field,
        run_id=run_id,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    for address in _alohr_address_items(organization):
        location = _alohr_location_resource(org_id, clean_text(organization.get("name")) or org_id, address, telecom)
        append_parsed(
            rows_by_model,
            source_id,
            location,
            run_id=run_id,
            semantic_projection_as_of=semantic_projection_as_of,
        )
