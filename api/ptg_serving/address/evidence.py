# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Address verification evidence, confidence policies, and table-column probes."""

from __future__ import annotations

import logging
from typing import Any

from api.ptg2_address_policy import (
    PTG_ADDRESS_KIND_POSTAL_BOX,
    PTG_CONTACT_DETAIL_FIELDS,
    classify_ptg_address_kind,
)
from api.ptg2_response import _coerce_json_payload
from api.ptg2_serving_utils import optional_bool_payload as _optional_bool_payload
from api.ptg_serving.address.contact import (
    _address_source_counts,
    _address_source_markers,
    _AddressEvidenceContext,
    _AddressEvidenceDecision,
    _apply_address_kind_policy,
    _canonical_network_name_payload,
    _coerce_str_list_payload,
    _directory_network_candidates,
    _fallback_contact_fields,
    _first_contact_value,
    _first_payload_value,
    _has_direct_payer_location_record_evidence,
    _has_displayable_address_fields,
    _has_plan_context_match,
    _has_source_file_version_trace,
    _inferred_address_evidence_decision,
    _issuer_network_key_payload,
    _no_display_address_verification,
    _payer_address_evidence_decision,
    _postal_box_address_evidence_decision,
    _pre_shaped_network_match_payload,
    _provider_directory_network_match_context_payload,
    _ptg2_table_columns,
    _set_truthful_location_confidence,
)
from api.ptg_serving.compat import serving_override

logger = logging.getLogger(__name__)


def _add_location_phone_fields(
    provider_item_by_field: dict[str, Any],
    location_data_by_field: dict[str, Any],
    address_payload: dict[str, Any],
) -> None:
    """Merge display and canonical contact fields into a provider result."""

    display_phone = _first_contact_value(
        location_data_by_field.get("telephone_number"),
        address_payload.get("telephone_number"),
        address_payload.get("telephone"),
        address_payload.get("phone"),
        location_data_by_field.get("phone"),
        location_data_by_field.get("phone_number"),
        address_payload.get("phone_number"),
    )
    canonical_phone = _first_contact_value(
        location_data_by_field.get("phone_number"),
        address_payload.get("phone_number"),
    )
    display_fax = _first_contact_value(
        location_data_by_field.get("fax_number"),
        address_payload.get("fax_number"),
        address_payload.get("fax"),
    )
    canonical_fax = _first_contact_value(
        location_data_by_field.get("fax_number_digits"),
        address_payload.get("fax_number_digits"),
    )
    fallback_contact_by_field = _fallback_contact_fields(
        canonical_phone,
        display_phone,
        canonical_fax,
        display_fax,
        location_data_by_field,
        address_payload,
    )
    if display_phone not in (None, "", "null"):
        provider_item_by_field["telephone_number"] = display_phone
        provider_item_by_field["phone"] = display_phone
    canonical_phone = _first_contact_value(
        canonical_phone,
        fallback_contact_by_field.get("phone_number"),
    )
    if canonical_phone not in (None, "", "null"):
        provider_item_by_field["phone_number"] = canonical_phone
    if display_fax not in (None, "", "null"):
        provider_item_by_field["fax_number"] = display_fax
    for field in PTG_CONTACT_DETAIL_FIELDS:
        contact_value = _first_contact_value(
            location_data_by_field.get(field),
            address_payload.get(field),
            fallback_contact_by_field.get(field),
        )
        if contact_value not in (None, "", "null"):
            provider_item_by_field[field] = contact_value


def _has_displayed_address_payload(item: dict[str, Any], address_payload: dict[str, Any]) -> bool:
    for source in (address_payload, item):
        if _has_displayable_address_fields(source):
            return True
        nested_address = source.get("address")
        if isinstance(nested_address, dict) and _has_displayable_address_fields(nested_address):
            return True
    return False


def _candidate_network_match_payload(
    *,
    ptg_network_name: str,
    provider_directory_network_name: str,
    candidate_key: str,
    network: dict[str, Any],
    context: dict[str, Any],
) -> dict[str, Any]:
    network_context_by_field = {
        key: network.get(key)
        for key in (
            "provider_directory_source",
            "provider_directory_source_id",
            "provider_directory_org_name",
            "provider_directory_plan_name",
            "provider_directory_issuer_key",
        )
        if network.get(key) not in (None, "", [])
    }
    effective_context_by_field = {**network_context_by_field, **context}
    return {
        "ptg_network_name": ptg_network_name,
        "provider_directory_network_name": provider_directory_network_name,
        "provider_directory_network_key": network.get("provider_directory_network_key") or candidate_key,
        "provider_directory_network_resource_id": (
            network.get("resource_id") or network.get("provider_directory_network_resource_id")
        ),
        "provider_directory_network_ref": network.get("ref") or network.get("provider_directory_network_ref"),
        "provider_directory_network_match_method": "canonical_network_name",
        "provider_directory_network_match_confidence": "candidate",
        "provider_directory_network_match_key": candidate_key,
        **effective_context_by_field,
        **_issuer_network_key_payload(
            effective_context_by_field,
            candidate_key,
        ),
    }


def _provider_directory_network_name_matches(
    provider_item_by_field: dict[str, Any],
    address_payload: dict[str, Any],
) -> list[dict[str, Any]]:
    """Return directory network names that corroborate one provider row."""

    ptg_names = _coerce_str_list_payload(
        _first_payload_value(
            provider_item_by_field.get("network_names"),
            address_payload.get("network_names"),
        )
    )
    ptg_by_key = {
        _canonical_network_name_payload(network_name): network_name
        for network_name in ptg_names
        if _canonical_network_name_payload(network_name)
    }
    if not ptg_by_key:
        return []

    network_match_rows: list[dict[str, Any]] = []
    seen_match_keys: set[tuple[str, str, str | None]] = set()
    seen_candidate_keys: set[str] = set()
    context = _provider_directory_network_match_context_payload(address_payload)
    for network in _directory_network_candidates(address_payload):
        if not isinstance(network, dict):
            continue
        pre_shaped_match = _pre_shaped_network_match_payload(network, ptg_by_key)
        if pre_shaped_match:
            candidate_key = _canonical_network_name_payload(pre_shaped_match.get("ptg_network_name"))
            if candidate_key and candidate_key not in seen_candidate_keys:
                seen_candidate_keys.add(candidate_key)
                network_match_rows.append(pre_shaped_match)
            continue
        candidate_values = [network.get("name"), network.get("provider_directory_network_name")]
        aliases = _coerce_json_payload(network.get("aliases"), [])
        if isinstance(aliases, list):
            candidate_values.extend(aliases)
        for candidate in candidate_values:
            candidate_key = _canonical_network_name_payload(candidate)
            if not candidate_key or candidate_key not in ptg_by_key:
                continue
            if candidate_key in seen_candidate_keys:
                continue
            match_key = (candidate_key, str(network.get("resource_id") or ""), str(network.get("ref") or ""))
            if match_key in seen_match_keys:
                continue
            seen_match_keys.add(match_key)
            seen_candidate_keys.add(candidate_key)
            network_match_rows.append(
                _candidate_network_match_payload(
                    ptg_network_name=ptg_by_key[candidate_key],
                    provider_directory_network_name=str(candidate or ""),
                    candidate_key=candidate_key,
                    network=network,
                    context=context,
                )
            )
    return network_match_rows


def _has_network_context_match(
    item: dict[str, Any],
    address_payload: dict[str, Any],
) -> bool:
    if _has_plan_context_match(address_payload):
        return True
    return bool(_provider_directory_network_name_matches(item, address_payload))


def _provider_directory_address_verification_evidence(
    address_payload: dict[str, Any],
    provider_directory_network_name_matches: list[dict[str, Any]],
) -> dict[str, Any] | None:
    evidence_by_field = _coerce_json_payload(
        address_payload.get("address_verification_evidence"),
        {},
    )
    if not isinstance(evidence_by_field, dict):
        evidence_by_field = {}
    if not evidence_by_field and not provider_directory_network_name_matches:
        return None
    updated_evidence_by_field = dict(evidence_by_field)
    if provider_directory_network_name_matches and not _has_plan_context_match(address_payload):
        matched_on = str(updated_evidence_by_field.get("matched_on") or "").strip()
        if matched_on and not matched_on.endswith("_network_name"):
            updated_evidence_by_field["matched_on"] = f"{matched_on}_network_name"
        elif not matched_on:
            updated_evidence_by_field["matched_on"] = "npi_address_key_role_location_network_name"
        updated_evidence_by_field["network_name_matches"] = provider_directory_network_name_matches
        updated_evidence_by_field["network_name_context_matched"] = True
    elif not provider_directory_network_name_matches and not _has_plan_context_match(address_payload):
        matched_on = str(updated_evidence_by_field.get("matched_on") or "").strip()
        if matched_on.endswith("_network_name"):
            updated_evidence_by_field["matched_on"] = (
                matched_on.removesuffix("_network_name") or "npi_address_key_role_location"
            )
        updated_evidence_by_field.pop("network_name_matches", None)
        updated_evidence_by_field.pop("network_name_context_matched", None)
    return updated_evidence_by_field


def _provider_directory_evidence_context(
    provider_item_by_field: dict[str, Any],
    address_payload: dict[str, Any],
    markers: set[str],
    normalized_sources: set[str],
) -> tuple[bool, list[dict[str, Any]], dict[str, Any] | None, bool]:
    """Resolve payer-directory address and network-context evidence."""

    network_matches = _provider_directory_network_name_matches(
        provider_item_by_field,
        address_payload,
    )
    is_directory_address = bool(
        markers
        & {
            "provider_directory_fhir",
            "provider_directory_address",
            "payer_provider_directory",
            "payer_directory_corroborated_location",
        }
        or normalized_sources
        & {
            "provider_directory",
            "provider_directory_fhir",
            "payer_provider_directory",
        }
    )
    evidence = _provider_directory_address_verification_evidence(
        address_payload,
        network_matches,
    )
    has_network_location = bool(
        is_directory_address
        or markers
        & {
            "payer_directory_corroborated_location",
            "provider_directory_network_location",
            "provider_directory_plan_network_location",
        }
    ) and _has_network_context_match(provider_item_by_field, address_payload)
    return is_directory_address, network_matches, evidence, has_network_location


def _address_evidence_context(
    provider_item_by_field: dict[str, Any],
    location_data_by_field: dict[str, Any],
    address_payload: dict[str, Any],
) -> _AddressEvidenceContext:
    """Collect normalized evidence before applying precedence rules."""

    location_source, confidence_code, address_sources, markers, normalized_sources = _address_source_markers(
        provider_item_by_field,
        location_data_by_field,
        address_payload,
    )
    source_count, source_mask, address_source_mask, is_multi_source = _address_source_counts(
        provider_item_by_field, address_payload
    )
    (
        is_directory_address,
        network_matches,
        directory_evidence,
        has_directory_network_location,
    ) = _provider_directory_evidence_context(
        provider_item_by_field,
        address_payload,
        markers,
        normalized_sources,
    )
    return _AddressEvidenceContext(
        location_source=location_source,
        location_confidence_code=confidence_code,
        address_sources=address_sources,
        address_precision=provider_item_by_field.get("address_precision")
        or address_payload.get("address_precision")
        or ("street" if address_payload.get("first_line") else None),
        address_kind=classify_ptg_address_kind(address_payload),
        source_count=source_count,
        source_mask=source_mask,
        address_source_mask=address_source_mask,
        is_multi_source_confirmed=is_multi_source,
        is_direct_ptg_location=bool(
            markers
            & {
                "payer_confirmed_location",
                "payer_provider_group_location",
                "ptg_provider_group_location",
                "tic_provider_group_location",
            }
            and _has_direct_payer_location_record_evidence(address_payload)
            and _has_source_file_version_trace(provider_item_by_field)
        ),
        is_provider_directory_address=is_directory_address,
        provider_directory_network_name_matches=network_matches,
        provider_directory_evidence=directory_evidence,
        is_provider_directory_network_location=has_directory_network_location,
        has_direct_mrf_address=bool(address_source_mask & 2) or "mrf" in normalized_sources,
        has_nppes_address=bool(address_source_mask & 1) or "nppes" in normalized_sources,
    )


def _address_evidence_decision(
    context: _AddressEvidenceContext,
) -> _AddressEvidenceDecision:
    """Apply fail-closed address evidence precedence."""

    return (
        _postal_box_address_evidence_decision(context)
        or _payer_address_evidence_decision(context)
        or _inferred_address_evidence_decision(context)
    )


def _address_verification_optional_values(
    context: _AddressEvidenceContext,
    address_payload: dict[str, Any],
    has_displayed_address: bool | None,
) -> dict[str, Any]:
    """Shape optional provenance fields without emitting empty values."""

    network_matches = context.provider_directory_network_name_matches
    is_postal_box = context.address_kind == PTG_ADDRESS_KIND_POSTAL_BOX
    return {
        "displayed_address_present": has_displayed_address,
        "address_kind": context.address_kind,
        "location_source": None if is_postal_box else context.location_source,
        "location_confidence_code": (None if is_postal_box else context.location_confidence_code),
        "address_precision": None if is_postal_box else context.address_precision,
        "source_count": context.source_count,
        "multi_source_confirmed": context.is_multi_source_confirmed,
        "source_mask": context.source_mask or None,
        "address_source_mask": context.address_source_mask or None,
        "provider_directory_source_id": address_payload.get("provider_directory_source_id"),
        "provider_directory_org_name": address_payload.get("provider_directory_org_name"),
        "provider_directory_plan_name": address_payload.get("provider_directory_plan_name"),
        "provider_directory_location_resource_id": address_payload.get("provider_directory_location_resource_id"),
        "provider_directory_location_name": address_payload.get("provider_directory_location_name"),
        "provider_directory_plan_context_matched": (
            True
            if _has_plan_context_match(address_payload)
            else _optional_bool_payload(address_payload.get("provider_directory_plan_context_matched"))
        ),
        "provider_directory_network_name_matched": bool(network_matches) or None,
        "provider_directory_network_context_present": _optional_bool_payload(
            address_payload.get("provider_directory_network_context_present")
        ),
        "provider_directory_network_refs": _coerce_str_list_payload(
            address_payload.get("provider_directory_network_refs")
        ),
        "provider_directory_network_names": _coerce_str_list_payload(
            address_payload.get("provider_directory_network_names")
        ),
        "provider_directory_network_matches": network_matches,
        "provider_directory_insurance_plan_refs": _coerce_str_list_payload(
            address_payload.get("provider_directory_insurance_plan_refs")
        ),
        "provider_directory_insurance_plan_matches": _coerce_str_list_payload(
            address_payload.get("provider_directory_insurance_plan_matches")
        ),
        "provider_directory_match_type": address_payload.get("provider_directory_match_type"),
        "address_verification_evidence": context.provider_directory_evidence,
        "address_provenance": _coerce_json_payload(address_payload.get("address_provenance"), []),
        "geo_evidence_level": (None if is_postal_box else address_payload.get("geo_evidence_level")),
    }


def _address_verification_payload(
    provider_item_by_field: dict[str, Any],
    location_data_by_field: dict[str, Any],
    address_payload: dict[str, Any],
) -> dict[str, Any]:
    """Describe the network and address evidence behind one provider row."""

    has_displayed_address = _has_displayed_address_payload(
        provider_item_by_field,
        address_payload,
    )
    if has_displayed_address is False:
        return _no_display_address_verification(provider_item_by_field)

    address_kind = classify_ptg_address_kind(address_payload)
    _apply_address_kind_policy(provider_item_by_field, address_kind)

    context = _address_evidence_context(provider_item_by_field, location_data_by_field, address_payload)
    decision = _address_evidence_decision(context)
    response_address_sources = list(context.address_sources)
    if decision.network_binding != "payer_confirmed_location":
        response_address_sources = [
            address_source
            for address_source in response_address_sources
            if address_source.lower().replace("-", "_") not in {"ptg", "tic", "tic_provider_group"}
        ]
    verification_by_field = {
        "rate_network_binding": "tic_provider_group_npi_tin",
        "address_network_binding": decision.network_binding,
        "address_evidence_level": decision.evidence_level,
        "requires_location_confirmation": decision.requires_confirmation,
        "reason": decision.reason,
        "network_bound_address": decision.network_binding
        in {
            "payer_confirmed_location",
            "payer_directory_corroborated_location",
        },
    }
    optional_values_by_field = _address_verification_optional_values(
        context,
        address_payload,
        has_displayed_address,
    )
    optional_values_by_field.update(
        {
            "address_sources": response_address_sources,
        }
    )
    for field_name, field_value in optional_values_by_field.items():
        if field_value not in (None, "", []):
            verification_by_field[field_name] = field_value
    _set_truthful_location_confidence(
        provider_item_by_field,
        decision.evidence_level,
    )
    return verification_by_field


async def _has_table_columns(session, table_name: str, required_columns: set[str]) -> bool:
    columns = await serving_override("_ptg2_table_columns", _ptg2_table_columns)(session, table_name)
    return bool(columns) and set(required_columns).issubset(columns)
