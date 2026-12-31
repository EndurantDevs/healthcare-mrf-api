# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contact payload normalization, fallback fields, and address-kind helpers."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api.provider_profile_snapshot import provider_read_savepoint
from api.ptg2_address_policy import (
    PTG_ADDRESS_KIND_POSTAL_BOX,
    PTG_NO_DISPLAY_ADDRESS_FIELDS,
    PTG_NO_DISPLAY_VERIFICATION_FIELDS,
    PTG_POSTAL_BOX_GEO_FIELDS,
    PTG_POSTAL_BOX_LOCATION_LABEL_FIELDS,
)
from api.ptg2_response import (
    _coerce_json_payload,
    _is_request_flag_enabled,
)
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    _safe_table_name,
)
from api.ptg_serving.compat import serving_override
from process.ext.contact_canon import canonicalize_one
from process.ptg_parts.address_assurance import (
    DIRECT_PAYER_LOCATION_RECORD_KEYS as PTG_DIRECT_PAYER_LOCATION_RECORD_KEYS,
)

logger = logging.getLogger(__name__)


def _fallback_contact_fields(
    canonical_phone: Any,
    display_phone: Any,
    canonical_fax: Any,
    display_fax: Any,
    location_data_by_field: Mapping[str, Any],
    address_payload: Mapping[str, Any],
) -> dict[str, str | bool | None]:
    is_phone_fallback_needed = canonical_phone in (None, "", "null") and display_phone not in (
        None,
        "",
        "null",
    )
    is_fax_fallback_needed = canonical_fax in (None, "", "null") and display_fax not in (
        None,
        "",
        "null",
    )
    if not is_phone_fallback_needed and not is_fax_fallback_needed:
        return {}
    return canonicalize_one(
        (
            display_phone,
            display_fax,
            _first_payload_value(
                location_data_by_field.get("country_code"),
                address_payload.get("country_code"),
                "US",
            ),
        )
    )


def _non_nullish_contact_value(value: Any) -> Any:
    """Convert source-system null sentinels to JSON-compatible nulls."""

    if isinstance(value, str) and value.strip().lower() in {
        "",
        "null",
        "none",
        "undefined",
    }:
        return None
    return value


def _request_value_or_none(value: Any) -> Any:
    """Preserve explicit numeric zero while normalizing request null sentinels."""

    return None if value in (None, "", "null") else value


def _first_contact_value(*values: Any) -> Any:
    """Return the first contact value after removing null sentinels."""

    return _first_payload_value(*(_non_nullish_contact_value(value) for value in values))


def _is_truthy_payload(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return bool(value)
    normalized = str(value or "").strip().lower()
    return normalized in {"1", "true", "t", "yes", "y"}


def _coerce_int_payload(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def _coerce_str_list_payload(value: Any) -> list[str]:
    if value in (None, ""):
        return []
    payload = _coerce_json_payload(value, None) if isinstance(value, str) else _coerce_json_payload(value, [])
    if payload in (None, ""):
        payload = value
    if isinstance(payload, str):
        payload = [payload]
    if not isinstance(payload, list):
        return []
    values: list[str] = []
    for item in payload:
        text = str(item or "").strip()
        if text and text not in values:
            values.append(text)
    return values


def _first_payload_value(*values: Any) -> Any:
    for value in values:
        if value not in (None, "", []):
            return value
    return None


def _has_payload_value(source: dict[str, Any], *keys: str) -> bool:
    return any(source.get(key) not in (None, "", [], {}) for key in keys)


def _has_displayable_address_fields(source: dict[str, Any]) -> bool:
    if _has_payload_value(
        source,
        "first_line",
        "address_line_1",
        "street",
        "street_address",
        "second_line",
        "address_line_2",
    ):
        return True
    has_city = _has_payload_value(source, "city", "city_name")
    has_region = _has_payload_value(source, "state", "state_name", "postal_code", "zip5")
    return has_city and has_region


def _has_plan_context_match(address_payload: dict[str, Any]) -> bool:
    if _is_truthy_payload(address_payload.get("provider_directory_plan_context_matched")):
        return True
    evidence = _coerce_json_payload(address_payload.get("address_verification_evidence"), {})
    if isinstance(evidence, dict):
        matched_on = str(evidence.get("matched_on") or "").strip().lower()
        return matched_on.endswith("_plan")
    return False


def _canonical_network_name_payload(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(value or "").lower())


def _pre_shaped_network_match_payload(
    network: dict[str, Any],
    ptg_by_key: dict[str, str],
) -> dict[str, Any] | None:
    ptg_name = str(network.get("ptg_network_name") or "").strip()
    provider_directory_name = str(network.get("provider_directory_network_name") or "").strip()
    candidate_key = _canonical_network_name_payload(ptg_name)
    if not candidate_key or candidate_key not in ptg_by_key or not provider_directory_name:
        return None
    network_match_by_field = dict(network)
    network_match_by_field["ptg_network_name"] = ptg_by_key[candidate_key]
    return network_match_by_field


def _provider_directory_network_match_context_payload(
    address_payload: dict[str, Any],
) -> dict[str, Any]:
    evidence_by_field = _coerce_json_payload(
        address_payload.get("address_verification_evidence"),
        {},
    )
    if not isinstance(evidence_by_field, dict):
        evidence_by_field = {}
    address_sources = {
        str(address_source or "").strip().lower().replace("-", "_")
        for address_source in _coerce_str_list_payload(address_payload.get("address_sources"))
    }
    directory_source = evidence_by_field.get("source") or address_payload.get("provider_directory_source")
    if not directory_source and "provider_directory_fhir" in address_sources:
        directory_source = "provider_directory_fhir"
    context_by_field = {
        "provider_directory_source": directory_source,
        "provider_directory_source_id": (
            address_payload.get("provider_directory_source_id")
            or evidence_by_field.get("source_id")
            or evidence_by_field.get("provider_directory_source_id")
        ),
        "provider_directory_org_name": (
            address_payload.get("provider_directory_org_name")
            or evidence_by_field.get("org_name")
            or evidence_by_field.get("provider_directory_org_name")
        ),
        "provider_directory_plan_name": (
            address_payload.get("provider_directory_plan_name")
            or evidence_by_field.get("plan_name")
            or evidence_by_field.get("provider_directory_plan_name")
        ),
    }
    return {
        field_name: field_value
        for field_name, field_value in context_by_field.items()
        if field_value not in (None, "", [])
    }


def _issuer_network_key_payload(
    context: dict[str, Any],
    candidate_key: str,
) -> dict[str, str]:
    issuer_key = str(context.get("provider_directory_issuer_key") or "").strip() or _canonical_network_name_payload(
        context.get("provider_directory_org_name") or context.get("provider_directory_plan_name")
    )
    if not issuer_key or not candidate_key:
        return {}
    return {
        "provider_directory_issuer_key": issuer_key,
        "provider_directory_issuer_network_match_key": f"{issuer_key}:{candidate_key}",
    }


def _directory_network_candidates(
    address_payload: Mapping[str, Any],
) -> list[dict[str, Any]]:
    raw_networks = _coerce_json_payload(
        address_payload.get("provider_directory_network_matches"),
        [],
    )
    network_rows = list(raw_networks) if isinstance(raw_networks, list) else []
    network_rows.extend(
        {"name": name} for name in _coerce_str_list_payload(address_payload.get("provider_directory_network_names"))
    )
    return network_rows


def _has_direct_payer_location_record_evidence(address_payload: dict[str, Any]) -> bool:
    evidence = _coerce_json_payload(address_payload.get("address_verification_evidence"), {})
    if not isinstance(evidence, dict):
        return False
    return any(evidence.get(key) not in (None, "", [], {}) for key in PTG_DIRECT_PAYER_LOCATION_RECORD_KEYS)


def _has_source_file_version_trace(item: dict[str, Any]) -> bool:
    source_trace = item.get("source_trace")
    if not isinstance(source_trace, list):
        return False
    return any(
        isinstance(entry, dict) and str(entry.get("source_file_version_id") or "").strip() for entry in source_trace
    )


def _promote_address_provenance_fields(item: dict[str, Any], address_payload: dict[str, Any]) -> None:
    address_key = address_payload.get("address_key")
    if address_key not in (None, "") and item.get("address_key") in (None, ""):
        item["address_key"] = address_key
    for key in (
        "address_precision",
        "source_count",
        "multi_source_confirmed",
        "source_mask",
        "address_source_mask",
        "location_confidence_id",
    ):
        value = address_payload.get(key)
        if value not in (None, "") and item.get(key) in (None, ""):
            item[key] = value


@dataclass(frozen=True)
class _AddressEvidenceContext:
    """Normalized address provenance inputs used for one evidence decision."""

    location_source: Any
    location_confidence_code: Any
    address_sources: list[str]
    address_precision: Any
    address_kind: str
    source_count: int | None
    source_mask: int
    address_source_mask: int
    is_multi_source_confirmed: bool
    is_direct_ptg_location: bool
    is_provider_directory_address: bool
    provider_directory_network_name_matches: list[dict[str, Any]]
    provider_directory_evidence: dict[str, Any] | None
    is_provider_directory_network_location: bool
    has_direct_mrf_address: bool
    has_nppes_address: bool


@dataclass(frozen=True)
class _AddressEvidenceDecision:
    """Public evidence classification and confirmation requirement."""

    evidence_level: str
    network_binding: str
    requires_confirmation: bool
    reason: str


def _address_source_markers(
    provider_item_by_field: Mapping[str, Any],
    location_data_by_field: Mapping[str, Any],
    address_payload: Mapping[str, Any],
) -> tuple[Any, Any, list[str], set[str], set[str]]:
    """Normalize address source markers without changing provenance priority."""

    location_source = provider_item_by_field.get("location_source") or location_data_by_field.get("location_source")
    location_confidence_code = provider_item_by_field.get("location_confidence_code") or location_data_by_field.get(
        "location_confidence_code"
    )
    source_markers = {
        str(source_marker or "").strip().lower()
        for source_marker in (
            location_source,
            location_confidence_code,
            provider_item_by_field.get("address_network_binding"),
            location_data_by_field.get("address_network_binding"),
            address_payload.get("address_network_binding"),
            address_payload.get("location_source"),
            address_payload.get("location_confidence_code"),
        )
    }
    address_sources = _coerce_str_list_payload(
        _first_payload_value(
            provider_item_by_field.get("address_sources"),
            address_payload.get("address_sources"),
        )
    )
    normalized_sources = {address_source.lower().replace("-", "_") for address_source in address_sources}
    return (
        location_source,
        location_confidence_code,
        address_sources,
        source_markers,
        normalized_sources,
    )


def _address_source_counts(
    provider_item_by_field: Mapping[str, Any],
    address_payload: Mapping[str, Any],
) -> tuple[int | None, int, int, bool]:
    """Normalize source counts, masks, and multi-source confirmation."""

    source_count = _coerce_int_payload(
        _first_payload_value(
            provider_item_by_field.get("source_count"),
            address_payload.get("source_count"),
        )
    )
    source_mask = (
        _coerce_int_payload(
            _first_payload_value(
                provider_item_by_field.get("source_mask"),
                address_payload.get("source_mask"),
            )
        )
        or 0
    )
    address_source_mask = (
        _coerce_int_payload(
            _first_payload_value(
                provider_item_by_field.get("address_source_mask"),
                address_payload.get("address_source_mask"),
            )
        )
        or 0
    )
    is_multi_source = _is_truthy_payload(
        _first_payload_value(
            provider_item_by_field.get("multi_source_confirmed"),
            address_payload.get("multi_source_confirmed"),
        )
    ) or bool(source_count is not None and source_count > 1)
    return source_count, source_mask, address_source_mask, is_multi_source


def _payer_address_evidence_decision(
    context: _AddressEvidenceContext,
) -> _AddressEvidenceDecision | None:
    """Classify payer-confirmed and payer-directory address evidence."""

    if context.is_direct_ptg_location:
        return _AddressEvidenceDecision(
            "payer_confirmed_location",
            "payer_confirmed_location",
            False,
            "The payer/PTG source supplied the provider location used for this result.",
        )
    if context.is_provider_directory_network_location:
        return _AddressEvidenceDecision(
            "payer_directory_network_location",
            "payer_directory_corroborated_location",
            False,
            "A payer Provider Directory record links this provider, network or plan context, and displayed address.",
        )
    if context.is_provider_directory_address:
        return _AddressEvidenceDecision(
            "provider_directory_address",
            "inferred_from_provider_identity",
            True,
            "A payer Provider Directory record corroborates the displayed provider address, but the PTG rate file did not supply it.",
        )
    return None


def _postal_box_address_evidence_decision(
    context: _AddressEvidenceContext,
) -> _AddressEvidenceDecision | None:
    """Keep postal boxes as mailing evidence, never priced locations."""

    if context.address_kind != PTG_ADDRESS_KIND_POSTAL_BOX:
        return None
    return _AddressEvidenceDecision(
        "postal_box_provider_address",
        "not_applicable_postal_box",
        True,
        "The displayed postal box is provider mailing evidence; it does not identify the priced service or facility location.",
    )


def _inferred_address_evidence_decision(
    context: _AddressEvidenceContext,
) -> _AddressEvidenceDecision:
    """Classify non-network-bound provider address evidence."""

    binding = "inferred_from_provider_identity"
    if context.address_precision == "city_zip":
        return _AddressEvidenceDecision(
            "city_zip_fallback",
            binding,
            True,
            "PTG proves the provider identity is in network, but only city/ZIP address evidence is available.",
        )
    if context.has_direct_mrf_address and context.is_multi_source_confirmed:
        return _AddressEvidenceDecision(
            "multi_source_direct_mrf_address",
            binding,
            True,
            "The street address is corroborated by MRF and another source, but not by this PTG rate file.",
        )
    if context.has_direct_mrf_address:
        return _AddressEvidenceDecision(
            "direct_mrf_address",
            binding,
            True,
            "The street address came from MRF provider-address evidence, but not from this PTG rate file.",
        )
    if context.is_multi_source_confirmed:
        return _AddressEvidenceDecision(
            "multi_source_provider_address",
            binding,
            True,
            "The street address is corroborated by multiple provider-address sources, but not by this PTG rate file.",
        )
    normalized_source = str(context.location_source or "").strip().lower()
    if context.has_nppes_address or normalized_source == "npi_address":
        return _AddressEvidenceDecision(
            "nppes_provider_address",
            binding,
            True,
            "PTG proves the NPI/TIN is in network; the displayed address comes from NPPES/provider enrichment.",
        )
    if normalized_source == "entity_address_unified":
        return _AddressEvidenceDecision(
            "unified_provider_address",
            binding,
            True,
            "PTG proves the provider identity is in network; the displayed address comes from unified address evidence.",
        )
    return _AddressEvidenceDecision(
        "unknown",
        binding,
        True,
        "PTG proves the provider identity is in network, but address provenance is weak or unavailable.",
    )


def _set_truthful_location_confidence(
    provider_item_by_field: dict[str, Any],
    evidence_level: str,
) -> None:
    confidence = provider_item_by_field.get("confidence")
    confidence_by_field = dict(confidence) if isinstance(confidence, Mapping) else {}
    confidence_by_field["location"] = evidence_level
    provider_item_by_field["confidence"] = confidence_by_field


def _no_display_address_verification(
    provider_item_by_field: dict[str, Any],
) -> dict[str, Any]:
    """Return fail-closed verification when no address can be displayed."""

    _set_truthful_location_confidence(provider_item_by_field, "unknown")
    return {
        "rate_network_binding": "tic_provider_group_npi_tin",
        "address_network_binding": "inferred_from_provider_identity",
        "address_evidence_level": "unknown",
        "requires_location_confirmation": True,
        "reason": "PTG proves the provider identity is in network, but no displayable address is available.",
        "displayed_address_present": False,
        "network_bound_address": False,
    }


def _strip_postal_box_geo_fields(payload: dict[str, Any]) -> None:
    """Remove fields that could turn mailing evidence into a map location."""

    for field_name in PTG_POSTAL_BOX_GEO_FIELDS:
        payload.pop(field_name, None)


def _apply_address_kind_policy(
    provider_item_by_field: dict[str, Any],
    address_kind: str,
) -> None:
    """Annotate displayable addresses and fail closed for postal boxes."""

    provider_item_by_field["address_kind"] = address_kind
    if address_kind != PTG_ADDRESS_KIND_POSTAL_BOX:
        displayed_address = provider_item_by_field.get("address")
        if isinstance(displayed_address, dict):
            displayed_address["address_kind"] = address_kind
        return
    _strip_postal_box_geo_fields(provider_item_by_field)
    for field_name in PTG_POSTAL_BOX_LOCATION_LABEL_FIELDS:
        provider_item_by_field.pop(field_name, None)
    displayed_address = provider_item_by_field.get("address")
    if isinstance(displayed_address, dict):
        displayed_address["address_kind"] = address_kind
        _strip_postal_box_geo_fields(displayed_address)
        for field_name in PTG_POSTAL_BOX_LOCATION_LABEL_FIELDS:
            displayed_address.pop(field_name, None)


def _strip_no_display_address_fields(item: dict[str, Any]) -> None:
    verification = item.get("address_verification")
    if not isinstance(verification, dict) or verification.get("displayed_address_present") is not False:
        return
    for key in PTG_NO_DISPLAY_ADDRESS_FIELDS:
        item.pop(key, None)
    for key in PTG_NO_DISPLAY_VERIFICATION_FIELDS:
        verification.pop(key, None)


def _include_unverified_addresses(args: Mapping[str, Any] | dict[str, Any]) -> bool:
    return _is_request_flag_enabled(
        args.get("include_unverified_addresses"),
        default=True,
    )


def _is_plan_scoped_ptg_request(args: Mapping[str, Any] | dict[str, Any]) -> bool:
    return bool(
        str(
            args.get("plan_id")
            or args.get("plan_external_id")
            or args.get("plan_market_type")
            or args.get("market_type")
            or ""
        ).strip()
    )


def _apply_address_display_policy(item: dict[str, Any], args: Mapping[str, Any] | dict[str, Any]) -> None:
    """PTG responses display inferred addresses by default, unless the caller asks to suppress them."""
    verification = item.get("address_verification")
    if not isinstance(verification, dict):
        _strip_no_display_address_fields(item)
        return
    if (
        verification.get("displayed_address_present") is True
        and verification.get("network_bound_address") is not True
        and _is_plan_scoped_ptg_request(args)
        and not _include_unverified_addresses(args)
    ):
        verification["displayed_address_present"] = False
        verification["network_bound_address"] = False
        verification["address_network_binding"] = "inferred_from_provider_identity"
        verification["address_evidence_level"] = "unknown"
        verification["requires_location_confirmation"] = True
        verification["reason"] = (
            "PTG proves the provider identity is in network, but the displayed address is not tied "
            "to the priced plan or network; address and phone fields are suppressed by request."
        )
        _set_truthful_location_confidence(item, "unknown")
    _strip_no_display_address_fields(item)


def _ptg2_individual_npi_exists_sql(npi_sql: str) -> str:
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    return (
        f"EXISTS (SELECT 1 FROM {schema}.npi n_entity "
        f"WHERE n_entity.npi = {npi_sql} AND COALESCE(n_entity.entity_type_code, 0) = 1)"
    )


async def _ptg2_table_columns(session, table_name: str) -> frozenset[str]:
    safe_table_name = _safe_table_name(table_name)
    if not safe_table_name:
        return frozenset()
    from api.ptg2_geo_policy import geo_scope_cache_get, geo_scope_cache_set
    from api.reader_metadata_cache import reader_metadata_get, reader_metadata_set

    cache_key = ("table_columns", id(session), safe_table_name)
    found, cached = geo_scope_cache_get(cache_key)
    if found:
        return cached
    session_info = getattr(session, "info", None)
    is_verified_reader = isinstance(session_info, dict) and session_info.get("api_reader_verified") is True
    if is_verified_reader:
        found_meta, cached_meta = reader_metadata_get(session, "ptg2_table_columns", safe_table_name)
        if found_meta and isinstance(cached_meta, frozenset):
            geo_scope_cache_set(cache_key, cached_meta)
            return cached_meta
    schema_name, bare_table_name = safe_table_name.split(".", 1)
    try:
        column_result = await serving_override("_optional_ptg2_query", _optional_ptg2_query)(
            session,
            text(
                """
                SELECT a.attname AS column_name
                  FROM pg_catalog.pg_attribute AS a
                  JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
                  JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                 WHERE n.nspname = :schema_name
                   AND c.relname = :table_name
                   AND a.attnum > 0
                   AND NOT a.attisdropped
                """
            ),
            {"schema_name": schema_name, "table_name": bare_table_name},
        )
        column_names: set[str] = set()
        for column_row in column_result:
            column_mapping = getattr(column_row, "_mapping", None)
            if column_mapping is not None:
                column_name = column_mapping.get("column_name")
            else:
                column_name = column_row[0] if column_row else None
            if column_name:
                column_names.add(str(column_name))
        columns = frozenset(column_names)
        if columns:
            geo_scope_cache_set(cache_key, columns)
            if is_verified_reader:
                reader_metadata_set(session, "ptg2_table_columns", safe_table_name, columns, ttl_seconds=60.0)
        return columns
    except ServiceUnavailable:
        raise
    except Exception as exc:
        logger.warning(
            "ptg2 optional read failed: operation=ptg2_table_columns error_type=%s",
            type(exc).__name__,
        )
        return frozenset()


async def _optional_ptg2_query(session, statement, parameters_by_name):
    """Roll back optional failures only to a savepoint, preserving read fences."""

    async with provider_read_savepoint(session):
        return await session.execute(statement, parameters_by_name)
