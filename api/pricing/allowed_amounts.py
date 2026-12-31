# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Execution, routing, and payload formatting for strict-V3 allowed-amount searches."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any

import sanic.exceptions

from api.plan_pricing_projection import PlanPricingProjectionUnavailable
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    annotate_plan_release_response,
    binding_query_args,
    has_conflicting_release_selectors,
    resolve_plan_release_serving,
)
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_DETAIL_LIMIT,
    ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK,
    ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED,
    ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK,
    ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK,
    ALLOWED_AMOUNT_NETWORK_STATUS_MIXED,
    ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED,
    ALLOWED_AMOUNT_UNVERIFIED_LOCATION_FIELD_NAMES,
    DEFAULT_PTG2_SCHEMA,
    allowed_amount_address_table,
    allowed_amount_detail_rows_for_page,
    allowed_amount_page_sql,
    allowed_amount_query_params,
    allowed_amount_scope_from_args,
    current_allowed_amount_snapshots_for_plan,
    has_allowed_amount_address_filter,
    supports_allowed_amount_fallback,
)
from api.pricing.parsing import (
    RELEASE_SELECTION_UNSET,
    as_float,
    as_int,
    distance_bucket,
    has_ptg2_location_filter,
    ptg2_empty_result_state,
    release_selection_args_by_name,
    request_value_or_none,
    row_to_dict,
)
from api.ptg2_geo_policy import provider_address_geo_references


@dataclass(frozen=True)
class AllowedAmountSearchDeps:
    """Injected callbacks preserving module-level monkeypatch hooks for allowed-amount search."""

    ptg2_schema: str = DEFAULT_PTG2_SCHEMA
    resolve_plan_release_serving: Callable[..., Awaitable[Any]] = resolve_plan_release_serving
    resolve_route: Callable[..., Awaitable[Any]] | None = None
    scope_from_args: Callable[[Mapping[str, Any]], tuple[str, str, str, int | None] | None] = (
        allowed_amount_scope_from_args
    )
    supports_fallback: Callable[[Mapping[str, Any]], bool] = supports_allowed_amount_fallback
    snapshot_rows: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None
    page_rows: Callable[..., Awaitable[tuple[list[dict[str, Any]], dict[str, Any]] | None]] | None = None
    response_from_page: Callable[..., Awaitable[dict[str, Any] | None]] | None = None
    address_table: Callable[..., Awaitable[str | None]] | None = None
    query_params: Callable[..., dict[str, Any]] = allowed_amount_query_params
    page_sql: Callable[..., Any] | None = None


def normalize_string_sequence(value: Any) -> list[str]:
    """Normalize a scalar or sequence into trimmed non-empty strings."""

    if value is None:
        return []
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, (list, tuple, set)):
        values = list(value)
    else:
        values = [value]
    return [str(item).strip() for item in values if str(item or "").strip()]


def allowed_amount_rows_by_npi(
    payment_rows: Iterable[dict[str, Any]],
) -> dict[int, list[dict[str, Any]]]:
    """Group allowed-amount payment detail rows by positive integer NPI."""

    payment_rows_by_npi: dict[int, list[dict[str, Any]]] = {}
    for payment_by_field in payment_rows:
        provider_npi = as_int(payment_by_field.get("npi"))
        if provider_npi is None or provider_npi <= 0:
            continue
        payment_rows_by_npi.setdefault(provider_npi, []).append(payment_by_field)
    return payment_rows_by_npi


def allowed_amount_sources(serialized_sources: Any) -> list[dict[str, Any]]:
    """Decode and deterministically sort serialized allowed-amount source metadata."""

    if isinstance(serialized_sources, str):
        try:
            serialized_sources = json.loads(serialized_sources)
        except TypeError, ValueError:
            serialized_sources = []
    if not isinstance(serialized_sources, list):
        return []
    sources = [dict(source_by_field) for source_by_field in serialized_sources if isinstance(source_by_field, Mapping)]
    sources.sort(
        key=lambda source_by_field: (
            str(source_by_field.get("source_key") or ""),
            str(source_by_field.get("snapshot_id") or ""),
        )
    )
    return sources


def allowed_amount_response_filters(args: Mapping[str, Any]) -> dict[str, Any]:
    """Extract normalized request filter echo fields for allowed-amount responses."""

    return {
        "specialty": args.get("specialty") or None,
        "provider_sex_code": args.get("provider_sex_code") or None,
        "taxonomy_codes": (args.get("taxonomy_codes") or args.get("taxonomy_code") or None),
        "primary_only": args.get("primary_only") or None,
        "state": args.get("state") or None,
        "city": args.get("city") or None,
        "zip5": args.get("zip5") or None,
        "zip_radius_miles": (args.get("zip_radius_miles") if args.get("zip5") else None),
        "lat": request_value_or_none(args.get("lat")),
        "long": request_value_or_none(args.get("long")),
        "radius_miles": request_value_or_none(args.get("radius_miles")),
        "npi": args.get("npi") or None,
        "service_code": (args.get("service_code") or args.get("pos") or args.get("place_of_service") or None),
        "billing_code_modifier": (
            args.get("billing_code_modifier") or args.get("modifier") or args.get("modifiers") or None
        ),
    }


def allowed_release_query_scope(
    args: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Extract canonical release binding coordinates attached to resolved query args."""

    release_bindings = [
        dict(binding_by_field)
        for binding_by_field in (args.get("_plan_release_allowed_bindings") or [])
        if isinstance(binding_by_field, Mapping)
    ]
    release_plan_ids = sorted(
        {
            str(binding_by_field.get("plan_id") or "").strip()
            for binding_by_field in release_bindings
            if str(binding_by_field.get("plan_id") or "").strip()
        }
    )
    release_market_types = sorted(
        {
            str(binding_by_field.get("plan_market_type") or "").strip().lower()
            for binding_by_field in release_bindings
            if str(binding_by_field.get("plan_market_type") or "").strip()
        }
    )
    return release_bindings, release_plan_ids, release_market_types


def allowed_evidence_coordinates(
    evidence_sources: Iterable[Mapping[str, Any]],
) -> tuple[list[Any], list[Any]]:
    """Collect ordered source keys and snapshot IDs from allowed-amount sources."""

    source_keys = [
        source_by_field.get("source_key") for source_by_field in evidence_sources if source_by_field.get("source_key")
    ]
    snapshot_ids = [
        source_by_field.get("snapshot_id") for source_by_field in evidence_sources if source_by_field.get("snapshot_id")
    ]
    return source_keys, snapshot_ids


def allowed_amount_response_query(
    args: Mapping[str, Any],
    *,
    evidence_sources: list[dict[str, Any]],
    network_context: Mapping[str, str],
    plan_id: str,
    code: str,
    code_system: str,
) -> dict[str, Any]:
    """Build the response query contract for an allowed-evidence result."""

    release_bindings, release_plan_ids, release_market_types = allowed_release_query_scope(args)
    source_keys, snapshot_ids = allowed_evidence_coordinates(evidence_sources)
    query_by_field: dict[str, Any] = {
        "plan_id": (release_plan_ids[0] if len(release_plan_ids) == 1 else (None if release_bindings else plan_id)),
        "plan_ids": release_plan_ids or None,
        "plan_market_type": (
            release_market_types[0]
            if len(release_market_types) == 1
            else (None if release_bindings else args.get("plan_market_type") or args.get("market_type") or None)
        ),
        "plan_market_types": release_market_types or None,
        "bindings": release_bindings or None,
        "code": code,
        "code_system": code_system or None,
        "source": "ptg2_allowed_amounts",
        "status": "allowed_amounts_found",
        "source_keys": source_keys,
        "snapshot_ids": snapshot_ids,
        "source_key": source_keys[0] if len(source_keys) == 1 else None,
        "snapshot_id": snapshot_ids[0] if len(snapshot_ids) == 1 else None,
        "network_semantics": network_context["network_semantics"],
    }
    query_by_field.update(allowed_amount_response_filters(args))
    return query_by_field


def allowed_amount_response_sources(
    evidence_sources: list[dict[str, Any]],
    network_context: Mapping[str, str],
) -> list[dict[str, Any]]:
    """Annotate allowed-amount evidence sources with TiC provenance metadata."""

    return [
        {
            **source_by_field,
            "source_system": "transparency_in_coverage_allowed_amounts",
            "grain": "plan/code/tin/payment/provider_npi historical allowed amount",
            "network_status": network_context["network_status"],
        }
        for source_by_field in evidence_sources
    ]


def normalize_allowed_network_status(value: Any) -> str:
    """Normalize raw allowed-amount network status strings to canonical status constants."""

    normalized = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    if normalized in {
        ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK,
        "innetwork",
        "confirmed_in_network",
        "covered_in_network",
        "network",
    }:
        return ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
    if normalized in {
        ALLOWED_AMOUNT_NETWORK_STATUS_MIXED,
        "mixed",
        "mixed_network",
    }:
        return ALLOWED_AMOUNT_NETWORK_STATUS_MIXED
    return ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED


def allowed_amount_network_semantics(
    network_status: str,
    raw_semantics: Any = None,
) -> str:
    """Resolve canonical network semantics from explicit semantics or network status."""

    normalized_semantics = str(raw_semantics or "").strip().lower()
    if normalized_semantics in {
        ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK,
        ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK,
        ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED,
    }:
        return normalized_semantics
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK:
        return ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_MIXED:
        return ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED
    return ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK


def allowed_amount_network_context(
    payment_rows: Iterable[Mapping[str, Any]],
) -> dict[str, str]:
    """Aggregate combined network status and semantics across payment evidence rows."""

    materialized_rows = list(payment_rows)
    statuses = {
        normalize_allowed_network_status(payment_by_field.get("network_status"))
        for payment_by_field in materialized_rows
    }
    if statuses == {ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK}:
        status = ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
    elif (
        ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK in statuses and len(statuses) > 1
    ) or ALLOWED_AMOUNT_NETWORK_STATUS_MIXED in statuses:
        status = ALLOWED_AMOUNT_NETWORK_STATUS_MIXED
    else:
        status = ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED
    semantics_values = {
        allowed_amount_network_semantics(
            normalize_allowed_network_status(payment_by_field.get("network_status")),
            payment_by_field.get("network_semantics"),
        )
        for payment_by_field in materialized_rows
    }
    if semantics_values == {ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK}:
        semantics = ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK
    elif len(semantics_values) > 1 or ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED in semantics_values:
        semantics = ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED
    else:
        semantics = allowed_amount_network_semantics(status)
    return {
        "network_status": status,
        "network_semantics": semantics,
    }


def allowed_amount_network_from_summary(summary_by_field: Mapping[str, Any]) -> dict[str, str]:
    """Compute overall allowed-amount network context from a page summary row."""

    return allowed_amount_network_context(
        [
            {
                "network_status": network_status,
                "network_semantics": network_semantics,
            }
            for network_status in (summary_by_field.get("result_network_statuses") or [])
            for network_semantics in (summary_by_field.get("result_network_semantics_values") or [None])
        ]
    )


def allowed_amount_warning(network_context: Mapping[str, str]) -> dict[str, str]:
    """Build the API warning explaining that allowed amounts are historical payments."""

    status = network_context.get("network_status")
    if status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK:
        return {
            "code": "allowed_amounts_not_negotiated_rates",
            "message": (
                "Allowed amounts are historical payment evidence. The source "
                "marks the evidence in-network, but it is not a negotiated rate."
            ),
        }
    if status == ALLOWED_AMOUNT_NETWORK_STATUS_MIXED:
        return {
            "code": "allowed_amounts_mixed_network_status",
            "message": (
                "Allowed amounts include mixed or partially confirmed network "
                "status. They are historical payment evidence, not negotiated "
                "rates."
            ),
        }
    return {
        "code": "allowed_amounts_not_in_network_rates",
        "message": (
            "Allowed amounts are historical out-of-network or "
            "not-confirmed-in-network payment evidence, not negotiated rates."
        ),
    }


def allowed_amount_price_disclaimer(network_status: str) -> str:
    """Return the per-price disclaimer string for an allowed-amount entry."""

    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK:
        return "Historical in-network allowed amount; not a contracted negotiated rate."
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_MIXED:
        return "Historical allowed amount with mixed network status; not a contracted negotiated rate."
    return "Historical out-of-network or not-confirmed-in-network allowed amount; not a negotiated rate."


def strip_unverified_location_fields(
    payload: Any,
    *,
    parent_field_name: str = "",
) -> None:
    """Recursively remove inferred location data and its verification metadata."""

    if isinstance(payload, dict):
        for field_name in ALLOWED_AMOUNT_UNVERIFIED_LOCATION_FIELD_NAMES:
            payload.pop(field_name, None)
        if parent_field_name == "confidence":
            payload.pop("location", None)
        for field_name, nested_payload in list(payload.items()):
            strip_unverified_location_fields(
                nested_payload,
                parent_field_name=field_name,
            )
        return
    if isinstance(payload, list):
        for nested_payload in payload:
            strip_unverified_location_fields(
                nested_payload,
                parent_field_name=parent_field_name,
            )


def allowed_amount_provider_address(provider_by_field: Mapping[str, Any]) -> dict[str, Any]:
    """Decode the optional provider address JSON payload for an allowed-amount row."""

    address_by_field = provider_by_field.get("address_payload")
    if isinstance(address_by_field, str):
        try:
            address_by_field = json.loads(address_by_field)
        except TypeError, ValueError:
            return {}
    return address_by_field if isinstance(address_by_field, dict) else {}


def allowed_amount_provider_identity(
    *,
    npi: int,
    provider_by_field: Mapping[str, Any],
    network_status: str,
    network_semantics: str,
) -> dict[str, Any]:
    """Build identity, provenance, and network-binding fields for a provider item."""

    source_keys = normalize_string_sequence(provider_by_field.get("source_keys"))
    snapshot_ids = normalize_string_sequence(provider_by_field.get("snapshot_ids"))
    import_run_ids = normalize_string_sequence(provider_by_field.get("import_run_ids"))
    source_file_import_ids = [
        import_run_id.removeprefix("ptg2:") for import_run_id in import_run_ids if import_run_id.removeprefix("ptg2:")
    ]
    distance_miles = as_float(provider_by_field.get("distance_miles"))
    return {
        "npi": npi,
        "provider_ordinal": npi,
        "provider_name": (provider_by_field.get("provider_name") or "TiC provider"),
        "provider_sex_code": provider_by_field.get("provider_sex_code"),
        "state": provider_by_field.get("state"),
        "city": provider_by_field.get("city"),
        "zip5": provider_by_field.get("zip5"),
        "address": allowed_amount_provider_address(provider_by_field),
        "taxonomy_codes": provider_by_field.get("taxonomy_codes") or [],
        "specialties": provider_by_field.get("specialties") or [],
        "primary_specialty": provider_by_field.get("primary_specialty"),
        "classifications": provider_by_field.get("classifications") or [],
        "specialization": provider_by_field.get("primary_specialization"),
        "source_keys": source_keys,
        "snapshot_ids": snapshot_ids,
        "source_file_import_ids": source_file_import_ids,
        "source_key": source_keys[0] if len(source_keys) == 1 else None,
        "snapshot_id": snapshot_ids[0] if len(snapshot_ids) == 1 else None,
        "source_file_import_id": (source_file_import_ids[0] if len(source_file_import_ids) == 1 else None),
        "distance_miles": distance_miles,
        "distance_bucket": distance_bucket(distance_miles),
        "network_status": network_status,
        "network_semantics": network_semantics,
        "network_bound_address": False,
        "requires_location_confirmation": True,
        "address_network_binding": "not_applicable_allowed_amounts",
    }


def allowed_amount_code_fields(
    *,
    code: str,
    code_system: str,
    price_entries: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build procedure-code alias fields and payment entries for a provider item."""

    return {
        "procedure_code": code,
        "hp_procedure_code": code,
        "service_code": code,
        "service_code_system": code_system or None,
        "reported_code": code,
        "reported_code_system": code_system or None,
        "billing_code": code,
        "billing_code_type": code_system or None,
        "prices": price_entries,
        "allowed_amount_prices": price_entries,
    }


def allowed_amount_summary_fields(
    *,
    provider_by_field: Mapping[str, Any],
    network_status: str,
) -> dict[str, Any]:
    """Build aggregated min/max/avg allowed-amount summary and confidence fields."""

    allowed_amount_min = as_float(provider_by_field.get("allowed_amount_min"))
    allowed_amount_max = as_float(provider_by_field.get("allowed_amount_max"))
    average_allowed_amount = as_float(provider_by_field.get("allowed_amount_avg"))
    billed_charge_min = as_float(provider_by_field.get("billed_charge_min"))
    billed_charge_max = as_float(provider_by_field.get("billed_charge_max"))
    evidence_count = as_int(provider_by_field.get("evidence_count")) or 0
    return {
        "allowed_amount_min": allowed_amount_min,
        "allowed_amount_max": allowed_amount_max,
        "allowed_amount_avg": average_allowed_amount,
        "billed_charge_min": billed_charge_min,
        "billed_charge_max": billed_charge_max,
        "evidence_count": evidence_count,
        "price_summary": [
            {
                "source": "allowed_amounts",
                "price_type": "historical_allowed_amount",
                "network_status": network_status,
                "min": allowed_amount_min,
                "max": allowed_amount_max,
                "avg": average_allowed_amount,
                "evidence_count": evidence_count,
            }
        ],
        "confidence": {
            "network": (
                "allowed_amounts_in_network"
                if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
                else "allowed_amounts_not_confirmed_in_network"
            ),
            "location": "provider_identity_inferred_location",
        },
    }


def allowed_amount_price_payload(evidence_row: Mapping[str, Any]) -> dict[str, Any]:
    """Format one allowed-amount payment evidence row into an API price entry."""

    network_status = normalize_allowed_network_status(evidence_row.get("network_status"))
    return {
        "source": "allowed_amounts",
        "price_type": "historical_allowed_amount",
        "network_status": network_status,
        "network_semantics": allowed_amount_network_semantics(
            network_status,
            evidence_row.get("network_semantics"),
        ),
        "allowed_amount": as_float(evidence_row.get("allowed_amount")),
        "billed_charge": as_float(evidence_row.get("billed_charge")),
        "tin_type": evidence_row.get("tin_type"),
        "tin_value": evidence_row.get("tin_value"),
        "service_code": normalize_string_sequence(evidence_row.get("service_code")),
        "billing_class": evidence_row.get("billing_class"),
        "setting": evidence_row.get("setting"),
        "billing_code_modifier": normalize_string_sequence(evidence_row.get("billing_code_modifier")),
        "match_basis": "npi",
        "confidence": "medium",
        "disclaimer": allowed_amount_price_disclaimer(network_status),
    }


def allowed_amount_provider_item(
    *,
    npi: int,
    payment_rows: list[dict[str, Any]],
    provider_by_field: dict[str, Any],
    code: str,
    code_system: str,
) -> dict[str, Any]:
    """Assemble one allowed-amount provider response item with unverified locations stripped."""

    network_statuses = normalize_string_sequence(provider_by_field.get("network_statuses"))
    network_semantics_values = normalize_string_sequence(provider_by_field.get("network_semantics_values"))
    network_context_by_field = allowed_amount_network_context(
        [
            {
                "network_status": network_status,
                "network_semantics": network_semantics,
            }
            for network_status in network_statuses
            for network_semantics in (network_semantics_values or [None])
        ]
        or payment_rows
    )
    network_status = network_context_by_field["network_status"]
    network_semantics = network_context_by_field["network_semantics"]
    price_entries = [
        allowed_amount_price_payload(evidence_row) for evidence_row in payment_rows[:ALLOWED_AMOUNT_DETAIL_LIMIT]
    ]
    provider_item_by_field = allowed_amount_provider_identity(
        npi=npi,
        provider_by_field=provider_by_field,
        network_status=network_status,
        network_semantics=network_semantics,
    )
    provider_item_by_field.update(
        allowed_amount_code_fields(
            code=code,
            code_system=code_system,
            price_entries=price_entries,
        )
    )
    provider_item_by_field.update(
        allowed_amount_summary_fields(
            provider_by_field=provider_by_field,
            network_status=network_status,
        )
    )
    strip_unverified_location_fields(provider_item_by_field)
    return provider_item_by_field


def build_allowed_amount_provider_list(
    provider_rows: list[dict[str, Any]],
    detail_rows: list[dict[str, Any]],
    *,
    code: str,
    code_system: str,
) -> list[dict[str, Any]]:
    """Convert page summary rows and detail rows into API provider items."""

    detail_rows_by_npi = allowed_amount_rows_by_npi(detail_rows)
    return [
        allowed_amount_provider_item(
            npi=int(provider_by_field["npi"]),
            payment_rows=detail_rows_by_npi.get(int(provider_by_field["npi"]), []),
            provider_by_field=provider_by_field,
            code=code,
            code_system=code_system,
        )
        for provider_by_field in provider_rows
    ]


def empty_allowed_amount_pagination(pagination: Any) -> dict[str, Any]:
    """Build an empty exact pagination block for allowed-amount responses."""

    return {
        "total": 0,
        "limit": max(int(getattr(pagination, "limit", 25) or 25), 1),
        "offset": max(int(getattr(pagination, "offset", 0) or 0), 0),
        "page": max(int(getattr(pagination, "page", 1) or 1), 1),
        "has_more": False,
        "total_is_exact": True,
    }


def allowed_amount_search_response(
    args: Mapping[str, Any],
    pagination: Any,
    *,
    total: int,
    provider_items: list[dict[str, Any]],
    evidence_sources: list[dict[str, Any]],
    network_context: Mapping[str, str],
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any]:
    """Build the full allowed-amount search response payload."""

    plan_id, code, code_system, _npi_filter = search_scope
    offset = max(int(getattr(pagination, "offset", 0) or 0), 0)
    limit = max(int(getattr(pagination, "limit", 25) or 25), 1)
    resolved_snapshot_ids = sorted(
        {
            str(source_by_field.get("snapshot_id"))
            for source_by_field in evidence_sources
            if source_by_field.get("snapshot_id")
        }
    )
    return {
        "result_state": "allowed_amounts_found",
        "pricing_scope": "plan_scoped_allowed_amounts",
        "resolved": True,
        "resolved_snapshot_id": (resolved_snapshot_ids[0] if len(resolved_snapshot_ids) == 1 else None),
        "resolved_snapshot_ids": resolved_snapshot_ids,
        "items": provider_items,
        "pagination": {
            "total": total,
            "limit": limit,
            "offset": offset,
            "page": (offset // limit) + 1,
            "has_more": offset + len(provider_items) < total,
            "total_is_exact": True,
        },
        "query": allowed_amount_response_query(
            args,
            evidence_sources=evidence_sources,
            network_context=network_context,
            plan_id=plan_id,
            code=code,
            code_system=code_system,
        ),
        "sources": allowed_amount_response_sources(
            evidence_sources,
            network_context,
        ),
        "warnings": [allowed_amount_warning(network_context)],
    }


def allowed_amount_no_match_response(
    args: Mapping[str, Any],
    pagination: Any,
    selection: PlanReleaseServingSelection,
    *,
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any]:
    """Return a resolved empty result for an exact canonical release."""

    from api.provider_allowed_amount_policy import allowed_contributors

    plan_id, code, code_system, _npi_filter = search_scope
    binding_sources = [
        {
            "source_key": binding.source_key,
            "snapshot_id": binding.snapshot_id,
            "plan_id": binding.plan_id,
            "plan_market_type": binding.plan_market_type,
            "role": binding.role,
        }
        for binding in allowed_contributors(selection, args)
    ]
    network_context_by_field = allowed_amount_network_context(())
    query_by_field = allowed_amount_response_query(
        args,
        evidence_sources=binding_sources,
        network_context=network_context_by_field,
        plan_id=plan_id,
        code=code,
        code_system=code_system,
    )
    query_by_field["status"] = "no_match"
    response_by_field: dict[str, Any] = {
        "result_state": ptg2_empty_result_state(
            "no_match",
            has_location_filter=has_ptg2_location_filter(args),
        ),
        "pricing_scope": "plan_scoped_allowed_amounts",
        "resolved": True,
        "items": [],
        "pagination": empty_allowed_amount_pagination(pagination),
        "query": query_by_field,
        "sources": allowed_amount_response_sources(
            binding_sources,
            network_context_by_field,
        ),
        "warnings": [],
    }
    return annotate_plan_release_response(response_by_field, selection) or response_by_field


async def allowed_amount_page_rows(
    session: Any,
    args: Mapping[str, Any],
    pagination: Any,
    *,
    search_scope: tuple[str, str, str, int | None],
    current_snapshots: list[dict[str, Any]],
    deps: AllowedAmountSearchDeps | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]] | None:
    """Execute the allowed-amount provider page SQL under the active address policy."""

    from api.provider_allowed_amount_policy import allowed_office_inputs, allowed_policy_parameters

    active_deps = deps or AllowedAmountSearchDeps()
    plan_id, code, code_system, npi_filter = search_scope
    try:
        office_inputs = await allowed_office_inputs(session)
    except PlanPricingProjectionUnavailable as error:
        raise sanic.exceptions.ServiceUnavailable("Managed allowed offices are unavailable.") from error
    async with (
        provider_address_geo_references(session, schema_name=active_deps.ptg2_schema, request_args=args)
        if office_inputs is None
        else nullcontext()
    ):
        address_table_fn = active_deps.address_table or allowed_amount_address_table
        address_table = await address_table_fn(session, args)
        if has_allowed_amount_address_filter(args) and not address_table:
            return None
        query_parameter_map = active_deps.query_params(
            args,
            pagination,
            plan_id=plan_id,
            code=code,
            code_system=code_system,
            npi=npi_filter,
            current_snapshots=current_snapshots,
        )
        query_parameter_map = allowed_policy_parameters(query_parameter_map)
        page_sql_fn = active_deps.page_sql or allowed_amount_page_sql
        page_query = page_sql_fn(
            args,
            address_table=address_table,
            parameter_map=query_parameter_map,
            office_inputs=office_inputs,
        )
        page_result = await session.execute(page_query, query_parameter_map)
        return (
            [row_to_dict(page_by_field) for page_by_field in page_result],
            query_parameter_map,
        )


async def allowed_amount_response_from_page(
    session: Any,
    args: Mapping[str, Any],
    pagination: Any,
    *,
    search_scope: tuple[str, str, str, int | None],
    page_rows: list[dict[str, Any]],
    query_parameter_map: Mapping[str, Any],
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> dict[str, Any] | None:
    """Hydrate allowed-amount payment details for a page of matched providers."""

    _plan_id, code, code_system, _npi_filter = search_scope
    if not page_rows:
        return None
    summary_by_field = page_rows[0]
    total = as_int(summary_by_field.get("total")) or 0
    if total <= 0:
        return None
    provider_rows = [
        provider_by_field for provider_by_field in page_rows if (as_int(provider_by_field.get("npi")) or 0) > 0
    ]
    detail_rows = await allowed_amount_detail_rows_for_page(
        session,
        query_parameter_map,
        provider_rows,
        ptg2_schema=ptg2_schema,
    )
    provider_items = build_allowed_amount_provider_list(
        provider_rows,
        detail_rows,
        code=code,
        code_system=code_system,
    )
    network_context_by_field = allowed_amount_network_from_summary(summary_by_field)
    evidence_sources = allowed_amount_sources(summary_by_field.get("source_rows_json"))
    return allowed_amount_search_response(
        args,
        pagination,
        total=total,
        provider_items=provider_items,
        evidence_sources=evidence_sources,
        network_context=network_context_by_field,
        search_scope=search_scope,
    )


async def resolve_allowed_amount_route(
    session: Any,
    args: Mapping[str, Any],
    *,
    release_selection: PlanReleaseServingSelection | None | object = RELEASE_SELECTION_UNSET,
    deps: AllowedAmountSearchDeps | None = None,
) -> tuple[Mapping[str, Any], PlanReleaseServingSelection | None] | None:
    """Resolve canonical release bindings or open-plan routing for allowed-amount search."""

    from api import provider_allowed_amount_policy as allowed

    active_deps = deps or AllowedAmountSearchDeps()
    is_managed = allowed.current_network_address_scope() is not None
    requested_release_id = str(args.get("plan_release_id") or "").strip()
    is_release_selection_supplied = release_selection is not RELEASE_SELECTION_UNSET
    if is_release_selection_supplied and (
        not isinstance(release_selection, PlanReleaseServingSelection)
        or not requested_release_id
        or release_selection.plan_release_id != requested_release_id
    ):
        return allowed.unavailable_route()
    if not requested_release_id:
        if is_managed:
            raise sanic.exceptions.ServiceUnavailable("Managed allowed release is unavailable.")
        return args, None
    if has_conflicting_release_selectors(args):
        return None
    if not is_release_selection_supplied:
        release_selection = await active_deps.resolve_plan_release_serving(
            session,
            requested_release_id,
            **({"projection_only": True} if is_managed else {}),
        )
    if release_selection is None or not isinstance(release_selection, PlanReleaseServingSelection):
        return allowed.unavailable_route()
    original_bindings = release_selection.allowed_amount_bindings
    try:
        allowed_bindings = await allowed.admitted_allowed_amount_bindings(session, release_selection)
    except PlanPricingProjectionUnavailable as error:
        raise sanic.exceptions.ServiceUnavailable("Managed allowed sources are unavailable.") from error
    if not original_bindings:
        return None
    resolved_args_by_name = binding_query_args(args, allowed_bindings[0] if allowed_bindings else original_bindings[0])
    if is_managed:
        resolved_args_by_name["_managed_allowed_bindings"] = allowed_bindings
    resolved_args_by_name["_plan_release_allowed_bindings"] = [
        {
            "source_key": binding.source_key,
            "snapshot_id": binding.snapshot_id,
            "plan_id": binding.plan_id,
            "plan_market_type": binding.plan_market_type,
        }
        for binding in allowed_bindings
    ]
    return resolved_args_by_name, release_selection


async def allowed_amount_snapshot_rows(
    session: Any,
    resolved_args: Mapping[str, Any],
    plan_id: str,
    release_selection: PlanReleaseServingSelection | None,
    *,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
    current_snapshots_fn: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None,
) -> list[dict[str, Any]]:
    """Return allowed-amount snapshot bindings for a pinned release or current plan."""

    from api.provider_allowed_amount_policy import allowed_contributors

    if release_selection is not None:
        return [
            {
                "source_key": binding.source_key,
                "snapshot_id": binding.snapshot_id,
                "plan_id": binding.plan_id,
                "plan_market_type": binding.plan_market_type,
            }
            for binding in allowed_contributors(release_selection, resolved_args)
        ]
    if current_snapshots_fn is not None:
        return await current_snapshots_fn(session, resolved_args, plan_id=plan_id)
    return await current_allowed_amount_snapshots_for_plan(
        session,
        resolved_args,
        plan_id=plan_id,
        ptg2_schema=ptg2_schema,
    )


def allowed_amount_release_response(
    response_payload: dict[str, Any] | None,
    resolved_args: Mapping[str, Any],
    pagination: Any,
    release_selection: PlanReleaseServingSelection | None,
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any] | None:
    """Annotate a canonical allowed result or preserve an ordinary response."""

    if release_selection is None:
        return response_payload
    if response_payload is None:
        return allowed_amount_no_match_response(
            resolved_args,
            pagination,
            release_selection,
            search_scope=search_scope,
        )
    return annotate_plan_release_response(response_payload, release_selection)


def _empty_snapshot_allowed_response(
    resolved_args: Mapping[str, Any],
    pagination: Any,
    release_selection: PlanReleaseServingSelection | None,
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any] | None:
    from api.provider_allowed_amount_policy import current_network_address_scope

    if current_network_address_scope() is not None and release_selection is not None:
        return allowed_amount_release_response(None, resolved_args, pagination, release_selection, search_scope)
    return None


async def search_ptg_allowed_amount_evidence(
    session: Any,
    args: Mapping[str, Any],
    pagination: Any,
    *,
    release_selection: PlanReleaseServingSelection | None | object = RELEASE_SELECTION_UNSET,
    deps: AllowedAmountSearchDeps | None = None,
) -> dict[str, Any] | None:
    """Search current or canonically pinned strict-V3 allowed evidence."""

    active_deps = deps or AllowedAmountSearchDeps()
    resolve_route_fn = active_deps.resolve_route or resolve_allowed_amount_route
    resolved_route = await resolve_route_fn(session, args, **release_selection_args_by_name(release_selection))
    if resolved_route is None:
        return None
    resolved_args, release_selection = resolved_route
    search_scope = active_deps.scope_from_args(resolved_args)
    if search_scope is None or not active_deps.supports_fallback(resolved_args):
        return None
    snapshot_rows_fn = active_deps.snapshot_rows or allowed_amount_snapshot_rows
    current_snapshots = await snapshot_rows_fn(session, resolved_args, search_scope[0], release_selection)
    if not current_snapshots:
        return _empty_snapshot_allowed_response(resolved_args, pagination, release_selection, search_scope)
    page_rows_fn = active_deps.page_rows or allowed_amount_page_rows
    page_search = await page_rows_fn(
        session, resolved_args, pagination, search_scope=search_scope, current_snapshots=current_snapshots
    )
    if page_search is None:
        return None
    page_rows, query_parameter_map = page_search
    response_from_page_fn = active_deps.response_from_page or allowed_amount_response_from_page
    response_payload = await response_from_page_fn(
        session,
        resolved_args,
        pagination,
        search_scope=search_scope,
        page_rows=page_rows,
        query_parameter_map=query_parameter_map,
    )
    return allowed_amount_release_response(response_payload, resolved_args, pagination, release_selection, search_scope)
