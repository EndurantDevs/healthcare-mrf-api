# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic provider-rate sorting, option lineage shaping, and merging."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

from api.ptg2_billing_associations import attach_billing_associations
from api.ptg2_rate_option_refs import (
    encode_rate_option_ref,
    validate_rate_option_ref_consistency,
)
from api.ptg2_response import (
    _coerce_json_payload,
    _normalize_price_payload,
    _optional_float,
    _price_response_fields,
    _price_row_key,
)
from api.ptg_serving.address.contact import _coerce_str_list_payload
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override

_PTG2_COST_ORDER_FIELDS = frozenset(
    {
        "total_allowed_amount",
        "total_drug_cost",
        "cost",
        "price",
        "rate",
        "negotiated_rate",
        "amount",
    }
)


def _ptg2_decimal_rate_sort_value(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        decimal_rate = value
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            decimal_rate = Decimal(text)
        except InvalidOperation, ValueError:
            return None
    return decimal_rate if decimal_rate.is_finite() else None


def _ptg2_provider_price_sort_value(item: dict[str, Any]) -> Decimal:
    rates: list[Decimal] = []
    for price in _coerce_json_payload(item.get("prices"), []):
        if not isinstance(price, dict):
            continue
        rate = _ptg2_decimal_rate_sort_value(price.get("negotiated_rate"))
        if rate is not None:
            rates.append(rate)
    for summary in _coerce_json_payload(item.get("price_summary"), []):
        if not isinstance(summary, dict):
            continue
        rate = _ptg2_decimal_rate_sort_value(summary.get("rate"))
        if rate is not None:
            rates.append(rate)
    return min(rates) if rates else Decimal("Infinity")


def _ptg2_provider_distance_sort_value(item: dict[str, Any]) -> float:
    value = _optional_float(item.get("distance_miles"))
    return value if value is not None else math.inf


def _ptg2_address_verification_sort_value(item: dict[str, Any]) -> int:
    verification = item.get("address_verification")
    if isinstance(verification, dict):
        if verification.get("network_bound_address") is True:
            return 0
        if verification.get("displayed_address_present") is True:
            return 1
    return 2


def _ptg2_cost_sort_key(
    provider_item: dict[str, Any],
    *,
    is_descending: bool,
) -> tuple[Any, ...]:
    """Order one provider by price with deterministic tie breakers."""

    price = _ptg2_provider_price_sort_value(provider_item)
    ordered_price = -price if is_descending and price.is_finite() else price
    raw_price_key = provider_item.get("_ptg_price_key")
    price_key = int(raw_price_key) if raw_price_key is not None else None
    ordered_price_key = (
        -price_key if is_descending and price_key is not None else price_key if price_key is not None else 2**32
    )
    return (
        ordered_price,
        ordered_price_key,
        _ptg2_provider_distance_sort_value(provider_item),
        str(provider_item.get("provider_name") or ""),
        int(provider_item.get("npi") or 2**63 - 1),
    )


def _ptg2_distance_sort_key(
    provider_item: dict[str, Any],
    *,
    is_descending: bool,
) -> tuple[Any, ...]:
    """Order one provider by distance with deterministic tie breakers."""

    distance = _ptg2_provider_distance_sort_value(provider_item)
    ordered_distance = -distance if is_descending and math.isfinite(distance) else distance
    return (
        ordered_distance,
        int(provider_item.get("npi") or 2**63 - 1),
        _ptg2_provider_price_sort_value(provider_item),
        str(provider_item.get("provider_name") or ""),
        _ptg2_provider_rate_group_key(provider_item) or (),
        str(provider_item.get("network") or provider_item.get("source_key") or ""),
        str(provider_item.get("snapshot_id") or ""),
        int(provider_item["_ptg_price_key"] if provider_item.get("_ptg_price_key") is not None else 2**32),
    )


def _sort_ptg2_manifest_provider_items(
    provider_items: list[dict[str, Any]],
    args: dict[str, Any],
    *,
    location_filter_requested: bool,
) -> list[dict[str, Any]]:
    """Sort provider items by rank or the query's deterministic order."""
    if provider_items and all(provider_item.get("_ptg_provider_rank") is not None for provider_item in provider_items):
        return sorted(
            provider_items,
            key=lambda provider_item: int(provider_item["_ptg_provider_rank"]),
        )
    requested_order = str(args.get("order_by") or "").strip().lower()
    order_by = requested_order or ("distance" if location_filter_requested else "")
    order = str(args.get("order") or "").strip().lower()
    is_descending = order == "desc"
    distance_order_fields = {"distance", "distance_miles"}
    if order_by in _PTG2_COST_ORDER_FIELDS:
        return sorted(
            provider_items,
            key=lambda provider_item: _ptg2_cost_sort_key(
                provider_item,
                is_descending=is_descending,
            ),
        )
    if order_by in distance_order_fields:
        return sorted(
            provider_items,
            key=lambda provider_item: _ptg2_distance_sort_key(
                provider_item,
                is_descending=is_descending,
            ),
        )
    return sorted(
        provider_items,
        key=lambda provider_item: (
            _ptg2_address_verification_sort_value(provider_item),
            _ptg2_provider_price_sort_value(provider_item),
            _ptg2_provider_distance_sort_value(provider_item),
            str(provider_item.get("provider_name") or ""),
            str(provider_item.get("npi") or ""),
        ),
    )


def _manifest_provider_source_fields(
    serving_data: Mapping[str, Any],
    args: Mapping[str, Any],
) -> dict[str, Any]:
    """Shape source identity fields for one provider procedure item."""

    source_artifact_key = serving_data.get("source_artifact_key")
    if source_artifact_key is None:
        source_artifact_key = serving_data.get("source_key")
    return {
        "source_key": serving_data.get("logical_source_key") or args.get("source_key"),
        "source_artifact_key": source_artifact_key,
        "source_type": serving_data.get("source_type"),
        "identity_kind": serving_data.get("identity_kind"),
        "identity_sha256": serving_data.get("identity_sha256"),
        "raw_container_sha256": serving_data.get("raw_container_sha256"),
        "logical_json_sha256": serving_data.get("logical_json_sha256"),
        "logical_hash_deferred": serving_data.get("logical_hash_deferred"),
        "source_trace_set_hash": serving_data.get("source_trace_set_hash"),
        "source_trace": serving_data.get("source_trace"),
    }


def _manifest_provider_procedure_fields(
    serving_data: Mapping[str, Any],
    procedure_detail: Mapping[str, Any],
    *,
    npi: int,
    is_exact_source_mode: bool,
) -> dict[str, Any]:
    """Shape procedure and provider-set identity fields."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    reported_code = serving_data.get("reported_code")
    source_name = serving_data.get("source_procedure_name")
    source_description = serving_data.get("source_procedure_description")
    provider_set_hash = manifest_id_fn(serving_data.get("provider_set_global_id_128"))
    return {
        "npi": npi,
        "plan_id": serving_data.get("plan_id"),
        "plan_market_type": serving_data.get("plan_market_type"),
        "provider_set_hash": provider_set_hash,
        "provider_count": serving_data.get("provider_count") or 0,
        "provider_set_count": 1 if provider_set_hash else 0,
        "procedure_code": reported_code,
        "procedure_name": (
            source_name if is_exact_source_mode else source_name or procedure_detail.get("procedure_name")
        ),
        "procedure_description": (
            source_description
            if is_exact_source_mode
            else source_description or procedure_detail.get("procedure_description")
        ),
        "catalog_procedure_name": procedure_detail.get("procedure_name"),
        "catalog_procedure_description": procedure_detail.get("procedure_description"),
        "billing_code": reported_code,
        "billing_code_type": serving_data.get("reported_code_system"),
        "price_set_hash": manifest_id_fn(serving_data.get("price_set_global_id_128")),
        "rate_pack_hash": manifest_id_fn(serving_data.get("serving_content_hash_128")),
    }


def _source_code_variant_group_key(
    provider_rate: Mapping[str, Any],
) -> tuple[Any, ...]:
    return (
        (
            provider_rate.get("billing_code_type_version") is not None,
            str(provider_rate.get("billing_code_type_version") or ""),
        ),
        (
            provider_rate.get("source_procedure_name") is not None,
            str(provider_rate.get("source_procedure_name") or ""),
        ),
        (
            provider_rate.get("source_procedure_description") is not None,
            str(provider_rate.get("source_procedure_description") or ""),
        ),
        tuple(sorted(_coerce_str_list_payload(provider_rate.get("network_names")))),
    )


def _ptg2_provider_rate_group_key(
    provider_rate: dict[str, Any],
) -> tuple[Any, ...] | None:
    """Return the identity used to merge equivalent provider rate rows."""

    npi = provider_rate.get("npi")
    if npi in (None, ""):
        return None
    address_by_field = _coerce_json_payload(provider_rate.get("address"), {})
    if not isinstance(address_by_field, dict):
        address_by_field = {}
    location_key = (
        provider_rate.get("location_hash")
        or address_by_field.get("address_key")
        or address_by_field.get("address_site_key")
        or address_by_field.get("premise_key")
    )
    if not location_key:
        location_key = "|".join(
            str(address_by_field.get(key) or provider_rate.get(key) or "").strip().upper()
            for key in ("first_line", "second_line", "city", "state", "zip5")
        )
    reported_system = (
        provider_rate.get("reported_code_system")
        or provider_rate.get("service_code_system")
        or provider_rate.get("billing_code_type")
        or ""
    )
    reported_code = (
        provider_rate.get("reported_code")
        or provider_rate.get("service_code")
        or provider_rate.get("billing_code")
        or ""
    )
    negotiation_arrangement = provider_rate.get("negotiation_arrangement") or ""
    return (
        str(npi),
        str(location_key),
        str(reported_system),
        str(reported_code),
        str(negotiation_arrangement),
        *_source_code_variant_group_key(provider_rate),
        str(provider_rate.get("source_artifact_key") if provider_rate.get("source_artifact_key") is not None else ""),
    )


def _payload_merge_key(
    item: Any,
    *,
    price_row_key_fn: Callable[[dict[str, Any]], str] | None = None,
) -> str:
    if not isinstance(item, dict):
        return str(item)
    resolver = price_row_key_fn if price_row_key_fn is not None else serving_override("_price_row_key", _price_row_key)
    return resolver(item)


def _append_unique_payload_value(
    values: list[Any],
    value: Any,
    seen_payload_keys: set[str],
    *,
    price_row_key_fn: Callable[[dict[str, Any]], str] | None = None,
) -> None:
    if value in (None, ""):
        return
    payload_key = _payload_merge_key(value, price_row_key_fn=price_row_key_fn)
    if payload_key in seen_payload_keys:
        return
    seen_payload_keys.add(payload_key)
    values.append(value)


def _merge_unique_payload_list(
    merged_record: dict[str, Any],
    field: str,
    incoming_value: Any,
    *,
    seen_payload_keys: set[str] | None = None,
    price_row_key_fn: Callable[[dict[str, Any]], str] | None = None,
) -> None:
    incoming_entries = _coerce_json_payload(incoming_value, [])
    if incoming_entries in (None, ""):
        return
    if not isinstance(incoming_entries, list):
        incoming_entries = [incoming_entries]
    target_values = merged_record.setdefault(field, [])
    if not isinstance(target_values, list):
        target_values = [target_values]
        merged_record[field] = target_values
    resolved_key_fn = (
        price_row_key_fn if price_row_key_fn is not None else serving_override("_price_row_key", _price_row_key)
    )
    if seen_payload_keys is None:
        seen_payload_keys = {_payload_merge_key(entry, price_row_key_fn=resolved_key_fn) for entry in target_values}
    for entry in incoming_entries:
        if entry in (None, ""):
            continue
        entry_key = _payload_merge_key(entry, price_row_key_fn=resolved_key_fn)
        if entry_key in seen_payload_keys:
            continue
        seen_payload_keys.add(entry_key)
        target_values.append(entry)


def _ensure_provider_rate_price_fields(item: dict[str, Any]) -> None:
    prices = item.get("prices")
    if isinstance(prices, list) and "price_summary" in item:
        item["tic_prices"] = list(item.get("tic_prices") or prices)
        return
    item.update(_price_response_fields(prices))


def _provider_rate_option(provider_rate: Mapping[str, Any]) -> dict[str, Any]:
    """Keep one price payload tied to the serving identities that produced it."""

    provider_set_ref = provider_rate.get("provider_set_hash")
    price_set_ref = provider_rate.get("price_set_hash")
    rate_pack_ref = provider_rate.get("rate_pack_hash")
    return {
        "rate_option_ref": encode_rate_option_ref(
            provider_set_ref=provider_set_ref if isinstance(provider_set_ref, str) else "",
            price_set_ref=price_set_ref if isinstance(price_set_ref, str) else "",
            rate_pack_ref=rate_pack_ref if isinstance(rate_pack_ref, str) else "",
        ),
        "provider_set_ref": provider_set_ref,
        "price_set_ref": price_set_ref,
        "rate_pack_ref": rate_pack_ref,
        "prices": list(provider_rate.get("prices") or []),
    }


def _refresh_provider_rate_counts(provider_rate: dict[str, Any]) -> None:
    """Derive aggregate counts from retained identities and atomic options."""

    provider_rate["rate_option_count"] = len(provider_rate.get("rate_options") or [])
    provider_rate["provider_set_count"] = len(provider_rate.get("provider_set_hashes") or [])
    provider_rate["price_set_count"] = len(provider_rate.get("price_set_hashes") or [])
    provider_rate["rate_pack_count"] = len(provider_rate.get("rate_pack_hashes") or [])


def _initialize_provider_rate_group(
    provider_rate: dict[str, Any],
    *,
    price_row_key_fn: Callable[[dict[str, Any]], str] | None = None,
) -> tuple[dict[str, Any], dict[str, set[str]]]:
    """Own mutable payload lists for the first row in one merge group."""

    resolved_key_fn = (
        price_row_key_fn if price_row_key_fn is not None else serving_override("_price_row_key", _price_row_key)
    )
    merged_rate_by_field = dict(provider_rate)
    _ensure_provider_rate_price_fields(merged_rate_by_field)
    owned_prices = list(merged_rate_by_field.get("prices") or [])
    merged_rate_by_field["prices"] = owned_prices
    merged_rate_by_field["tic_prices"] = owned_prices
    merged_rate_by_field["rate_options"] = [_provider_rate_option(merged_rate_by_field)]
    list_fields = (
        "price_set_hashes",
        "rate_pack_hashes",
        "provider_set_hashes",
        "source_trace",
    )
    for list_field in list_fields:
        merged_rate_by_field[list_field] = list(merged_rate_by_field.get(list_field) or [])
    seen_payload_keys_by_field = {
        list_field: {
            _payload_merge_key(payload_value, price_row_key_fn=resolved_key_fn)
            for payload_value in merged_rate_by_field[list_field]
        }
        for list_field in list_fields
    }
    for hash_field in (
        "price_set_hash",
        "rate_pack_hash",
        "provider_set_hash",
    ):
        hash_list_field = f"{hash_field}es"
        _append_unique_payload_value(
            merged_rate_by_field[hash_list_field],
            provider_rate.get(hash_field),
            seen_payload_keys_by_field[hash_list_field],
            price_row_key_fn=resolved_key_fn,
        )
    _refresh_provider_rate_counts(merged_rate_by_field)
    return merged_rate_by_field, seen_payload_keys_by_field


def _merge_provider_rate_group(
    merged_rate: dict[str, Any],
    provider_rate: dict[str, Any],
    seen_payload_keys_by_field: dict[str, set[str]],
    *,
    price_row_key_fn: Callable[[dict[str, Any]], str] | None = None,
) -> None:
    """Merge one equivalent rate row into an owned group payload."""

    resolved_key_fn = (
        price_row_key_fn if price_row_key_fn is not None else serving_override("_price_row_key", _price_row_key)
    )
    incoming_prices = provider_rate.get("prices")
    normalized_prices = (
        list(incoming_prices)
        if isinstance(incoming_prices, list) and "price_summary" in provider_rate
        else _normalize_price_payload(incoming_prices)
    )
    merged_rate["prices"].extend(normalized_prices)
    merged_rate["tic_prices"] = merged_rate["prices"]
    option_source_by_field = dict(provider_rate)
    option_source_by_field["prices"] = normalized_prices
    merged_rate["rate_options"].append(_provider_rate_option(option_source_by_field))
    existing_price_key = merged_rate.get("_ptg_price_key")
    incoming_price_key = provider_rate.get("_ptg_price_key")
    if incoming_price_key is not None and (
        existing_price_key is None or int(incoming_price_key) < int(existing_price_key)
    ):
        merged_rate["_ptg_price_key"] = int(incoming_price_key)
    for hash_field in (
        "price_set_hash",
        "rate_pack_hash",
        "provider_set_hash",
    ):
        hash_list_field = f"{hash_field}es"
        _append_unique_payload_value(
            merged_rate[hash_list_field],
            provider_rate.get(hash_field),
            seen_payload_keys_by_field[hash_list_field],
            price_row_key_fn=resolved_key_fn,
        )
    for list_field in (
        "price_set_hashes",
        "rate_pack_hashes",
        "provider_set_hashes",
        "source_trace",
    ):
        _merge_unique_payload_list(
            merged_rate,
            list_field,
            provider_rate.get(list_field),
            seen_payload_keys=seen_payload_keys_by_field[list_field],
            price_row_key_fn=resolved_key_fn,
        )
    _refresh_provider_rate_counts(merged_rate)


def _merge_ptg2_provider_rate_items(
    provider_rate_items: list[dict[str, Any]],
    *,
    billing_associations_by_set: Mapping[str, Iterable[Mapping[str, Any]]] | None = None,
) -> list[dict[str, Any]]:
    """Collapse duplicate provider/location rows while preserving every rate option."""
    price_row_key_fn = serving_override("_price_row_key", _price_row_key)
    merged_provider_rates: list[dict[str, Any]] = []
    provider_rate_by_group_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    seen_payload_keys_by_group: dict[
        tuple[Any, ...],
        dict[str, set[str]],
    ] = {}
    price_dirty_group_keys: set[tuple[Any, ...]] = set()
    for provider_rate in provider_rate_items:
        group_key = _ptg2_provider_rate_group_key(provider_rate)
        if group_key is None:
            merged_provider_rates.append(provider_rate)
            continue
        merged_provider_rate_by_field = provider_rate_by_group_key.get(group_key)
        if merged_provider_rate_by_field is None:
            (
                merged_provider_rate_by_field,
                seen_payload_keys_by_field,
            ) = _initialize_provider_rate_group(
                provider_rate,
                price_row_key_fn=price_row_key_fn,
            )
            provider_rate_by_group_key[group_key] = merged_provider_rate_by_field
            seen_payload_keys_by_group[group_key] = seen_payload_keys_by_field
            merged_provider_rates.append(merged_provider_rate_by_field)
            continue

        price_dirty_group_keys.add(group_key)
        _merge_provider_rate_group(
            merged_provider_rate_by_field,
            provider_rate,
            seen_payload_keys_by_group[group_key],
            price_row_key_fn=price_row_key_fn,
        )
    for group_key in price_dirty_group_keys:
        grouped_provider_rate = provider_rate_by_group_key[group_key]
        grouped_provider_rate.update(_price_response_fields(grouped_provider_rate.get("prices")))
    for provider_rate in merged_provider_rates:
        rate_options = provider_rate.get("rate_options")
        if rate_options is not None:
            validate_rate_option_ref_consistency(rate_options)
    return (
        attach_billing_associations(
            merged_provider_rates,
            billing_associations_by_set,
        )
        if billing_associations_by_set
        else merged_provider_rates
    )


def _merge_provider_rates_for_request(
    provider_rate_items: list[dict[str, Any]],
    billing_associations_by_set: Mapping[str, Iterable[Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    """Preserve the legacy merge call shape when no billing evidence exists."""

    merge_items_fn = serving_override("_merge_ptg2_provider_rate_items", _merge_ptg2_provider_rate_items)
    if not billing_associations_by_set:
        return merge_items_fn(provider_rate_items)
    return merge_items_fn(
        provider_rate_items,
        billing_associations_by_set=billing_associations_by_set,
    )
