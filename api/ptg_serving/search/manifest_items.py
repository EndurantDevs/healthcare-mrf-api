# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Manifest search request planning, item materialization, and response shaping."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from api.address_source_filter import parse_min_address_sources
from api.code_systems import canonical_catalog_code
from api.pricing_address_source_filter import normalize_address_source_order
from api.provider_specialty_filters import resolve_provider_specialty_filter
from api.ptg2_candidate_audit import candidate_audit_access_from_args
from api.ptg2_code_filters import _normalize_code_system, _normalize_npi
from api.ptg2_response import _catalog_key, _is_request_flag_enabled
from api.ptg2_serving_utils import has_location_filter as _has_location_filter
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.contact import (
    _apply_address_display_policy,
    _promote_address_provenance_fields,
    _request_value_or_none,
)
from api.ptg_serving.address.corroboration import (
    _ptg2_manifest_id,
    _shape_ptg2_manifest_response,
)
from api.ptg_serving.address.evidence import (
    _add_location_phone_fields,
    _address_verification_payload,
)
from api.ptg_serving.address.models import (
    _UNSUPPORTED_PTG2_PROVIDER_FILTER_FIELDS,
    PTG2_MODE_EXACT_SOURCE,
    PTG2ProviderFilterScopeError,
    PTG2ProviderFilterUnsupportedError,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.cache import (
    _provider_expansion_key,
    _ProviderExpansionKey,
    _ProviderExpansionSelection,
    _RankedProviderExpansionMaterialization,
    _request_local_provider_fields,
)
from api.ptg_serving.expansion.provider_rows import (
    _candidate_audit_provider_rows_by_set,
    _exact_npi_provider_rows_by_set,
)
from api.ptg_serving.graph_location.matches import _provider_rows_for_sets
from api.ptg_serving.graph_location.scope import (
    _ExplicitNpiGraphScope,
    _uses_local_distance_rate_scope,
)
from api.ptg_serving.hydration.enrichment import (
    _is_ptg2_provider_filter_requested,
    _ptg2_manifest_location_match_limit,
    _ptg2_manifest_rate_candidate_limit,
    _ptg2_manifest_serving_row_limit,
    _uses_geo_rate_prefix_selection,
)
from api.ptg_serving.hydration.rate_merging import (
    _PTG2_COST_ORDER_FIELDS,
    _merge_provider_rates_for_request,
    _sort_ptg2_manifest_provider_items,
)
from api.ptg_serving.manifests.forward_pages import _exact_source_rate_fields
from api.ptg_serving.search.manifest_response import (
    _hide_source_artifact_key_unless_requested,
    _item_source_provenance,
    _logical_source_key,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_PRICE_FILTER_ARGS = (
    "pos",
    "place_of_service",
    "service_code",
    "modifier",
    "modifiers",
    "billing_code_modifier",
    "rate",
    "negotiated_rate",
)


@dataclass(frozen=True, slots=True)
class _ManifestSearchPlan:
    snapshot_id: str
    args: dict[str, Any]
    pagination: Any
    mode_value: str
    requested_plan: str
    requested_system: str | None
    include_providers: bool
    candidate_audit_npi: int | None
    requested_npi: int | None
    has_geographic_filter: bool
    is_provider_filter_requested: bool
    explicit_provider_filter_requested: bool
    direct_npi_filter_requested: bool
    location_filter_requested: bool
    price_filter_requested: bool
    location_requires_exhaustive: bool
    deferred_location_selection: bool
    use_geo_rate_prefix_selection: bool
    strict_cost_provider_expansion: bool
    rate_candidate_limit: int
    serving_row_limit: int | None


@dataclass(frozen=True, slots=True)
class _ManifestItemContext:
    serving_tables: PTG2ServingTables
    plan: _ManifestSearchPlan
    source_provenance_by_key: Mapping[int, Mapping[str, Any]]
    price_fields_by_price_set: Mapping[str, dict[str, Any]]
    providers_by_set: Mapping[str, list[dict[str, Any]]]
    procedure_details: Mapping[tuple[str, str], Mapping[str, Any]]
    exact_provider_materialization: _RankedProviderExpansionMaterialization | None


@dataclass(frozen=True, slots=True)
class _ManifestFilterFlags:
    include_providers: bool
    candidate_audit_npi: int | None
    requested_npi: int | None
    has_geographic_filter: bool
    is_provider_filter_requested: bool
    explicit_provider_filter_requested: bool
    minimum_sources: int
    direct_npi_filter_requested: bool
    location_filter_requested: bool
    price_filter_requested: bool


@dataclass(frozen=True, slots=True)
class _ManifestResponseBounds:
    total_from_code_rows: int | None
    is_location_selection_exhausted: bool
    is_serving_row_selection_exhausted: bool
    exact_provider_selection: _ProviderExpansionSelection | None


def _parse_manifest_filter_flags(raw_args: dict[str, Any]) -> _ManifestFilterFlags:
    include_providers = _is_request_flag_enabled(raw_args.get("include_providers"), default=True)
    normalize_npi_fn = serving_override("_normalize_npi", _normalize_npi)
    candidate_audit_npi = (
        normalize_npi_fn(raw_args.get("npi")) if candidate_audit_access_from_args(raw_args) is not None else None
    )
    requested_npi = normalize_npi_fn(raw_args.get("npi"))
    has_geographic_filter = _has_location_filter(raw_args, include_npi=False)
    is_provider_filter_requested = serving_override(
        "_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested
    )(raw_args)
    explicit_provider_filter_requested = bool(
        raw_args.get("provider_sex_code") not in (None, "", "null")
        or raw_args.get("taxonomy_code") not in (None, "", "null")
        or serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)(raw_args).active
    )
    minimum_sources = parse_min_address_sources(raw_args)
    direct_npi_filter_requested = bool(
        requested_npi is not None
        and not has_geographic_filter
        and not is_provider_filter_requested
        and not minimum_sources
    )
    location_filter_requested = bool(
        has_geographic_filter or minimum_sources or (requested_npi is not None and not direct_npi_filter_requested)
    )
    price_filter_requested = any(raw_args.get(filter_field) for filter_field in _PRICE_FILTER_ARGS)
    return _ManifestFilterFlags(
        include_providers=include_providers,
        candidate_audit_npi=candidate_audit_npi,
        requested_npi=requested_npi,
        has_geographic_filter=has_geographic_filter,
        is_provider_filter_requested=is_provider_filter_requested,
        explicit_provider_filter_requested=explicit_provider_filter_requested,
        minimum_sources=minimum_sources,
        direct_npi_filter_requested=direct_npi_filter_requested,
        location_filter_requested=location_filter_requested,
        price_filter_requested=price_filter_requested,
    )


def _is_strict_cost_provider_expansion_enabled(
    serving_tables: PTG2ServingTables,
    flags: _ManifestFilterFlags,
    effective_provider_order: str,
) -> bool:
    if (
        not flags.include_providers
        or flags.direct_npi_filter_requested
        or flags.price_filter_requested
        or effective_provider_order not in _PTG2_COST_ORDER_FIELDS
    ):
        return False
    if not flags.location_filter_requested:
        return True
    if not bool(getattr(serving_tables, "uses_v4_graph", False)):
        return False
    candidates = serving_tables.provider_graph_v4_inferred_taxonomy_candidates
    if flags.minimum_sources and not flags.has_geographic_filter and candidates is not None:
        return True
    return flags.requested_npi is None and isinstance(candidates, Mapping)


def _manifest_query_metadata(plan: _ManifestSearchPlan, *, include_no_match_status: bool) -> dict[str, Any]:
    args = plan.args
    query_metadata: dict[str, Any] = {
        "plan_id": args.get("plan_id"),
        "plan_external_id": args.get("plan_external_id"),
        "plan_market_type": args.get("plan_market_type") or args.get("market_type") or None,
        "source_key": args.get("source_key") or None,
        "snapshot_id": plan.snapshot_id,
        "mode": plan.mode_value,
        "code": args.get("code") or None,
        "code_system": args.get("code_system") or None,
        "state": args.get("state") or None,
        "city": args.get("city") or None,
        "zip5": args.get("zip5") or None,
        "lat": _request_value_or_none(args.get("lat")),
        "long": _request_value_or_none(args.get("long")),
        "radius_miles": _request_value_or_none(args.get("radius_miles")),
        "npi": args.get("npi") or None,
        "provider_sex_code": args.get("provider_sex_code") or None,
        "source": "ptg2_db",
        "serving_table": None,
        "include_providers": plan.include_providers,
        "procedure_consolidation": "REPORTED_CODE",
    }
    if include_no_match_status:
        query_metadata["status"] = "no_match"
    return query_metadata


def _manifest_no_match_response(
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
) -> dict[str, Any]:
    """Build the exact empty response for the current serving query."""
    pagination = plan.pagination
    return serving_override("_shape_ptg2_manifest_response", _shape_ptg2_manifest_response)(
        {
            "items": [],
            "pagination": {
                "total": 0,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": (pagination.offset // pagination.limit) + 1 if pagination.limit else 1,
                "has_more": False,
                "total_is_exact": True,
                "total_lower_bound": 0,
            },
            "query": _manifest_query_metadata(plan, include_no_match_status=True),
        },
        plan.args,
        database_evidence=serving_tables.database_evidence,
        storage_generation=str(serving_tables.storage_generation or ""),
    )


def _validate_manifest_request_scope(args: dict[str, Any]) -> tuple[str, str | None] | None:
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    requested_system = serving_override("_normalize_code_system", _normalize_code_system)(
        args.get("code_system") or args.get("reported_code_system")
    )
    requested_code = (
        serving_override("canonical_catalog_code", canonical_catalog_code)(
            requested_system,
            args.get("code") or args.get("reported_code"),
        )
        if requested_system
        else str(args.get("code") or args.get("reported_code") or "").strip()
    )
    explicit_source_scope = bool(
        str(args.get("source_key") or "").strip() or str(args.get("snapshot_id") or "").strip()
    )
    if args.get("q") or not requested_code or (not requested_plan and not explicit_source_scope):
        return None
    unsupported_provider_filters = tuple(
        filter_field
        for filter_field in _UNSUPPORTED_PTG2_PROVIDER_FILTER_FIELDS
        if args.get(filter_field) not in (None, "", "null")
    )
    if unsupported_provider_filters:
        raise PTG2ProviderFilterUnsupportedError(
            "Unsupported PTG2 provider filters: "
            + ", ".join(unsupported_provider_filters)
            + ". Use specialty, classification, taxonomy_code, or taxonomy_codes."
        )
    return requested_plan, requested_system


def _manifest_search_limits(
    args: dict[str, Any],
    pagination: Any,
    *,
    include_providers: bool,
    direct_npi_filter_requested: bool,
    location_filter_requested: bool,
) -> tuple[int, int | None]:
    if direct_npi_filter_requested:
        rate_candidate_limit = (
            max(int(getattr(pagination, "offset", 0) or 0), 0) + max(int(getattr(pagination, "limit", 25) or 25), 1) + 1
        )
    else:
        rate_candidate_limit = serving_override(
            "_ptg2_manifest_rate_candidate_limit",
            _ptg2_manifest_rate_candidate_limit,
        )(
            args,
            pagination,
            expand_providers=include_providers,
            location_filter_requested=location_filter_requested,
        )
    # One NPI can participate in more serving rows than the provider-page size.
    # All matching rows must reach the merge so no price occurrence becomes
    # unreachable behind a pre-merge candidate cap.
    serving_row_limit = serving_override(
        "_ptg2_manifest_serving_row_limit",
        _ptg2_manifest_serving_row_limit,
    )(args, rate_candidate_limit, expand_providers=include_providers)
    return rate_candidate_limit, serving_row_limit


def _manifest_routing_modes(
    serving_tables: PTG2ServingTables,
    normalized_args: dict[str, Any],
    flags: _ManifestFilterFlags,
) -> tuple[bool, bool, bool, bool]:
    requested_order = str(normalized_args.get("order_by") or "").strip().lower()
    requested_direction = str(normalized_args.get("order") or "asc").strip().lower()
    location_requires_exhaustive = bool(
        flags.location_filter_requested
        and (
            not flags.include_providers
            or requested_order not in {"", "distance", "distance_miles"}
            or requested_direction == "desc"
        )
    )
    uses_local_exhaustive_rate_scope = bool(
        flags.requested_npi is None
        and location_requires_exhaustive
        and _uses_local_distance_rate_scope(
            serving_tables,
            normalized_args,
            {
                "require_exhaustive": location_requires_exhaustive,
                "require_provider_set_coverage": (location_requires_exhaustive and not flags.include_providers),
            },
            None,
            None,
            serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)() + 1,
        )
    )
    use_geo_rate_prefix_selection = serving_override(
        "_uses_geo_rate_prefix_selection", _uses_geo_rate_prefix_selection
    )(
        serving_tables,
        normalized_args,
        location_filter_requested=flags.location_filter_requested,
        include_providers=flags.include_providers,
        price_filter_requested=flags.price_filter_requested,
        direct_npi_filter_requested=flags.direct_npi_filter_requested,
    )
    if (
        not flags.include_providers
        and flags.explicit_provider_filter_requested
        and flags.requested_npi is None
        and not use_geo_rate_prefix_selection
    ):
        raise PTG2ProviderFilterScopeError(
            "Provider filters with include_providers=false require an NPI or supported cost-ordered geographic scope."
        )
    effective_order = requested_order or ("distance" if flags.location_filter_requested else "total_allowed_amount")
    is_strict_cost_expansion = _is_strict_cost_provider_expansion_enabled(serving_tables, flags, effective_order)
    is_deferred_location = bool(
        flags.location_filter_requested and flags.price_filter_requested and not uses_local_exhaustive_rate_scope
    )
    return location_requires_exhaustive, is_deferred_location, use_geo_rate_prefix_selection, is_strict_cost_expansion


def _parse_manifest_search_plan(
    snapshot_id: str,
    raw_args: dict[str, Any],
    pagination: Any,
    serving_tables: PTG2ServingTables,
    mode_value: str,
) -> _ManifestSearchPlan | None:
    validated_scope = _validate_manifest_request_scope(raw_args)
    if validated_scope is None:
        return None
    requested_plan, requested_system = validated_scope
    flags = _parse_manifest_filter_flags(raw_args)
    normalized_args = normalize_address_source_order(raw_args)
    location_requires_exhaustive, deferred_location, use_geo_rate_prefix, strict_cost_expansion = (
        _manifest_routing_modes(serving_tables, normalized_args, flags)
    )
    rate_candidate_limit, serving_row_limit = _manifest_search_limits(
        normalized_args,
        pagination,
        include_providers=flags.include_providers,
        direct_npi_filter_requested=flags.direct_npi_filter_requested,
        location_filter_requested=flags.location_filter_requested,
    )
    return _ManifestSearchPlan(
        snapshot_id=snapshot_id,
        args=normalized_args,
        pagination=pagination,
        mode_value=mode_value,
        requested_plan=requested_plan,
        requested_system=requested_system,
        include_providers=flags.include_providers,
        candidate_audit_npi=flags.candidate_audit_npi,
        requested_npi=flags.requested_npi,
        has_geographic_filter=flags.has_geographic_filter,
        is_provider_filter_requested=flags.is_provider_filter_requested,
        explicit_provider_filter_requested=flags.explicit_provider_filter_requested,
        direct_npi_filter_requested=flags.direct_npi_filter_requested,
        location_filter_requested=flags.location_filter_requested,
        price_filter_requested=flags.price_filter_requested,
        location_requires_exhaustive=location_requires_exhaustive,
        deferred_location_selection=deferred_location,
        use_geo_rate_prefix_selection=use_geo_rate_prefix,
        strict_cost_provider_expansion=strict_cost_expansion,
        rate_candidate_limit=rate_candidate_limit,
        serving_row_limit=serving_row_limit,
    )


async def _materialize_manifest_providers(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    serving_rows: list[dict[str, Any]],
    location_providers_by_set: dict[str, list[dict[str, Any]]],
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    exact_provider_materialization: _RankedProviderExpansionMaterialization | None,
) -> dict[str, list[dict[str, Any]]] | None:
    if not plan.include_providers or exact_provider_materialization is not None:
        return {}
    if plan.location_filter_requested:
        return location_providers_by_set
    if plan.candidate_audit_npi is not None:
        return _candidate_audit_provider_rows_by_set(
            candidate_npi=plan.candidate_audit_npi,
            serving_rows=serving_rows,
        )
    if plan.direct_npi_filter_requested and explicit_npi_scope is not None:
        return await serving_override("_exact_npi_provider_rows_by_set", _exact_npi_provider_rows_by_set)(
            session,
            serving_tables,
            npi=explicit_npi_scope.npi,
            serving_rows=serving_rows,
            args=plan.args,
            snapshot_id=plan.snapshot_id,
        )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_set_ids = [manifest_id_fn(serving_row.get("provider_set_global_id_128")) for serving_row in serving_rows]
    return await serving_override("_provider_rows_for_sets", _provider_rows_for_sets)(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=None,
        args={
            **plan.args,
            "snapshot_id": plan.snapshot_id,
            "source_key": serving_tables.source_key or plan.args.get("source_key"),
        },
    )


def _manifest_procedure_response_fields(
    serving_row: Mapping[str, Any],
    context: _ManifestItemContext,
    price_set_hash: str,
) -> dict[str, Any]:
    reported_code = serving_row.get("reported_code")
    reported_system = serving_row.get("reported_code_system")
    price_response_by_field = context.price_fields_by_price_set.get(
        price_set_hash,
        {"prices": [], "tic_prices": [], "price_summary": []},
    )
    procedure_detail = context.procedure_details.get(_catalog_key(reported_system, reported_code) or ("", ""), {})
    source_procedure_name = serving_row.get("source_procedure_name")
    source_procedure_description = serving_row.get("source_procedure_description")
    exact_source_fields = _exact_source_rate_fields(
        reported_code_system=reported_system,
        reported_code=reported_code,
        negotiation_arrangement=serving_row.get("negotiation_arrangement"),
        billing_code_type_version=serving_row.get("billing_code_type_version"),
        source_name=source_procedure_name,
        source_description=source_procedure_description,
        network_names=serving_row.get("network_names"),
        price_response_fields=price_response_by_field,
    )
    is_exact_source_mode = context.plan.mode_value == PTG2_MODE_EXACT_SOURCE
    return {
        "procedure_code": reported_code,
        "hp_procedure_code": reported_code,
        **exact_source_fields,
        "procedure_name": (
            source_procedure_name
            if is_exact_source_mode
            else source_procedure_name or procedure_detail.get("procedure_name")
        ),
        "procedure_description": (
            source_procedure_description
            if is_exact_source_mode
            else source_procedure_description or procedure_detail.get("procedure_description")
        ),
        "catalog_procedure_name": procedure_detail.get("procedure_name"),
        "catalog_procedure_description": procedure_detail.get("procedure_description"),
        "service_code": reported_code,
        "service_code_system": reported_system or context.plan.requested_system or "CPT",
        "billing_code": reported_code,
        "billing_code_type": reported_system,
    }


def _build_manifest_base_item(
    serving_row: Mapping[str, Any],
    context: _ManifestItemContext,
    manifest_id_fn: Any,
) -> tuple[dict[str, Any], str]:
    plan = context.plan
    provider_set_hash = manifest_id_fn(serving_row.get("provider_set_global_id_128"))
    price_set_hash = manifest_id_fn(serving_row.get("price_set_global_id_128"))
    rate_pack_hash = manifest_id_fn(serving_row.get("serving_content_hash_128"))
    source_artifact_key = int(serving_row["source_key"])
    base_response_by_field: dict[str, Any] = {
        "plan_id": serving_row.get("plan_id"),
        "plan_market_type": serving_row.get("plan_market_type"),
        "provider_ordinal": provider_set_hash,
        "provider_set_hash": provider_set_hash,
        "provider_set_hashes": [provider_set_hash] if provider_set_hash else [],
        "provider_name": "TiC provider set",
        "source_key": _logical_source_key(context.serving_tables, plan.args),
        "source_artifact_key": source_artifact_key,
        "snapshot_id": plan.snapshot_id,
        "provider_count": serving_row.get("provider_count") or 0,
        "provider_set_count": 1 if provider_set_hash else 0,
        **_manifest_procedure_response_fields(serving_row, context, price_set_hash),
        "price_set_hash": price_set_hash,
        "rate_pack_hash": rate_pack_hash,
        "_ptg_price_key": (int(serving_row["price_key"]) if serving_row.get("price_key") is not None else None),
        "source_trace": [],
        "confidence": {"network": "tic_rate_npi_tin", "location": "unknown"},
    }
    source_provenance = context.source_provenance_by_key.get(source_artifact_key)
    if source_provenance is not None:
        base_response_by_field.update(_item_source_provenance(source_provenance))
    base_response_by_field["address_verification"] = _address_verification_payload(base_response_by_field, {}, {})
    _apply_address_display_policy(base_response_by_field, plan.args)
    return base_response_by_field, provider_set_hash


def _expand_manifest_provider_row(
    base_response_by_field: Mapping[str, Any],
    provider: Mapping[str, Any],
    provider_set_hash: str,
    args: dict[str, Any],
    provider_fields_fn: Any,
) -> dict[str, Any]:
    response_item_by_field = dict(base_response_by_field)
    provider_fields = provider_fields_fn(provider)
    address_payload = provider_fields["address"]
    classifications = provider_fields["classifications"]
    specializations = provider_fields["specializations"]
    provider_dict = dict(provider)
    response_item_by_field.update(
        {
            "provider_ordinal": provider.get("npi") or provider_set_hash,
            "npi": provider.get("npi"),
            "provider_name": provider.get("provider_name") or base_response_by_field["provider_name"],
            "provider_sex_code": provider.get("provider_sex_code"),
            "state": provider.get("state"),
            "city": provider.get("city"),
            "zip5": provider.get("zip5"),
            "location_hash": provider.get("location_hash"),
            "location_source": provider.get("location_source"),
            "location_confidence_code": provider.get("location_confidence_code"),
            "address": address_payload,
            "taxonomy_codes": provider_fields["taxonomy_codes"],
            "specialties": provider_fields["specialties"],
            "primary_specialty": provider.get("primary_specialty"),
            "classification": (classifications or [None])[0],
            "classifications": classifications,
            "specialization": provider.get("primary_specialization") or ((specializations or [None])[0]),
            "primary_specialization": provider.get("primary_specialization"),
            "specializations": specializations,
            "distance_miles": provider.get("distance_miles"),
            "zip_match_type": provider.get("zip_match_type"),
            "anchor_zip5": provider.get("anchor_zip5"),
            "zip_radius_miles": provider.get("zip_radius_miles"),
        }
    )
    _add_location_phone_fields(response_item_by_field, provider_dict, address_payload)
    _promote_address_provenance_fields(response_item_by_field, address_payload)
    response_item_by_field["address_verification"] = _address_verification_payload(
        response_item_by_field,
        provider_dict,
        address_payload,
    )
    _apply_address_display_policy(response_item_by_field, args)
    return response_item_by_field


def _build_manifest_response_items(
    serving_rows: list[dict[str, Any]],
    context: _ManifestItemContext,
) -> list[dict[str, Any]]:
    plan = context.plan
    response_items: list[dict[str, Any]] = []
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_fields_fn = serving_override("_request_local_provider_fields", _request_local_provider_fields)
    is_provider_filter_fn = serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)
    can_stop_at_page_limit = (
        not plan.include_providers
        and not plan.price_filter_requested
        and not plan.location_filter_requested
        and not plan.direct_npi_filter_requested
    )
    for serving_row in serving_rows:
        if can_stop_at_page_limit and len(response_items) >= int(plan.pagination.limit):
            break
        base_item, provider_set_hash = _build_manifest_base_item(serving_row, context, manifest_id_fn)
        if not plan.include_providers:
            response_items.append(base_item)
            continue
        provider_rows = (
            context.exact_provider_materialization.providers_for(serving_row)
            if context.exact_provider_materialization is not None
            else context.providers_by_set.get(provider_set_hash, [])
        )
        if not provider_rows and not plan.location_filter_requested and not is_provider_filter_fn(plan.args):
            no_npi_item = dict(base_item)
            no_npi_item["npi"] = None
            no_npi_item["provider_expansion_status"] = "no_npi_members"
            response_items.append(no_npi_item)
            continue
        for provider in provider_rows:
            response_items.append(
                _expand_manifest_provider_row(
                    base_item,
                    provider,
                    provider_set_hash,
                    plan.args,
                    provider_fields_fn,
                )
            )
    return response_items


def _filter_exact_provider_response_items(
    response_items: list[dict[str, Any]],
    exact_provider_selection: _ProviderExpansionSelection,
    *,
    location_filter_requested: bool,
) -> list[dict[str, Any]]:
    selected_items: list[dict[str, Any]] = []
    materialized_keys: set[_ProviderExpansionKey] = set()
    for response_item_by_field in response_items:
        item_key = _provider_expansion_key(
            response_item_by_field,
            npi=(int(response_item_by_field["npi"]) if response_item_by_field.get("npi") not in (None, "") else None),
        )
        rank = exact_provider_selection.rank_by_key.get(item_key)
        if rank is None:
            continue
        if not location_filter_requested:
            response_item_by_field["_ptg_provider_rank"] = rank
        selected_items.append(response_item_by_field)
        materialized_keys.add(item_key)
    if materialized_keys != set(exact_provider_selection.rank_by_key):
        raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion failed to materialize its selected page")
    return selected_items


def _manifest_pagination_payload(
    plan: _ManifestSearchPlan,
    bounds: _ManifestResponseBounds,
    *,
    total_items: int,
    page_item_count: int,
    has_more_page_rows: bool,
) -> dict[str, Any]:
    pagination = plan.pagination
    membership_filter_requested = bool(plan.location_filter_requested or plan.direct_npi_filter_requested)
    membership_selection_exhausted = bool(plan.direct_npi_filter_requested or bounds.is_location_selection_exhausted)
    uses_materialized_total = plan.include_providers or plan.price_filter_requested or membership_filter_requested
    pagination_payload: dict[str, Any] = {
        "total": (
            total_items
            if uses_materialized_total
            else bounds.total_from_code_rows
            if bounds.total_from_code_rows is not None
            else int(pagination.offset) + page_item_count
        ),
        "limit": pagination.limit,
        "offset": pagination.offset,
        "page": (pagination.offset // pagination.limit) + 1 if pagination.limit else 1,
        "has_more": has_more_page_rows,
    }
    if bounds.exact_provider_selection is not None:
        pagination_payload["total_is_exact"] = bounds.exact_provider_selection.exhausted
        pagination_payload["total_lower_bound"] = bounds.exact_provider_selection.total_lower_bound
    elif membership_filter_requested:
        pagination_payload["total_is_exact"] = (
            membership_selection_exhausted and bounds.is_serving_row_selection_exhausted
        )
        pagination_payload["total_lower_bound"] = total_items
    elif plan.include_providers or plan.price_filter_requested:
        pagination_payload["total_is_exact"] = True
        pagination_payload["total_lower_bound"] = total_items
    return pagination_payload


def _slice_manifest_response_page(
    plan: _ManifestSearchPlan,
    response_items: list[dict[str, Any]],
    bounds: _ManifestResponseBounds,
    *,
    membership_filter_requested: bool,
) -> tuple[list[dict[str, Any]], bool]:
    total_items = len(response_items)
    if plan.include_providers or plan.price_filter_requested or membership_filter_requested:
        start = max(int(plan.pagination.offset), 0)
        end = start + max(int(plan.pagination.limit), 0)
        return response_items[start:end], end < total_items
    if bounds.total_from_code_rows is not None:
        return response_items, (int(plan.pagination.offset) + len(response_items)) < int(bounds.total_from_code_rows)
    return response_items, False


def _finalize_manifest_search_response(
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    response_items: list[dict[str, Any]],
    billing_associations_by_set: Mapping[str, Iterable[Mapping[str, Any]]],
    bounds: _ManifestResponseBounds,
) -> dict[str, Any]:
    """Merge, rank, prove page bounds, slice, and shape the final manifest search response."""
    if plan.include_providers:
        response_items = serving_override("_merge_provider_rates_for_request", _merge_provider_rates_for_request)(
            response_items, billing_associations_by_set
        )
    if bounds.exact_provider_selection is not None:
        response_items = _filter_exact_provider_response_items(
            response_items,
            bounds.exact_provider_selection,
            location_filter_requested=plan.location_filter_requested,
        )
    response_items = serving_override("_sort_ptg2_manifest_provider_items", _sort_ptg2_manifest_provider_items)(
        response_items, plan.args, location_filter_requested=plan.location_filter_requested and plan.include_providers
    )
    total_items = len(response_items)
    requested_page_end = max(int(plan.pagination.offset), 0) + max(int(plan.pagination.limit), 0)
    membership_filter_requested = bool(plan.location_filter_requested or plan.direct_npi_filter_requested)
    membership_selection_exhausted = bool(plan.direct_npi_filter_requested or bounds.is_location_selection_exhausted)
    if (
        membership_filter_requested
        and not (membership_selection_exhausted and bounds.is_serving_row_selection_exhausted)
        and total_items <= requested_page_end
    ):
        raise PTG2ManifestArtifactError("PTG2 provider traversal could not prove the requested page boundary")
    page_items, has_more_page_rows = _slice_manifest_response_page(
        plan, response_items, bounds, membership_filter_requested=membership_filter_requested
    )
    _hide_source_artifact_key_unless_requested(page_items, plan.args)
    for response_item_by_field in page_items:
        response_item_by_field.pop("_ptg_price_key", None)
        response_item_by_field.pop("_ptg_provider_rank", None)
    pagination_payload = _manifest_pagination_payload(
        plan, bounds, total_items=total_items, page_item_count=len(page_items), has_more_page_rows=has_more_page_rows
    )
    return serving_override("_shape_ptg2_manifest_response", _shape_ptg2_manifest_response)(
        {
            "items": page_items,
            "pagination": pagination_payload,
            "query": _manifest_query_metadata(plan, include_no_match_status=False),
        },
        plan.args,
        database_evidence=serving_tables.database_evidence,
        storage_generation=str(serving_tables.storage_generation or ""),
    )
