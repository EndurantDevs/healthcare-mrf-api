# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Finite native batch eligibility, paging, and existing provider projections."""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from sanic import response
from sanic.exceptions import Forbidden, InvalidUsage, ServiceUnavailable
from sanic.request.parameters import RequestParameters
from sqlalchemy import String, column, func, select, text, values

from api.address_score_filter import (
    apply_score_fallback_meta,
    is_strict_address_score,
    parse_min_address_score_with_flag,
    with_score_fallback_header,
)
from api.address_source_filter import filter_address_source_rows, parse_min_address_sources
from api.endpoint import npi
from api.endpoint.pagination import parse_pagination
from api.network_canonical_office_promotion import (
    extract_promoted_office_locations,
    extract_promoted_office_members,
    is_eligible_promotion_scope,
    project_with_promoted_bindings,
    promote_network_addresses_map,
)
from api.network_provider_only_location_policy import qualify_provider_only_addresses
from api.npi_address_alias_hydration import CollapsedAliasHydrationError
from api.npi_address_site_collapse import (
    can_fold_site_specificity,
    collapse_same_site_addresses,
    extract_merged_office_address_keys,
)
from api.plan_release_read_boundary import PLAN_RELEASE_READ_BOUNDARY_HEADER
from api.plan_scope_selection import (
    ALL_PLAN_SCOPE_PARAM_NAMES,
    MAX_MEMBER_PLAN_IDS,
    PLAN_RELEASE_PARAM_NAMES,
    canonical_plan_scope_arg,
    canonical_plan_scope_key,
    extract_batch_plan_scope,
)
from api.provider_profile_snapshot import provider_directory_snapshot_read
from api.telehealth_filter import (
    filter_telehealth_and_score_rows,
    is_batch_json_telehealth_included,
    is_batch_telehealth_included,
    is_telehealth_included,
    merge_batch_address_filter_args,
)
from process.custom_import.read_contracts import CustomImportReadUnavailableError

_PAGE_KEYS = {"page", "page_size", "limit", "start", "offset"}
_SHAPE_KEYS = {"extra_info", "address_grouping", "view", "debug", "show"}
_CONTROL_KEYS = (
    _PAGE_KEYS
    | _SHAPE_KEYS
    | {
        "order_by",
        "include_total",
        "include_sources",
        "include_evidence",
        "primary_only",
        "year",
        "min_address_sources",
        "min_address_score",
        "strict_address_score",
        "include_telehealth",
    }
)


_BATCH_PRE_SCORE_ADDRESSES: ContextVar[dict[int, list[dict[str, Any]]] | None] = ContextVar(
    "_BATCH_PRE_SCORE_ADDRESSES", default=None
)
_BATCH_SCORE_FALLBACK_FLOORS: ContextVar[dict[int, int] | None] = ContextVar(
    "_BATCH_SCORE_FALLBACK_FLOORS", default=None
)


@dataclass(frozen=True, slots=True)
class _NativeBatchState:
    details: dict
    addresses: dict
    address_members: frozenset = frozenset()
    pre_score_addresses: dict = field(default_factory=dict)
    score_fallback_floors: dict[int, int] = field(default_factory=dict)
    is_po_qualified: bool = False


@dataclass(frozen=True, slots=True)
class AddressScoreFilterOptions:
    """Optional calibrated V5 address-score filter settings for batch ranking."""

    min_address_score: int | None = None
    is_explicit: bool = False
    is_strict: bool = False


@dataclass(frozen=True, slots=True)
class BatchAddressFilterOptions:
    """Optional source, selector, and score filters for batch address ranking."""

    min_address_sources: int = 0
    source_members: set[int] | None = None
    address_key: str | None = None
    address_site_key: str | None = None
    score_filter: AddressScoreFilterOptions | None = None
    include_telehealth: bool = False


def _build_batch_filter_options(
    minimum: int,
    min_score: int,
    member_npis: set[int],
    *,
    is_score_explicit: bool = False,
    is_strict_score: bool = False,
    address_key: str | None = None,
    address_site_key: str | None = None,
    include_telehealth: bool = False,
) -> BatchAddressFilterOptions | None:
    score_filter = (
        AddressScoreFilterOptions(min_address_score=min_score, is_explicit=is_score_explicit, is_strict=is_strict_score)
        if min_score
        else None
    )
    return BatchAddressFilterOptions(
        min_address_sources=minimum,
        source_members=member_npis,
        address_key=address_key,
        address_site_key=address_site_key,
        score_filter=score_filter,
        include_telehealth=include_telehealth,
    )


def _apply_optional_batch_selectors(
    addresses_by_npi: dict[int, list[dict[str, Any]]],
    address_key: str | None,
    address_site_key: str | None,
    *,
    public_only: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """Narrow batch address candidates when an exact key, site key, or source floor is active."""
    if not (addresses_by_npi and (address_key or address_site_key or public_only)):
        return addresses_by_npi
    return _select_batch_address_rows(addresses_by_npi, address_key, address_site_key, public_only=public_only)


def _dedupe_public_batch_addresses_map(
    npis: Sequence[int],
    base_addresses_by_npi: Mapping[int, Sequence[dict[str, Any]]],
    overlay_addresses_by_npi: Mapping[int, Sequence[dict[str, Any]]],
) -> dict[int, list[dict[str, Any]]]:
    """Deduplicate public street-level base and overlay addresses per NPI."""
    include_overlays = npi.current_network_address_scope() is None
    return {
        provider_npi: npi._dedupe_addresses_by_key(
            [
                address
                for address in list(base_addresses_by_npi.get(provider_npi, []))
                + (list(overlay_addresses_by_npi.get(provider_npi, [])) if include_overlays else [])
                if npi._is_public_street_level_address(address)
            ]
        )
        for provider_npi in npis
    }


async def rank_batch_addresses(
    npis: Sequence[int],
    session: Any,
    use_request_session: bool = False,
    fail_closed: bool = False,
    filter_options: BatchAddressFilterOptions | None = None,
) -> dict[int, list[dict[str, Any]]]:
    """Fetch and rank summary address candidates with fixed-count reads."""
    options = filter_options or BatchAddressFilterOptions()
    min_address_sources = options.min_address_sources
    source_members = options.source_members
    score_filter = options.score_filter
    base_addresses_by_npi = _apply_optional_batch_selectors(
        await npi._fetch_npi_location_candidates_map(npis, session=session),
        options.address_key,
        options.address_site_key,
        public_only=bool(min_address_sources),
    )
    base_addresses_by_npi = npi.filter_address_source_rows(
        base_addresses_by_npi,
        min_address_sources,
        member_npis=source_members if min_address_sources else None,
    )
    overlay_addresses_by_npi = _apply_optional_batch_selectors(
        {}
        if npi.current_network_address_scope() is not None or min_address_sources
        else await npi._fetch_provider_directory_address_overlay_map(npis, session=session),
        options.address_key,
        options.address_site_key,
    )
    await npi._apply_location_statuses(
        [address for provider_npi in npis for address in base_addresses_by_npi.get(provider_npi, [])],
        session=session,
        use_request_session=use_request_session,
        fail_closed=fail_closed,
    )
    deduped_addresses_by_npi = _dedupe_public_batch_addresses_map(npis, base_addresses_by_npi, overlay_addresses_by_npi)
    pre_score_sink = _BATCH_PRE_SCORE_ADDRESSES.get()
    if pre_score_sink is not None:
        pre_score_sink.update(
            {identity: list(deduped_rows) for identity, deduped_rows in deduped_addresses_by_npi.items()}
        )
    effective_min_score = score_filter.min_address_score if (score_filter and score_filter.min_address_score) else 0
    if effective_min_score > 0 or not options.include_telehealth:
        deduped_addresses_by_npi = filter_telehealth_and_score_rows(
            deduped_addresses_by_npi,
            effective_min_score,
            include_telehealth=options.include_telehealth,
            explicit=bool(score_filter and score_filter.is_explicit),
            strict=bool(score_filter and score_filter.is_strict),
            member_npis=source_members,
            fallback_floors_by_npi=_BATCH_SCORE_FALLBACK_FLOORS.get(),
        )
    return {
        provider_npi: npi._rank_provider_locations(deduped_addresses_by_npi.get(provider_npi, ()))
        for provider_npi in npis
    }


async def hydrate_batch_addresses(
    npis: Sequence[int],
    ranked_addresses_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
    address_limit: int,
    address_offset: int,
    include_sources: bool,
    include_evidence: bool,
    session: Any,
) -> dict[int, list[dict[str, Any]]]:
    """Hydrate only each provider's selected address page."""
    selected_offset = address_offset if address_limit else 0
    selected_end = address_offset + address_limit if address_limit else None
    selected_addresses_by_npi = {
        provider_npi: list(ranked_addresses_by_npi[provider_npi])[selected_offset:selected_end] for provider_npi in npis
    }
    selected_identity_list = sorted(
        {
            identity
            for provider_npi in npis
            for identity in npi._selected_base_identity_list(selected_addresses_by_npi[provider_npi])
        }
    )
    hydrated_by_npi: dict[int, list[dict[str, Any]]] = {}
    if selected_identity_list:
        hydrated_by_npi = await npi._fetch_npi_address_rows_map(
            npis,
            include_sources=include_sources,
            include_evidence=include_evidence,
            address_row_identities=selected_identity_list,
            session=session,
        )
    try:
        for provider_npi in npis:
            selected_addresses_by_npi[provider_npi] = npi._merge_hydrated_location_candidates(
                selected_addresses_by_npi[provider_npi], hydrated_by_npi.get(provider_npi, [])
            )
    except CollapsedAliasHydrationError as exc:
        raise ServiceUnavailable("collapsed address hydration is unavailable") from exc
    selected_addresses = [address for provider_npi in npis for address in selected_addresses_by_npi[provider_npi]]
    if selected_addresses and (include_sources or include_evidence):
        await npi._attach_selected_address_source_details(
            selected_addresses, include_sources=include_sources, include_role_evidence=include_evidence, session=session
        )
    return selected_addresses_by_npi


def batch_provider_result(
    provider_npi: int,
    provider_detail_map: Mapping[str, Any] | None,
    ranked_addresses: Sequence[Mapping[str, Any]],
    selected_addresses: Sequence[Mapping[str, Any]],
    other_names: Sequence[Mapping[str, Any]],
    enrichment: Mapping[str, Any] | None,
    batch_params: Mapping[str, Any],
    authorized_without_addresses: bool = False,
) -> tuple[dict[str, Any], bool]:
    """Format one success or not-found entry without extra reads."""
    address_total = len(ranked_addresses)
    scope = npi.current_network_address_scope()
    if (
        address_total == 0
        and (not authorized_without_addresses)
        and (provider_detail_map is None or (scope is not None and scope.network_ids is not None))
    ):
        return (
            {"npi": provider_npi, "status": 404, "error": {"code": "not_found", "detail": "provider was not found"}},
            False,
        )
    public_provider_map = dict(provider_detail_map or {"npi": provider_npi})
    finalized_addresses = [
        npi._finalize_public_provider_address(
            dict(address),
            include_sources=bool(batch_params["include_sources"]),
            include_evidence=bool(batch_params["include_evidence"]),
        )
        for address in selected_addresses
    ]
    address_limit = int(batch_params["address_limit"]) or None
    address_offset = int(batch_params["address_offset"]) if address_limit is not None else 0
    public_provider_map["address_list"] = finalized_addresses
    public_provider_map["address_pagination"] = {
        "limit": address_limit,
        "offset": address_offset,
        "returned": len(finalized_addresses),
        "total": address_total,
        "has_more": address_limit is not None and address_offset + len(finalized_addresses) < address_total,
    }
    public_provider_map["other_name_list"] = list(other_names)
    public_provider_map["do_business_as"] = npi._npi_batch_dba_names(public_provider_map, other_names)
    public_provider_map["provider_enrichment"] = {
        "summary": npi._public_provider_enrichment_summary(enrichment),
        "ffs_visibility": npi._provider_enrichment_visibility(enrichment, include_chain=False),
    }
    npi._redact_internal_address_fields(public_provider_map, derive_scores=False)
    return ({"npi": provider_npi, "status": 200, "provider": public_provider_map}, True)


def parse_native_batch_query(document):
    """Use the existing list vocabulary plus its exact-provider shape options."""

    from api.custom_import_provider_http import _parse_native_query

    if type(document) is not dict:
        raise InvalidUsage("native_query must be an object")
    shape_by_field = {
        field_name: field_val
        for field_name, field_val in document.items()
        if field_name in {"extra_info", "address_grouping"}
    }
    if any(type(field_val) is not str or len(field_val) > 2048 for field_val in shape_by_field.values()):
        raise InvalidUsage("native shape options must be strings")
    plan_selectors_by_field = {
        field_name: field_val for field_name, field_val in document.items() if field_name in ALL_PLAN_SCOPE_PARAM_NAMES
    }
    canonical_plan_scope = (
        canonical_plan_scope_arg(plan_selectors_by_field, max_items=MAX_MEMBER_PLAN_IDS)
        if plan_selectors_by_field
        else None
    )
    list_query_by_field = {
        field_name: field_val
        for field_name, field_val in document.items()
        if field_name not in shape_by_field and field_name not in ALL_PLAN_SCOPE_PARAM_NAMES
    }
    if list_query_by_field.get("view") == "full":
        list_query_by_field["view"] = ""
    args = _parse_native_query(list_query_by_field)
    for field_name, field_val in shape_by_field.items():
        args[field_name] = [field_val]
    for name in ("address_key", "address_site_key"):
        if name in args:
            args[name] = [npi._normalize_uuid_key(args.get(name), name) or ""]
    if args.get("view", "") not in {"", "card"}:
        raise InvalidUsage("view must be full or card")
    grouping = args.get("address_grouping", "flat").strip().lower()
    if grouping not in npi.ADDRESS_GROUPING_VALUES:
        raise InvalidUsage("address_grouping must be flat or premise")
    if grouping == npi.ADDRESS_GROUPING_PREMISE and any(args.get(name) for name in ("address_key", "address_site_key")):
        raise InvalidUsage("address selectors are not supported with premise grouping")
    if canonical_plan_scope is not None:
        args[canonical_plan_scope_key(canonical_plan_scope)] = [canonical_plan_scope]
    return args


def _batch_shape_params(batch_params, native_args):
    options_by_field = dict(batch_params)
    if "min_address_sources" in native_args:
        minimum = parse_min_address_sources(native_args)
        if "min_address_sources" in batch_params and minimum != batch_params["min_address_sources"]:
            raise InvalidUsage("native batch address source options must agree")
        options_by_field["min_address_sources"] = minimum
    if "min_address_score" in native_args:
        min_score, _ = parse_min_address_score_with_flag(native_args)
        if "min_address_score" in batch_params and min_score != batch_params["min_address_score"]:
            raise InvalidUsage("native batch address score options must agree")
        options_by_field["min_address_score"] = min_score
    if "strict_address_score" in native_args:
        is_strict_score = is_strict_address_score(native_args)
        if "strict_address_score" in batch_params and is_strict_score != bool(batch_params["strict_address_score"]):
            raise InvalidUsage("native batch address score options must agree")
        options_by_field["strict_address_score"] = is_strict_score
    if "include_telehealth" in native_args:
        options_by_field["include_telehealth"] = is_batch_telehealth_included(batch_params, native_args)
    npi._normalize_exact_npi(native_args.get("npi"))
    if npi._is_truthy_arg(native_args.get("debug"), default=False):
        options_by_field.update(include_sources=True, include_evidence=True)
    if native_args.get("address_grouping", "flat").strip().lower() == npi.ADDRESS_GROUPING_PREMISE:
        if not 1 <= options_by_field["address_limit"] <= npi.NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT:
            raise InvalidUsage(f"premise address_limit must be between 1 and {npi.NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT}")
    for name in ("include_sources", "include_evidence"):
        if name in native_args and npi._is_truthy_arg(native_args.get(name), default=False) != batch_params[name]:
            raise InvalidUsage("native batch source options must agree")
    return options_by_field


async def read_native_batch(
    request, batch_params, *, native_args, session, import_context=None, native_scope_preparer=None
):
    """Match every requested identity before paging successful native providers."""

    params = _batch_shape_params(batch_params, native_args)
    native_args = merge_batch_address_filter_args(params, native_args, RequestParameters)
    state = await _prepare_native_batch(params["npis"], native_args, session, import_context=import_context)
    state = _filter_batch_address_state(state, native_args)
    state = _qualify_native_batch_po_state(state, native_args)
    requires_selected_address = bool(native_args.get("address_key") or native_args.get("address_site_key"))
    found_npis = [
        identity
        for identity in params["npis"]
        if state.addresses[identity]
        or identity in state.address_members
        or (
            not requires_selected_address
            and (npi.current_network_address_scope() is None or npi.current_network_address_scope().network_ids is None)
            and state.details.get(identity) is not None
        )
    ]
    witness_by_npi = {}
    eligible_npis = await _batch_eligible_npis(
        request,
        native_args,
        import_context,
        params["npis"],
        found_npis,
        session,
        witness_rows=witness_by_npi,
        native_scope_preparer=native_scope_preparer,
    )
    effective_order = bool(
        (import_context is not None and import_context.prepared.normalized_order_terms) or native_args.get("order_by")
    )
    if not effective_order:
        selected_set = set(eligible_npis)
        eligible_npis = [identity for identity in params["npis"] if identity in selected_set]
    pagination = parse_pagination(native_args, default_limit=len(params["npis"]), max_limit=npi.NPI_BATCH_MAX_SIZE)
    selected = eligible_npis[pagination.offset : pagination.offset + pagination.limit]
    successes = await _hydrate_native_batch(selected, state, params, native_args, session, witness_rows=witness_by_npi)
    missing_npis = [identity for identity in params["npis"] if identity not in set(eligible_npis)]
    failures = [
        npi._npi_batch_provider_result(identity, None, (), (), (), None, params)[0] for identity in missing_npis
    ]
    provider_items = successes + failures
    if not effective_order and not (set(native_args) & _PAGE_KEYS):
        by_npi = {provider_item["npi"]: provider_item for provider_item in provider_items}
        provider_items = [by_npi[identity] for identity in params["npis"]]
    return _native_batch_page_result(provider_items, params["npis"], eligible_npis, missing_npis, pagination, selected)


def _native_batch_page_result(provider_items, npis, eligible_npis, missing_npis, pagination, selected):
    """Shape exact batch pagination after eligibility and address hydration finish."""
    return {
        "items": provider_items,
        "requested": len(npis),
        "found": len(eligible_npis),
        "not_found": len(missing_npis),
        "pagination": {
            "total": len(eligible_npis),
            "page": pagination.page,
            "offset": pagination.offset,
            "limit": pagination.limit,
            "has_more": pagination.offset + len(selected) < len(eligible_npis),
        },
    }


async def _verified_po_batch_members(npis, details, session, *, has_locator: bool = False) -> set[int]:
    """Return requested NPIs authorized as provider-only or custom-network members with an identity record."""
    if has_locator:
        return set()
    from api.custom_network_read_scope import resolve_scoped_batch_member_npis

    return await resolve_scoped_batch_member_npis(session, npi.current_network_address_scope(), npis, details)


async def _rank_batch_capturing_pre_score(
    npis: Sequence[int], **rank_kwargs_by_name: Any
) -> tuple[dict[int, list[dict[str, Any]]], dict[int, list[dict[str, Any]]], dict[int, int]]:
    """Rank batch addresses while capturing pre-score candidates and applied fallback floors."""
    pre_score_by_npi: dict[int, list[dict[str, Any]]] = {}
    fallback_floors_by_npi: dict[int, int] = {}
    pre_score_token = _BATCH_PRE_SCORE_ADDRESSES.set(pre_score_by_npi)
    fallback_token = _BATCH_SCORE_FALLBACK_FLOORS.set(fallback_floors_by_npi)
    try:
        ranked_by_npi = await npi._rank_npi_batch_addresses(npis, **rank_kwargs_by_name)
    finally:
        _BATCH_SCORE_FALLBACK_FLOORS.reset(fallback_token)
        _BATCH_PRE_SCORE_ADDRESSES.reset(pre_score_token)
    return ranked_by_npi, pre_score_by_npi, fallback_floors_by_npi


def _apply_extra_info_score_filter(
    npis: Sequence[int],
    deduped_by_npi: dict[int, list[dict[str, Any]]],
    min_score: int,
    *,
    is_score_explicit: bool,
    is_strict_score: bool,
    member_npis: set[int],
    include_telehealth: bool = False,
) -> tuple[dict[int, list[dict[str, Any]]], dict[int, int]]:
    fallback_floors_by_npi: dict[int, int] = {}
    if min_score or not include_telehealth:
        deduped_by_npi = filter_telehealth_and_score_rows(
            deduped_by_npi,
            min_score,
            include_telehealth=include_telehealth,
            explicit=is_score_explicit,
            strict=is_strict_score,
            member_npis=member_npis,
            fallback_floors_by_npi=fallback_floors_by_npi,
        )
    ranked_by_npi = {identity: npi._rank_provider_locations(deduped_by_npi.get(identity, ())) for identity in npis}
    return ranked_by_npi, fallback_floors_by_npi


async def _prepare_extra_info_batch(
    npis: Sequence[int],
    details: dict[int, Any],
    native_args: Any,
    session: Any,
    *,
    has_import_context: bool,
    member_npis: set[int],
) -> _NativeBatchState:
    minimum = parse_min_address_sources(native_args)
    min_score, is_score_explicit = parse_min_address_score_with_flag(native_args)
    is_strict_score = is_strict_address_score(native_args)
    include_telehealth = is_telehealth_included(native_args)
    base = await npi._fetch_npi_location_candidates_map(npis, session=session)
    if minimum or native_args.get("address_key") or native_args.get("address_site_key"):
        base = _select_batch_address_rows(base, native_args.get("address_key"), native_args.get("address_site_key"))
    base = filter_address_source_rows(base, minimum, member_npis=member_npis if minimum else None)
    overlays = (
        {}
        if npi.current_network_address_scope() is not None or minimum
        else await npi._fetch_provider_directory_address_overlay_map(npis, session=session)
    )
    if overlays and (native_args.get("address_key") or native_args.get("address_site_key")):
        overlays = _select_batch_address_rows(
            overlays, native_args.get("address_key"), native_args.get("address_site_key")
        )
    await npi._apply_location_statuses(
        [address for identity in npis for address in base.get(identity, ())],
        session=session,
        use_request_session=session is not None,
        fail_closed=has_import_context,
    )
    deduped_by_npi = {
        identity: npi._dedupe_addresses_by_key(list(base.get(identity, ())) + list(overlays.get(identity, ())))
        for identity in npis
    }
    pre_score_by_npi = {identity: list(deduped_rows) for identity, deduped_rows in deduped_by_npi.items()}
    addresses_by_npi, fallback_floors_by_npi = _apply_extra_info_score_filter(
        npis,
        deduped_by_npi,
        min_score,
        is_score_explicit=is_score_explicit,
        is_strict_score=is_strict_score,
        member_npis=member_npis,
        include_telehealth=include_telehealth,
    )
    return _NativeBatchState(
        details, addresses_by_npi, frozenset(member_npis), pre_score_by_npi, fallback_floors_by_npi
    )


async def _prepare_native_batch(npis, native_args, session, *, import_context=None):
    """Fetch provider identity details and initial ranked addresses for native batch."""
    details = await npi._build_npi_identity_details_map(npis, session=session)
    has_import_context = import_context is not None
    has_locator = bool(native_args.get("address_key") or native_args.get("address_site_key"))
    member_npis: set[int] = await _verified_po_batch_members(npis, details, session, has_locator=has_locator)
    if npi._is_truthy_arg(native_args.get("extra_info"), default=False):
        return await _prepare_extra_info_batch(
            npis, details, native_args, session, has_import_context=has_import_context, member_npis=member_npis
        )
    minimum = parse_min_address_sources(native_args)
    min_score, is_score_explicit = parse_min_address_score_with_flag(native_args)
    is_strict_score = is_strict_address_score(native_args)
    include_telehealth = is_telehealth_included(native_args)
    filter_options = _build_batch_filter_options(
        minimum,
        min_score,
        member_npis,
        is_score_explicit=is_score_explicit,
        is_strict_score=is_strict_score,
        address_key=native_args.get("address_key"),
        address_site_key=native_args.get("address_site_key"),
        include_telehealth=include_telehealth,
    )
    batch_kwargs_by_name: dict[str, Any] = {"filter_options": filter_options} if filter_options is not None else {}
    ranked, pre_score_by_npi, fallback_floors_by_npi = await _rank_batch_capturing_pre_score(
        npis,
        session=session,
        use_request_session=session is not None,
        fail_closed=has_import_context,
        **batch_kwargs_by_name,
    )
    return _NativeBatchState(details, ranked, frozenset(member_npis), pre_score_by_npi, fallback_floors_by_npi)


def _select_batch_address_rows(addresses_by_npi, address_key=None, site_key=None, *, public_only=False):
    return {
        identity: [
            address
            for address in addresses
            if (not address_key or str(address.get("address_key") or "").lower() == address_key)
            and (not site_key or npi._is_address_site_key_match(address, site_key))
            and (not public_only or npi._is_public_street_level_address(address))
        ]
        for identity, addresses in addresses_by_npi.items()
    }


def _filter_batch_address_state(state, native_args):
    address_key = native_args.get("address_key")
    site_key = native_args.get("address_site_key")
    minimum = parse_min_address_sources(native_args)
    min_score, is_score_explicit = parse_min_address_score_with_flag(native_args)
    is_strict_score = is_strict_address_score(native_args)
    include_telehealth = is_telehealth_included(native_args)
    has_any_addresses = any(state.addresses.values())
    if (
        not address_key
        and not site_key
        and not minimum
        and (not has_any_addresses or (include_telehealth and not min_score))
    ):
        return state
    selected = _select_batch_address_rows(
        state.addresses,
        address_key,
        site_key,
        public_only=minimum and not npi._is_truthy_arg(native_args.get("extra_info"), default=False),
    )
    filtered = filter_address_source_rows(selected, minimum)
    dropped_score_npis: set[int] = set()
    pass_fallback_floors_by_npi: dict[int, int] = {}
    if min_score or not include_telehealth:
        filtered = filter_telehealth_and_score_rows(
            filtered,
            min_score,
            include_telehealth=include_telehealth,
            explicit=is_score_explicit,
            strict=is_strict_score,
            member_npis=dropped_score_npis,
            fallback_floors_by_npi=pass_fallback_floors_by_npi,
        )
    combined_floors_by_npi = {**state.score_fallback_floors, **pass_fallback_floors_by_npi}
    merged_fallback_floors_by_npi = {
        identity: floor for identity, floor in combined_floors_by_npi.items() if filtered.get(identity)
    }
    pass_members = (
        frozenset(identity for identity, addresses in selected.items() if addresses)
        if (minimum or (min_score and is_score_explicit))
        else frozenset(dropped_score_npis)
    )
    members = state.address_members | pass_members
    return _NativeBatchState(
        state.details, filtered, members, state.pre_score_addresses or selected, merged_fallback_floors_by_npi
    )


def _qualify_native_batch_po_state(state: _NativeBatchState, native_args) -> _NativeBatchState:
    """Apply provider-only location qualification before native batch eligibility and pagination."""
    scope = npi.current_network_address_scope()
    if not getattr(scope, "has_provider_only", False) or state.is_po_qualified:
        return state
    is_premise_grouping = native_args.get("address_grouping", "flat").strip().lower() == npi.ADDRESS_GROUPING_PREMISE
    requires_selected_address = bool(native_args.get("address_key") or native_args.get("address_site_key"))
    can_collapse_batch = not is_premise_grouping and not requires_selected_address
    min_score, is_score_explicit = parse_min_address_score_with_flag(native_args)
    qualified_by_npi: dict[int, list[dict[str, Any]]] = {}
    fallback_floors_by_npi: dict[int, int] = {}
    for identity, addresses in state.addresses.items():
        floor = state.score_fallback_floors.get(identity)
        effective_min = floor if floor is not None else min_score
        qualified = qualify_provider_only_addresses(
            addresses,
            pre_score_addresses=state.pre_score_addresses.get(identity),
            policy=scope.provider_only.location_policy,
            is_pure_provider_only=scope.is_pure_provider_only,
            min_score=effective_min,
            score_explicit=is_score_explicit,
            npi=identity,
            allow_premise_collapse=can_collapse_batch,
        )
        qualified_by_npi[identity] = qualified
        if qualified and floor is not None:
            fallback_floors_by_npi[identity] = floor
    members = (
        frozenset(identity for identity in state.address_members if qualified_by_npi.get(identity))
        if requires_selected_address
        else state.address_members
    )
    return _NativeBatchState(
        state.details,
        qualified_by_npi,
        members,
        state.pre_score_addresses,
        fallback_floors_by_npi,
        is_po_qualified=True,
    )


def _batch_eligibility_args(native_args, requested_count):
    """Search the full finite batch before applying caller pagination."""
    args = RequestParameters(
        {
            name: list(field_values)
            for name, field_values in native_args.items()
            if name not in _SHAPE_KEYS | _PAGE_KEYS | {"include_sources", "include_evidence"}
        }
    )
    args.update(page=["1"], limit=[str(requested_count)], start=["0"], view=["card"])
    return args


def _uses_plan_batch_fast_path(remaining_keys, native_args, import_context, native_scope_preparer, session):
    return (
        remaining_keys in ({"plan_release_id"}, {"healthporta_plan_id"})
        and import_context is None
        and native_scope_preparer is None
        and npi.current_network_address_scope() is None
        and not is_strict_address_score(native_args)
        and session is not None
        and hasattr(session, "execute")
    )


async def _plan_release_batch_npis(session, found_npis, plan_release_id):
    """Intersect a finite batch directly with immutable plan membership."""
    plan_member_sql, plan_scope_params = await npi._plan_release_npi_scope(session, plan_release_id)
    if plan_member_sql is None:
        return sorted(found_npis)
    result = await session.execute(
        text(
            f"SELECT DISTINCT npi FROM ({plan_member_sql}) AS _plan_scope "
            "WHERE npi = ANY(:batch_plan_npis) ORDER BY npi"
        ),
        {**plan_scope_params, "batch_plan_npis": list(found_npis)},
    )
    matched_npi_set = {int(value) for value in result.scalars().all()}
    return [identity for identity in sorted(found_npis) if identity in matched_npi_set]


async def _batch_eligible_npis(
    request,
    native_args,
    import_context,
    requested,
    found_npis,
    session,
    *,
    witness_rows=None,
    native_scope_preparer=None,
):
    """Apply remaining provider filters and reject incomplete batch eligibility totals."""
    exact_npi = npi._normalize_exact_npi(native_args.get("npi"))
    if exact_npi is not None:
        found_npis = [identity for identity in found_npis if identity == exact_npi]
    if not found_npis:
        return []
    local_keys = _CONTROL_KEYS | {"address_key", "address_site_key"}
    remaining_keys = set(native_args) - local_keys - {"npi"}
    if _uses_plan_batch_fast_path(remaining_keys, native_args, import_context, native_scope_preparer, session):
        plan_selector = native_args.get("plan_release_id") or native_args.get("healthporta_plan_id")
        selected_npis = await _plan_release_batch_npis(session, found_npis, plan_selector)
    elif remaining_keys:
        args = _batch_eligibility_args(native_args, len(requested))
        reply = await npi.list_providers(
            request,
            native_args=args,
            import_context=import_context,
            native_npis=tuple(requested),
            native_scope_preparer=native_scope_preparer,
            session=session,
        )
        if reply.status != 200:
            raise CustomImportReadUnavailableError("native batch eligibility is unavailable")
        from api.custom_import_provider_http import _provider_payload

        page_payload = _provider_payload(reply.body)
        selected_npis = [int(provider["npi"]) for provider in page_payload["rows"]]
        if witness_rows is not None:
            witness_rows.update({int(provider["npi"]): provider for provider in page_payload["rows"]})
        if page_payload.get("total") != len(selected_npis) or page_payload.get("total_source") not in {
            None,
            "computed",
        }:
            raise CustomImportReadUnavailableError("native batch totals are unavailable")
    elif import_context is not None:
        selected_npis = await _imported_batch_npis(import_context, found_npis, session)
    else:
        selected_npis = sorted(found_npis)
    if native_args.get("order_by", "npi") not in {"npi", "relevance", ""}:
        raise InvalidUsage("order_by must be npi or relevance")
    if native_args.get("order_by") == "relevance" and not native_args.get("q"):
        raise InvalidUsage("order_by=relevance requires q")
    if len(selected_npis) != len(set(selected_npis)) or not set(selected_npis) <= set(found_npis):
        raise CustomImportReadUnavailableError("native batch identity is unavailable")
    return selected_npis


async def _imported_batch_npis(context, found, session):
    eligible = values(column("npi", String), name="native_batch_values").data(
        [(str(value).zfill(10),) for value in found]
    )
    imported = context.prepared.statement.subquery("batch_imported_values")
    statement = select(eligible.c.npi).select_from(
        eligible.outerjoin(imported, imported.c.entity_value == eligible.c.npi)
    )
    if context.require_match:
        statement = statement.where(imported.c.entity_value.is_not(None))
    elif getattr(context, "exclude_match", False):
        statement = statement.where(imported.c.entity_value.is_(None))
    order_absent_defaults = getattr(context.prepared, "order_absent_defaults", ())
    order_expressions = []
    if context.prepared.normalized_order_terms and not (order_absent_defaults and order_absent_defaults[0] is not None):
        order_expressions.append(imported.c.entity_value.is_(None).asc())
    for ordinal, term in enumerate(context.prepared.normalized_order_terms):
        expression = imported.c[f"sort_{ordinal}"]
        if ordinal < len(order_absent_defaults) and order_absent_defaults[ordinal] is False:
            coalesced = func.coalesce(expression, False)
            order_expressions.append(coalesced.asc() if term.direction == "asc" else coalesced.desc())
        else:
            order_expressions.append((expression.asc() if term.direction == "asc" else expression.desc()).nulls_last())
    result = await session.execute(statement.order_by(*order_expressions, eligible.c.npi.asc()))
    return [int(value) for value in result.scalars().all()]


def _qualify_batch_npi_addresses(
    identity: int,
    ranked: list[dict[str, Any]],
    pre_score_rows: Sequence[dict[str, Any]] | None,
    scope: Any,
    *,
    options_by_name: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Qualify provider-only batch addresses or collapse same-site office variants for one NPI."""
    if options_by_name["has_po_scope"]:
        if options_by_name.get("is_po_qualified"):
            return ranked
        fallback_floors = options_by_name.get("fallback_floors_by_npi") or {}
        floor = fallback_floors.get(identity)
        effective_min = floor if floor is not None else int(options_by_name["min_score"])
        return qualify_provider_only_addresses(
            ranked,
            pre_score_addresses=pre_score_rows,
            policy=scope.provider_only.location_policy,
            is_pure_provider_only=scope.is_pure_provider_only,
            min_score=effective_min,
            score_explicit=bool(options_by_name["is_score_explicit"]),
            npi=identity,
            allow_premise_collapse=bool(options_by_name["can_collapse_batch"]),
        )
    if not options_by_name["can_collapse"]:
        return ranked
    collapsed, _ = collapse_same_site_addresses(
        ranked,
        npi=identity,
        allow_specificity_fold=bool(options_by_name["can_fold_specificity"]),
        ambiguity_rows=pre_score_rows if pre_score_rows and len(pre_score_rows) != len(ranked) else None,
        is_ranked=True,
    )
    return collapsed


def _batch_address_selection(npis, state, params, native_args):
    """Select and qualify ranked batch addresses per NPI for flat or premise-grouped responses."""
    is_premise_grouping = native_args.get("address_grouping", "flat").strip().lower() == npi.ADDRESS_GROUPING_PREMISE
    scope = npi.current_network_address_scope()
    has_po_scope = bool(getattr(scope, "has_provider_only", False))
    can_collapse_batch = (
        not is_premise_grouping and not native_args.get("address_key") and not native_args.get("address_site_key")
    )
    min_score, is_score_explicit = parse_min_address_score_with_flag(native_args)
    has_insurance_filter = bool(
        native_args.get("has_insurance")
        or native_args.get("plan_network")
        or native_args.get("healthporta_plan_id")
        or native_args.get("plan_release_id")
    )
    options_by_name = {
        "has_po_scope": has_po_scope,
        "is_po_qualified": bool(getattr(state, "is_po_qualified", False)),
        "fallback_floors_by_npi": state.score_fallback_floors,
        "can_collapse_batch": can_collapse_batch,
        "can_collapse": can_collapse_batch and not has_po_scope,
        "min_score": min_score,
        "is_score_explicit": is_score_explicit,
        "can_fold_specificity": can_fold_site_specificity(
            scope,
            min_address_sources=parse_min_address_sources(native_args),
            has_insurance_filter=has_insurance_filter,
        ),
    }
    groups_by_npi, addresses_by_npi, ranked_by_npi = {}, {}, {}
    for identity in npis:
        ranked = _qualify_batch_npi_addresses(
            identity,
            state.addresses[identity],
            state.pre_score_addresses.get(identity),
            scope,
            options_by_name=options_by_name,
        )
        ranked_by_npi[identity] = ranked
        if is_premise_grouping:
            complete = npi._group_provider_locations_by_premise(ranked)
            selected = complete[params["address_offset"] : params["address_offset"] + params["address_limit"]]
            groups_by_npi[identity] = (complete, selected)
            addresses_by_npi[identity] = [
                member for group in selected for member in group["members"][: npi.NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT]
            ]
        else:
            addresses_by_npi[identity] = (
                ranked[params["address_offset"] : params["address_offset"] + params["address_limit"]]
                if params["address_limit"]
                else ranked
            )
    return addresses_by_npi, groups_by_npi, ranked_by_npi


def _collect_batch_merged_office_keys(
    npis: Sequence[int],
    selected_addresses_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
) -> dict[tuple[int, str], tuple[str, ...]]:
    merged_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for identity in npis:
        merged_by_office.update(
            extract_merged_office_address_keys(selected_addresses_by_npi.get(identity, ()), default_npi=identity)
        )
    return merged_by_office


def _collect_batch_promoted_office_bindings(
    npis: Sequence[int],
    selected_addresses_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
) -> tuple[dict[tuple[int, str], tuple[str, ...]], dict[tuple[int, str], tuple[str, ...]]]:
    promoted_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    locations_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for identity in npis:
        selected = selected_addresses_by_npi.get(identity, ())
        promoted_by_office.update(extract_promoted_office_members(selected, default_npi=identity))
        locations_by_office.update(extract_promoted_office_locations(selected, default_npi=identity))
    return promoted_by_office, locations_by_office


async def _promote_batch_ranked_addresses(
    npis: Sequence[int],
    ranked_by_npi: dict[int, list[dict[str, Any]]],
    *,
    session: Any,
    min_score: int,
    fallback_floors_by_npi: Mapping[int, int] | None = None,
    can_promote: bool,
) -> dict[int, list[dict[str, Any]]]:
    scope = npi.current_network_address_scope()
    if not can_promote or session is None or not is_eligible_promotion_scope(scope):
        return ranked_by_npi
    floors_by_npi = {identity: int((fallback_floors_by_npi or {}).get(identity, min_score)) for identity in npis}
    return await promote_network_addresses_map(
        session,
        {identity: ranked_by_npi[identity] for identity in npis},
        scope=scope,
        min_score=floors_by_npi,
        dedupe_and_rank=lambda candidates: npi._rank_provider_locations(npi._dedupe_addresses_by_key(candidates)),
        apply_statuses=lambda rows: npi._apply_location_statuses(rows, session=session, use_request_session=True),
    )


def _is_batch_flat_promotion_eligible(native_args: Mapping[str, Any]) -> bool:
    return (
        native_args.get("view") != "card"
        and native_args.get("address_grouping", "flat").strip().lower() != npi.ADDRESS_GROUPING_PREMISE
        and not native_args.get("address_key")
        and not native_args.get("address_site_key")
        and not native_args.get("phone")
        and not parse_min_address_sources(native_args)
        and not any(
            native_args.get(key) for key in ("has_insurance", "plan_network", "healthporta_plan_id", "plan_release_id")
        )
    )


async def _promote_native_batch_selection(
    npis: Sequence[int],
    selected_by_npi: dict[int, list[dict[str, Any]]],
    ranked_by_npi: dict[int, list[dict[str, Any]]],
    *,
    state: _NativeBatchState,
    params: Mapping[str, Any],
    native_args: Mapping[str, Any],
    session: Any,
) -> tuple[dict[int, list[dict[str, Any]]], dict[int, list[dict[str, Any]]]]:
    if not _is_batch_flat_promotion_eligible(native_args):
        return selected_by_npi, ranked_by_npi
    min_score, _ = parse_min_address_score_with_flag(native_args)
    promoted_ranked_by_npi = await _promote_batch_ranked_addresses(
        npis,
        ranked_by_npi,
        session=session,
        min_score=min_score,
        fallback_floors_by_npi=state.score_fallback_floors,
        can_promote=True,
    )
    if promoted_ranked_by_npi is ranked_by_npi:
        return selected_by_npi, ranked_by_npi
    address_limit = params["address_limit"]
    address_offset = params["address_offset"]
    promoted_selected_by_npi = {
        identity: (
            promoted_ranked_by_npi[identity][address_offset : address_offset + address_limit]
            if address_limit
            else promoted_ranked_by_npi[identity]
        )
        for identity in npis
    }
    return promoted_selected_by_npi, promoted_ranked_by_npi


def _build_native_batch_item(
    identity: int,
    *,
    state: _NativeBatchState,
    maps: tuple[Mapping[int, Any], Mapping[int, Any], Mapping[int, Any], Mapping[int, Any], Mapping[int, Any]],
    params: Mapping[str, Any],
    native_args: Mapping[str, Any],
    include_chain: bool,
    witness_rows: Mapping[int, Any] | None,
) -> dict[str, Any]:
    ranked_by_npi, hydrated_by_npi, groups_by_npi, names_by_npi, enrichment_by_npi = maps
    provider_item, was_found = npi._npi_batch_provider_result(
        identity,
        state.details.get(identity),
        ranked_by_npi[identity],
        hydrated_by_npi[identity],
        names_by_npi.get(identity, ()),
        enrichment_by_npi.get(identity),
        params,
        **({"authorized_without_addresses": True} if identity in state.address_members else {}),
    )
    if not was_found:
        raise CustomImportReadUnavailableError("native batch provider is unavailable")
    provider_by_field = provider_item["provider"]
    provider_by_field["provider_enrichment"]["ffs_visibility"] = npi._provider_enrichment_visibility(
        enrichment_by_npi.get(identity), include_chain=include_chain
    )
    if identity in groups_by_npi:
        _apply_premise_groups(provider_by_field, groups_by_npi[identity], hydrated_by_npi[identity], params)
    apply_score_fallback_meta(
        provider_by_field, state.score_fallback_floors.get(identity) if ranked_by_npi[identity] else None
    )
    if native_args.get("view") == "card":
        first_address = hydrated_by_npi[identity][0] if hydrated_by_npi[identity] else {}
        card_by_field = (
            dict(witness_rows[identity])
            if witness_rows and identity in witness_rows
            else npi._provider_card_from_mapping({**provider_by_field, **first_address, "npi": identity})
        )
        apply_score_fallback_meta(card_by_field, state.score_fallback_floors.get(identity))
        provider_item["provider"] = card_by_field
    return provider_item


async def _hydrate_native_batch(npis, state, params, native_args, session, *, witness_rows=None):
    """Hydrate selected native batch addresses, apply promotion bindings, and project metadata."""
    if not npis:
        return []
    selected_by_npi, groups_by_npi, ranked_by_npi = _batch_address_selection(npis, state, params, native_args)
    selected_by_npi, ranked_by_npi = await _promote_native_batch_selection(
        npis, selected_by_npi, ranked_by_npi, state=state, params=params, native_args=native_args, session=session
    )
    hydrated_by_npi = await npi._hydrate_npi_batch_addresses(
        npis,
        selected_by_npi,
        address_limit=0,
        address_offset=0,
        include_sources=params["include_sources"],
        include_evidence=params["include_evidence"],
        session=session,
    )
    office_bindings = (
        _collect_batch_merged_office_keys(npis, hydrated_by_npi),
        *_collect_batch_promoted_office_bindings(npis, hydrated_by_npi),
    )
    names_by_npi = await npi._fetch_other_names_map(npis, session=session)
    include_chain = npi._include_chain_provider_enrichment(native_args.get("show"))
    enrichment_by_npi = await npi._fetch_provider_enrichment_summary_map(
        npis, include_chain=include_chain, session=session
    )
    item_maps = (ranked_by_npi, hydrated_by_npi, groups_by_npi, names_by_npi, enrichment_by_npi)
    provider_items = [
        _build_native_batch_item(
            identity,
            state=state,
            maps=item_maps,
            params=params,
            native_args=native_args,
            include_chain=include_chain,
            witness_rows=witness_rows,
        )
        for identity in npis
    ]
    if native_args.get("view") != "card":
        await _project_batch_provider_metadata(provider_items, params, session, office_bindings=office_bindings)
    return provider_items


async def _project_batch_provider_metadata(items, params, session, *, office_bindings=(None, None, None)):
    """Project successful providers once without changing per-item absence or legacy reads."""
    merged_keys, promoted_members, promoted_locations = office_bindings
    successful_items = [item for item in items if item["status"] == 200]
    project_options_by_name: dict[str, Any] = {
        "session": session,
        "include_sources": params["include_sources"],
        "include_evidence": params["include_evidence"],
    }
    if merged_keys:
        project_options_by_name["merged_address_keys_by_office"] = merged_keys
    provider_rows = await project_with_promoted_bindings(
        [item["provider"] for item in successful_items],
        project_fn=npi._project_provider_network_metadata,
        project_options_by_name=project_options_by_name,
        promoted_members=promoted_members,
        promoted_locations=promoted_locations,
    )
    for item_by_field, provider_by_field in zip(successful_items, provider_rows, strict=True):
        item_by_field["provider"] = provider_by_field


def _apply_premise_groups(provider, groups, hydrated, params):
    complete, selected = groups
    response_groups = []
    cursor = 0
    for group in selected:
        returned = min(len(group["members"]), npi.NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT)
        members = [
            npi._finalize_public_provider_address(
                dict(address),
                include_sources=params["include_sources"],
                include_evidence=params["include_evidence"],
                suppress_conflicting_site_key=True,
            )
            for address in hydrated[cursor : cursor + returned]
        ]
        cursor += returned
        response_groups.append(
            {
                **{name: field_value for name, field_value in group.items() if name != "members"},
                "members": members,
                "member_pagination": npi._member_pagination(len(group["members"]), len(members)),
            }
        )
    provider.pop("address_list", None)
    provider.pop("address_pagination", None)
    provider.update(
        address_grouping=npi.ADDRESS_GROUPING_PREMISE,
        address_groups=response_groups,
        address_group_pagination=npi._address_group_pagination(
            limit=params["address_limit"],
            offset=params["address_offset"],
            returned=len(response_groups),
            total=len(complete),
        ),
    )


def normalize_batch_npis(raw_npis: Any) -> list[int]:
    """Validate and normalize the ordered NPI list."""
    if not isinstance(raw_npis, list) or not 1 <= len(raw_npis) <= npi.NPI_BATCH_MAX_SIZE:
        raise InvalidUsage(f"npis must contain between 1 and {npi.NPI_BATCH_MAX_SIZE} values")
    normalized_npis: list[int] = []
    for raw_npi in raw_npis:
        if isinstance(raw_npi, bool):
            npi_text = ""
        elif isinstance(raw_npi, (str, int)):
            npi_text = str(raw_npi).strip()
        else:
            npi_text = ""
        if len(npi_text) != 10 or not npi_text.isascii() or (not npi_text.isdigit()):
            raise InvalidUsage("each npi must be a 10-digit numeric value")
        normalized_npis.append(int(npi_text))
    if len(set(normalized_npis)) != len(normalized_npis):
        raise InvalidUsage("npis must be unique")
    return normalized_npis


def _optional_batch_filter_fields(raw_body: Mapping[str, Any]) -> dict[str, Any]:
    fields_by_name: dict[str, Any] = {}
    if "min_address_sources" in raw_body:
        fields_by_name["min_address_sources"] = npi._bounded_npi_batch_integer(
            raw_body, "min_address_sources", default=0, minimum=0, maximum=2147483647
        )
    if "min_address_score" in raw_body:
        fields_by_name["min_address_score"] = npi._bounded_npi_batch_integer(
            raw_body, "min_address_score", default=0, minimum=0, maximum=100
        )
    if "strict_address_score" in raw_body:
        fields_by_name["strict_address_score"] = is_strict_address_score(raw_body)
    if "include_telehealth" in raw_body:
        fields_by_name["include_telehealth"] = is_batch_json_telehealth_included(raw_body)
    return fields_by_name


def normalize_native_batch_request(raw_body: Any) -> dict[str, Any]:
    """Validate the bounded, shared-option provider batch contract."""
    if not isinstance(raw_body, Mapping):
        raise InvalidUsage("request body must be a JSON object")
    allowed_fields = {
        "min_address_sources",
        "min_address_score",
        "strict_address_score",
        "include_telehealth",
        "npis",
        "address_limit",
        "address_offset",
        "include_sources",
        "include_evidence",
    }
    unknown_fields = sorted(set(raw_body) - allowed_fields)
    if unknown_fields:
        raise InvalidUsage(f"unsupported batch field: {unknown_fields[0]}")
    address_limit = raw_body.get("address_limit", npi.NPI_BATCH_ADDRESS_DEFAULT_LIMIT)
    if isinstance(address_limit, str) and address_limit.strip().lower() == "all":
        address_limit = 0
    return {
        **_optional_batch_filter_fields(raw_body),
        "npis": npi._normalize_npi_batch_npis(raw_body.get("npis")),
        "address_limit": npi._bounded_npi_batch_integer(
            {"address_limit": address_limit},
            "address_limit",
            default=npi.NPI_BATCH_ADDRESS_DEFAULT_LIMIT,
            minimum=0,
            maximum=npi.NPI_BATCH_ADDRESS_MAX_LIMIT,
        ),
        "address_offset": npi._bounded_npi_batch_integer(
            raw_body, "address_offset", default=0, minimum=0, maximum=1_000_000
        ),
        **npi._npi_batch_boolean_map(raw_body),
    }


def _collapse_batch_ranked_map(
    npis: Sequence[int],
    ranked_addresses_by_npi: dict[int, list[dict[str, Any]]],
    *,
    min_address_sources: int = 0,
    min_address_score: int = 45,
    is_score_explicit: bool = False,
    pre_score_by_npi: Mapping[int, Sequence[dict[str, Any]]] | None = None,
    fallback_floors_by_npi: Mapping[int, int] | None = None,
) -> dict[int, list[dict[str, Any]]]:
    """Collapse flat batch addresses per site, applying location qualification for provider-only scopes."""
    scope = npi.current_network_address_scope()
    if getattr(scope, "has_provider_only", False):
        floors_map = fallback_floors_by_npi or {}
        return {
            identity: qualify_provider_only_addresses(
                ranked_addresses_by_npi[identity],
                pre_score_addresses=pre_score_by_npi.get(identity) if pre_score_by_npi else None,
                policy=scope.provider_only.location_policy,
                is_pure_provider_only=scope.is_pure_provider_only,
                min_score=(floor if (floor := floors_map.get(identity)) is not None else min_address_score),
                score_explicit=is_score_explicit,
                npi=identity,
                allow_premise_collapse=True,
            )
            for identity in npis
        }
    can_fold_specificity = can_fold_site_specificity(scope, min_address_sources=min_address_sources)
    return {
        identity: collapse_same_site_addresses(
            ranked_addresses_by_npi[identity],
            npi=identity,
            allow_specificity_fold=can_fold_specificity,
            ambiguity_rows=(
                pre_score_rows
                if pre_score_by_npi
                and (pre_score_rows := pre_score_by_npi.get(identity))
                and len(pre_score_rows) != len(ranked_addresses_by_npi[identity])
                else None
            ),
            is_ranked=True,
        )[0]
        for identity in npis
    }


def _assemble_batch_items(
    npis: Sequence[int],
    batch_params: Mapping[str, Any],
    maps_by_npi: tuple[Mapping[int, Any], Mapping[int, Any], Mapping[int, Any], Mapping[int, Any], Mapping[int, Any]],
    member_npis: set[int],
    fallback_floors_by_npi: Mapping[int, int],
) -> tuple[list[dict[str, Any]], int]:
    detail_by_npi, ranked_by_npi, selected_by_npi, other_names_by_npi, enrichment_by_npi = maps_by_npi
    response_items: list[dict[str, Any]] = []
    found_count = 0
    for identity in npis:
        member_kwargs = {"authorized_without_addresses": True} if identity in member_npis else {}
        provider_result_map, was_found = npi._npi_batch_provider_result(
            identity,
            detail_by_npi.get(identity),
            ranked_by_npi[identity],
            selected_by_npi[identity],
            other_names_by_npi.get(identity, []),
            enrichment_by_npi.get(identity),
            batch_params,
            **member_kwargs,
        )
        if was_found:
            applied_floor = fallback_floors_by_npi.get(identity) if ranked_by_npi[identity] else None
            apply_score_fallback_meta(provider_result_map["provider"], applied_floor)
        response_items.append(provider_result_map)
        found_count += int(was_found)
    return response_items, found_count


async def _rank_and_promote_batch_addresses(
    npis: Sequence[int],
    batch_params: Mapping[str, Any],
    member_npis: set[int],
    *,
    session: Any,
) -> tuple[dict[int, list[dict[str, Any]]], dict[int, int]]:
    """Rank, collapse, and canonically promote candidate addresses for a native batch request."""
    minimum = batch_params.get("min_address_sources", 0)
    min_score, is_score_explicit = parse_min_address_score_with_flag(batch_params)
    include_telehealth = is_telehealth_included(batch_params)
    filter_options = _build_batch_filter_options(
        minimum,
        min_score,
        member_npis,
        is_score_explicit=is_score_explicit,
        is_strict_score=bool(batch_params.get("strict_address_score", False)),
        include_telehealth=include_telehealth,
    )
    rank_kwargs_by_name: dict[str, Any] = {"filter_options": filter_options} if filter_options is not None else {}
    ranked_raw_by_npi, pre_score_by_npi, fallback_floors_by_npi = await _rank_batch_capturing_pre_score(
        npis, session=session, use_request_session=session is not None, **rank_kwargs_by_name
    )
    collapsed_by_npi = _collapse_batch_ranked_map(
        npis,
        ranked_raw_by_npi,
        min_address_sources=minimum,
        min_address_score=min_score,
        is_score_explicit=is_score_explicit,
        pre_score_by_npi=pre_score_by_npi,
        fallback_floors_by_npi=fallback_floors_by_npi,
    )
    promoted_by_npi = await _promote_batch_ranked_addresses(
        npis,
        collapsed_by_npi,
        session=session,
        min_score=min_score,
        fallback_floors_by_npi=fallback_floors_by_npi,
        can_promote=not minimum,
    )
    return promoted_by_npi, fallback_floors_by_npi


async def build_native_batch_payload(
    batch_params: Mapping[str, Any],
    *,
    session: Any = None,
) -> dict[str, Any]:
    """Assemble ordered provider summaries with set-based database reads."""
    npis = list(batch_params["npis"])
    minimum = batch_params.get("min_address_sources", 0)
    detail_by_npi = await npi._build_npi_identity_details_map(npis, session=session)
    member_npis = set(await _verified_po_batch_members(npis, detail_by_npi, session))
    ranked_addresses_by_npi, fallback_floors_by_npi = await _rank_and_promote_batch_addresses(
        npis, batch_params, member_npis, session=session
    )
    selected_addresses_by_npi = await npi._hydrate_npi_batch_addresses(
        npis,
        ranked_addresses_by_npi,
        address_limit=int(batch_params["address_limit"]),
        address_offset=int(batch_params["address_offset"]),
        include_sources=bool(batch_params["include_sources"]),
        include_evidence=bool(batch_params["include_evidence"]),
        session=session,
    )
    office_bindings = (
        _collect_batch_merged_office_keys(npis, selected_addresses_by_npi),
        *_collect_batch_promoted_office_bindings(npis, selected_addresses_by_npi),
    )
    other_names_by_npi = await npi._fetch_other_names_map(npis, session=session)
    enrichment_by_npi = await npi._fetch_provider_enrichment_summary_map(npis, session=session)
    response_items, found_count = _assemble_batch_items(
        npis,
        batch_params,
        (detail_by_npi, ranked_addresses_by_npi, selected_addresses_by_npi, other_names_by_npi, enrichment_by_npi),
        member_npis,
        fallback_floors_by_npi,
    )
    await _project_batch_provider_metadata(response_items, batch_params, session, office_bindings=office_bindings)
    if minimum:
        response_items = npi._without_uncounted_postal_addresses(response_items)
    return {"items": response_items, "requested": len(npis), "found": found_count, "not_found": len(npis) - found_count}


def _has_batch_score_fallback(batch_payload: Mapping[str, Any]) -> bool:
    return any(
        isinstance(entry.get("provider"), Mapping) and entry["provider"].get("address_score_fallback_applied") is True
        for entry in (batch_payload.get("items") or ())
        if isinstance(entry, Mapping)
    )


def _strip_batch_body_selectors(raw_body: Any) -> Any:
    if not isinstance(raw_body, Mapping):
        return raw_body
    excluded_keys = {"native_query"} | set(ALL_PLAN_SCOPE_PARAM_NAMES)
    return {name: value for name, value in raw_body.items() if name not in excluded_keys}


def _require_internal_batch_release_boundary(request: Any, raw_body: Any, native_query: Any) -> None:
    has_raw_release = any(
        isinstance(container, Mapping) and any(key in container for key in PLAN_RELEASE_PARAM_NAMES)
        for container in (raw_body, native_query)
    )
    if not has_raw_release:
        return
    headers = getattr(request, "headers", None)
    getall_fn = getattr(headers, "getall", None)
    if callable(getall_fn) and getall_fn(PLAN_RELEASE_READ_BOUNDARY_HEADER, []) != ["internal"]:
        raise Forbidden("raw plan release selectors require the internal read listener")


@provider_directory_snapshot_read
async def serve_native_batch(request, *, session=None):
    """Return up to 100 provider summaries from one bounded database pipeline."""
    started = time.monotonic()
    request_body = request.json
    has_native_query = isinstance(request_body, Mapping) and "native_query" in request_body
    native_query = request_body.get("native_query") if has_native_query else None
    _require_internal_batch_release_boundary(request, request_body, native_query)
    plan_scope = extract_batch_plan_scope(getattr(request, "args", None), request_body, native_query)
    if plan_scope is not None and npi.current_network_address_scope() is not None:
        raise InvalidUsage("plan_release_id cannot be combined with network_ids")
    batch_params = npi._normalize_npi_batch_request(_strip_batch_body_selectors(request_body))
    if has_native_query or plan_scope is not None:
        native_args = parse_native_batch_query(native_query) if has_native_query else RequestParameters()
        if plan_scope is not None:
            for selector_key in ALL_PLAN_SCOPE_PARAM_NAMES:
                native_args.pop(selector_key, None)
            native_args[canonical_plan_scope_key(plan_scope)] = [plan_scope]
        batch_payload = await read_native_batch(request, batch_params, native_args=native_args, session=session)
        if not has_native_query:
            batch_payload.pop("pagination", None)
    else:
        batch_payload = await npi._build_npi_batch_payload(batch_params, session=session)
    batch_payload["meta"] = {
        "elapsed_ms": round((time.monotonic() - started) * 1000.0, 2),
        "max_batch_size": npi.NPI_BATCH_MAX_SIZE,
        "view": "summary",
    }
    from api.custom_network_read_scope import custom_batch_cache_headers

    headers_by_name = with_score_fallback_header(
        custom_batch_cache_headers(request, plan_scope),
        is_fallback_applied=_has_batch_score_fallback(batch_payload),
    )
    return response.json(batch_payload, default=str, headers=headers_by_name)


def native_batch_dba_names(
    provider_detail_map: Mapping[str, Any],
    other_names: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Retain reported DBA names before falling back to explicit alias records."""
    existing_dba_names = [name for name in (provider_detail_map.get("do_business_as") or []) if name]
    if existing_dba_names:
        return list(dict.fromkeys(existing_dba_names))
    return list(
        dict.fromkeys(
            entry.get("other_provider_identifier")
            for entry in other_names
            if entry.get("other_provider_identifier_type_code") == "3" and entry.get("other_provider_identifier")
        )
    )
