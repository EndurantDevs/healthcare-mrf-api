# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider detail endpoint execution, caching, authorization, and response shaping."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import sanic.exceptions

from api.npi import npi_endpoint
from api.npi.detail_geocode import (
    DetailGeocodeContext,
    DetailRequestOptions,
    make_update_addr_coordinates,
    update_detail_address,
)


@dataclass
class _DetailAddressWindow:
    addresses: list[dict[str, Any]]
    address_total: int
    all_group_specs: list[dict[str, Any]]
    selected_group_specs: list[dict[str, Any]]
    score_fallback_floor: int | None
    page_merged_keys: Any
    page_promoted_members: Any
    page_promoted_locations: Any


@dataclass
class _DetailSnapshotBundle:
    cached_response: Any = None
    is_response_cache_enabled: bool = False
    cache_key: str = ""
    provider_detail_by_field: dict[str, Any] | None = None
    profile_record: dict[str, Any] | None = None
    window: _DetailAddressWindow | None = None
    other_names: list[dict[str, Any]] | None = None
    enrichment_payload: dict[str, Any] | None = None


def _parse_detail_address_limit(args: Any, address_grouping: str) -> int | None:
    ep = npi_endpoint()
    raw_address_limit = args.get("address_limit")
    if address_grouping == ep.ADDRESS_GROUPING_PREMISE:
        premise_limit_error = (
            f"address_limit must be between 1 and {ep.NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT} for premise grouping"
        )
        normalized_group_limit = str(raw_address_limit or "").strip().lower()
        if normalized_group_limit in ("all", "0", "-1"):
            raise sanic.exceptions.InvalidUsage(premise_limit_error)
        try:
            address_limit = (
                ep.NPI_DETAIL_ADDRESS_GROUP_DEFAULT_LIMIT if not normalized_group_limit else int(normalized_group_limit)
            )
        except (TypeError, ValueError) as exc:
            raise sanic.exceptions.InvalidUsage(premise_limit_error) from exc
        if not 1 <= address_limit <= ep.NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT:
            raise sanic.exceptions.InvalidUsage(premise_limit_error)
        return address_limit
    if raw_address_limit is None or str(raw_address_limit).strip() == "":
        return ep.NPI_DETAIL_ADDRESS_DEFAULT_LIMIT
    if str(raw_address_limit).strip().lower() in ("all", "0", "-1"):
        return None
    try:
        return max(1, min(int(raw_address_limit), ep.NPI_DETAIL_ADDRESS_MAX_LIMIT))
    except TypeError, ValueError:
        return ep.NPI_DETAIL_ADDRESS_DEFAULT_LIMIT


def _parse_detail_grouping_and_keys(args: Any) -> tuple[str, int | None, int, bool, str | None, str | None]:
    ep = npi_endpoint()
    address_grouping = str(args.get("address_grouping") or ep.ADDRESS_GROUPING_FLAT).strip().lower()
    if address_grouping not in ep.ADDRESS_GROUPING_VALUES:
        raise sanic.exceptions.InvalidUsage("address_grouping must be one of: flat, premise")
    address_limit = _parse_detail_address_limit(args, address_grouping)
    try:
        address_offset = max(int(args.get("address_offset") or 0), 0)
    except TypeError, ValueError:
        address_offset = 0
    include_address_total = ep._is_truthy_arg(args.get("include_address_total"), default=True)
    raw_address_key = args.get("address_key")
    raw_address_site_key = args.get("address_site_key")
    if address_grouping == ep.ADDRESS_GROUPING_PREMISE and (
        str(raw_address_key or "").strip() or str(raw_address_site_key or "").strip()
    ):
        raise sanic.exceptions.InvalidUsage("address_key and address_site_key are not supported with premise grouping")
    return (
        address_grouping,
        address_limit,
        address_offset,
        include_address_total,
        ep._normalize_uuid_key(raw_address_key, "address_key"),
        ep._normalize_uuid_key(raw_address_site_key, "address_site_key"),
    )


def _parse_detail_flags_and_view(args: Any, *, request: Any = None) -> dict[str, Any]:
    ep = npi_endpoint()
    minimum = ep.parse_min_address_sources(args)
    min_score, score_explicit = ep.parse_min_address_score_with_flag(args)
    is_strict_score = ep.is_strict_address_score(args)
    include_telehealth = ep.is_telehealth_included(args, request=request)
    network_scope = ep.current_network_address_scope()
    should_force_address_update = ep._is_truthy_arg(args.get("force_address_update"), default=False)
    include_sources = ep._is_truthy_arg(args.get("include_sources"), default=False)
    include_evidence = ep._is_truthy_arg(args.get("include_evidence"), default=False)
    include_profile = ep._is_truthy_arg(args.get("include_profile"), default=True)
    if ep._is_truthy_arg(args.get("debug"), default=False):
        include_sources = include_evidence = True
    include_extra_info = ep._is_truthy_arg(args.get("extra_info"), default=False)
    should_sync_geocode = ep._is_truthy_arg(
        args.get("sync_geocode"),
        default=network_scope is None
        and not ep.plan_scope_selection.has_plan_scope_args(args)
        and ep._is_detail_sync_geocode_enabled(),
    )
    plan_release_id = ep.plan_member_read.parse_detail_plan_release_id(
        args,
        network_scope,
        should_force_address_update=should_force_address_update,
        should_sync_geocode=should_sync_geocode,
    )
    should_lookup_stored_geocode = ep._is_truthy_arg(
        args.get("lookup_stored_geocode"),
        default=ep._is_detail_stored_geocode_enabled(),
    )
    return {
        "minimum": minimum,
        "min_score": min_score,
        "score_explicit": score_explicit,
        "is_strict_score": is_strict_score,
        "include_telehealth": include_telehealth,
        "network_scope": network_scope,
        "should_force_address_update": should_force_address_update,
        "include_sources": include_sources,
        "include_evidence": include_evidence,
        "include_profile": include_profile,
        "include_extra_info": include_extra_info,
        "should_sync_geocode": should_sync_geocode,
        "plan_release_id": plan_release_id,
        "should_lookup_stored_geocode": should_lookup_stored_geocode,
        "include_chain_enrichment": ep._include_chain_provider_enrichment(args.get("show")),
        "provider_enrichment_view": ep._normalize_provider_enrichment_view(args.get("view")),
    }


def _parse_detail_request(request: Any, npi: Any, *, native_args: Any = None) -> DetailRequestOptions:
    args = request.args if native_args is None else native_args
    flag_values = _parse_detail_flags_and_view(args, request=None if native_args is not None else request)
    address_grouping, address_limit, address_offset, include_address_total, address_key, address_site_key = (
        _parse_detail_grouping_and_keys(args)
    )
    return DetailRequestOptions(
        npi=int(npi),
        **flag_values,
        address_grouping=address_grouping,
        address_limit=address_limit,
        address_offset=address_offset,
        include_address_total=include_address_total,
        address_key=address_key,
        address_site_key=address_site_key,
    )


async def _fetch_detail_cache_identities(
    request_session: Any,
    options: DetailRequestOptions,
    directory_editions: Any,
) -> tuple[bool, str | None, str | None]:
    ep = npi_endpoint()
    is_enabled = bool(
        not options.should_force_address_update
        and ep._NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS > 0
        and ep._NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS > 0
    )
    if not is_enabled:
        return False, None, None
    try:
        async with ep.provider_read_savepoint(request_session):
            canonical_identity = await ep._npi_canonical_publication_identity(session=request_session)
            overlay_identity = (
                ep.directory_overlay_cache_identity(
                    await ep._provider_directory_address_overlay_serving_identity(session=request_session),
                    directory_editions,
                )
                if canonical_identity is not None
                else None
            )
        return bool(canonical_identity and overlay_identity), canonical_identity, overlay_identity
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        ep.logger.debug(
            "NPI response cache identity fetch failed for npi=%s; bypassing response cache: %s",
            options.npi,
            exc,
        )
        return False, None, None


async def _resolve_detail_cache_state(
    request_session: Any,
    options: DetailRequestOptions,
    directory_editions: Any,
    profile_record: dict[str, Any] | None,
) -> tuple[bool, str]:
    ep = npi_endpoint()
    is_enabled, canonical_identity, overlay_identity = await _fetch_detail_cache_identities(
        request_session, options, directory_editions
    )
    cache_key = ep._npi_detail_cache_key(
        ep._NpiDetailCacheIdentity(
            npi=options.npi,
            view=options.provider_enrichment_view,
            include_chain=options.include_chain_enrichment,
            extra_info=options.include_extra_info,
            sync_geocode=options.should_sync_geocode,
            lookup_stored_geocode=options.should_lookup_stored_geocode,
            include_sources=options.include_sources,
            include_evidence=options.include_evidence,
            include_profile=options.include_profile,
            profile_generation=(
                str(profile_record["profile"].get("generation_id"))
                if profile_record and isinstance(profile_record.get("profile"), Mapping)
                else None
            ),
            profile_serving_identity=(
                str(profile_record.get("_serving_identity"))
                if profile_record and profile_record.get("_serving_identity")
                else None
            ),
            address_overlay_serving_identity=overlay_identity,
            canonical_publication_identity=canonical_identity,
            address_limit=options.address_limit,
            address_offset=options.address_offset,
            include_address_total=options.include_address_total,
            address_key=options.address_key,
            address_site_key=options.address_site_key,
            address_grouping=options.address_grouping,
        )
    )
    if options.minimum:
        cache_key += f":min_address_sources={options.minimum}"
    if options.score_explicit:
        cache_key += f":min_address_score={options.min_score}"
    if options.is_strict_score:
        cache_key += ":strict_address_score=1"
    cache_key += f":include_telehealth={int(bool(options.include_telehealth))}"
    return is_enabled, cache_key


async def _load_base_detail_candidates(
    request_session: Any,
    options: DetailRequestOptions,
    initial_base_addresses: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None]:
    ep = npi_endpoint()
    overlay_addresses = (
        []
        if options.network_scope is not None or options.minimum
        else await ep._fetch_provider_directory_address_overlay(
            options.npi,
            address_key=options.address_key,
            address_site_key=options.address_site_key,
            session=request_session,
        )
    )
    base_candidates = list(
        await ep._fetch_npi_location_candidates(
            options.npi,
            address_key=options.address_key,
            address_site_key=options.address_site_key,
            session=request_session,
            **({"min_address_sources": options.minimum} if options.minimum else {}),
        )
    )
    promoted_exact_winner: dict[str, Any] | None = None
    if not base_candidates:
        base_candidates, promoted_exact_winner = await ep.office_promotion.resolve_exact_promoted_detail(
            options.npi,
            options.address_key,
            eligibility_and_score=(
                options.address_grouping == ep.ADDRESS_GROUPING_FLAT and not options.minimum,
                options.min_score,
                options.score_explicit,
            ),
            session=request_session,
            scope=options.network_scope,
            fetch_site_candidates=lambda site_key: ep._fetch_npi_location_candidates(
                options.npi, address_site_key=site_key, session=request_session
            ),
            dedupe_and_rank=lambda candidates: ep._rank_provider_locations(ep._dedupe_addresses_by_key(candidates)),
            apply_statuses=lambda status_rows: ep._apply_location_statuses(
                status_rows, session=request_session, use_request_session=True
            ),
        )
    base_candidates.extend(initial_base_addresses)
    if options.minimum:
        base_candidates = [
            address
            for address in base_candidates
            if type(address.get("source_count")) is int and address["source_count"] >= options.minimum
        ]
    await ep._apply_location_statuses(base_candidates, session=request_session, use_request_session=True)
    return base_candidates, overlay_addresses, promoted_exact_winner


def _filter_and_score_detail_addresses(
    options: DetailRequestOptions,
    base_candidates: list[dict[str, Any]],
    overlay_addresses: list[dict[str, Any]],
    promoted_exact_winner: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], int | None, bool]:
    ep = npi_endpoint()
    addresses = base_candidates + (overlay_addresses if options.network_scope is None else [])
    if options.address_key is not None and promoted_exact_winner is None:
        addresses = [
            address
            for address in addresses
            if isinstance(address, Mapping) and str(address.get("address_key") or "").lower() == options.address_key
        ]
    if options.address_site_key is not None:
        addresses = [
            address
            for address in addresses
            if isinstance(address, Mapping) and ep._is_address_site_key_match(address, options.address_site_key)
        ]
    if not options.include_extra_info:
        addresses = [address for address in addresses if ep._is_public_street_level_address(address)]
    addresses = ep._rank_provider_locations(ep._dedupe_addresses_by_key(addresses))
    pre_score_addresses = addresses
    had_pre_score_addresses = bool(addresses)
    addresses, score_fallback_floor = ep.apply_detail_telehealth_and_score_filter(
        addresses,
        options.min_score,
        include_telehealth=options.include_telehealth,
        explicit=options.score_explicit,
        strict=options.is_strict_score,
    )
    po_detail_flags = (
        options.address_grouping == ep.ADDRESS_GROUPING_FLAT
        and options.address_key is None
        and options.address_site_key is None,
        options.min_score,
        options.score_explicit,
        options.minimum,
        score_fallback_floor,
    )
    addresses, score_fallback_floor = ep.po_npi.finalize_detail_locations(
        addresses, pre_score_addresses, options.network_scope, options.npi, detail_flags=po_detail_flags
    )
    return addresses, score_fallback_floor, had_pre_score_addresses


async def _rank_and_authorize_detail_addresses(
    request_session: Any,
    options: DetailRequestOptions,
    base_candidates: list[dict[str, Any]],
    overlay_addresses: list[dict[str, Any]],
    promoted_exact_winner: dict[str, Any] | None,
    *,
    has_provider_identity: bool,
) -> tuple[list[dict[str, Any]], int | None]:
    ep = npi_endpoint()
    addresses, score_fallback_floor, had_pre_score_addresses = _filter_and_score_detail_addresses(
        options, base_candidates, overlay_addresses, promoted_exact_winner
    )
    addresses = await ep.office_promotion.promote_detail_addresses(
        options.npi,
        addresses,
        exact_target=(options.address_key, promoted_exact_winner),
        can_promote_flat=options.address_grouping == ep.ADDRESS_GROUPING_FLAT
        and options.address_key is None
        and options.address_site_key is None
        and not options.minimum,
        session=request_session,
        scope=options.network_scope,
        min_score=score_fallback_floor if score_fallback_floor is not None else options.min_score,
        callbacks=(
            lambda candidates: ep._rank_provider_locations(ep._dedupe_addresses_by_key(candidates)),
            lambda status_rows: ep._apply_location_statuses(
                status_rows, session=request_session, use_request_session=True
            ),
        ),
    )
    await _ensure_detail_authorized(
        request_session,
        options,
        addresses,
        had_pre_score_addresses=had_pre_score_addresses,
        has_provider_identity=has_provider_identity,
    )
    return addresses, score_fallback_floor


async def _ensure_detail_authorized(
    request_session: Any,
    options: DetailRequestOptions,
    addresses: Sequence[dict[str, Any]],
    *,
    had_pre_score_addresses: bool,
    has_provider_identity: bool,
) -> None:
    ep = npi_endpoint()
    has_authorized_address = (
        had_pre_score_addresses and (bool(options.min_score) or not options.include_telehealth) and not addresses
    )
    if (
        options.minimum
        and not addresses
        and not has_authorized_address
        and (
            options.network_scope is not None
            and options.network_scope.network_ids is not None
            or not has_provider_identity
        )
    ):
        has_authorized_address = any(
            options.include_extra_info or ep._is_public_street_level_address(address)
            for address in await ep._fetch_npi_location_candidates(
                options.npi,
                address_key=options.address_key,
                address_site_key=options.address_site_key,
                session=request_session,
            )
        )
    if not addresses and not has_authorized_address:
        has_authorized_address = await ep.po_npi.is_authorized_zero_address_po(
            options.network_scope,
            options.npi,
            request_session,
            is_profile_present=has_provider_identity,
            address_key=options.address_key,
            address_site_key=options.address_site_key,
        )
    if (
        not addresses
        and (options.network_scope and options.network_scope.network_ids is not None or not has_provider_identity)
        and not has_authorized_address
    ):
        raise sanic.exceptions.NotFound


async def _select_and_hydrate_detail_window(
    request_session: Any,
    options: DetailRequestOptions,
    addresses: list[dict[str, Any]],
    score_fallback_floor: int | None,
    promoted_exact_winner: dict[str, Any] | None,
) -> _DetailAddressWindow:
    ep = npi_endpoint()
    selected_group_specs: list[dict[str, Any]] = []
    if options.address_grouping == ep.ADDRESS_GROUPING_PREMISE:
        all_group_specs = ep._group_provider_locations_by_premise(addresses)
        selected_group_specs = all_group_specs[
            options.address_offset : options.address_offset + (options.address_limit or 0)
        ]
        selected_candidates = [
            member
            for group_spec in selected_group_specs
            for member in group_spec["members"][: ep.NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT]
        ]
    else:
        all_group_specs = []
        selected_candidates = (
            addresses
            if options.address_limit is None
            else addresses[options.address_offset : options.address_offset + options.address_limit]
        )
    page_merged_keys, page_promoted_members, page_promoted_locations = (
        ep.office_promotion.record_detail_office_bindings(
            selected_candidates,
            provider_npi=options.npi,
            is_flat=options.address_grouping == ep.ADDRESS_GROUPING_FLAT,
        )
    )
    hydrated_addresses = await ep._hydrate_selected_provider_locations(
        options.npi,
        selected_candidates,
        already_hydrated=False,
        include_sources=options.include_sources,
        include_evidence=options.include_evidence,
        address_key=None if promoted_exact_winner is not None else options.address_key,
        session=request_session,
    )
    if hydrated_addresses and (options.include_sources or options.include_evidence):
        await ep._attach_selected_address_source_details(
            hydrated_addresses,
            include_sources=options.include_sources,
            include_role_evidence=options.include_evidence,
            session=request_session,
        )
    return _DetailAddressWindow(
        addresses=hydrated_addresses,
        address_total=len(addresses),
        all_group_specs=all_group_specs,
        selected_group_specs=selected_group_specs,
        score_fallback_floor=score_fallback_floor,
        page_merged_keys=page_merged_keys,
        page_promoted_members=page_promoted_members,
        page_promoted_locations=page_promoted_locations,
    )


async def _fetch_detail_other_names_and_enrichment(
    request_session: Any,
    options: DetailRequestOptions,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    ep = npi_endpoint()
    fetch_provider_enrichment = (
        ep._fetch_provider_enrichment_summary_detail
        if options.provider_enrichment_view == "summary"
        else ep._fetch_provider_enrichment_detail
    )
    try:
        async with ep.provider_read_savepoint(request_session):
            other_names = await ep._fetch_other_names(options.npi, session=request_session)
            provider_enrichment_payload = await fetch_provider_enrichment(
                options.npi,
                include_chain=options.include_chain_enrichment,
                session=request_session,
            )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        ep.logger.debug("Provider enrichment detail fetch failed for npi=%s: %s", options.npi, exc)
        try:
            async with ep.provider_read_savepoint(request_session):
                other_names = await ep._fetch_other_names(options.npi, session=request_session)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as fallback_exc:
            ep.logger.debug("Provider other-names fallback fetch failed for npi=%s: %s", options.npi, fallback_exc)
            other_names = []
        provider_enrichment_payload = None
    return other_names, provider_enrichment_payload


def _attach_premise_detail_groups(
    provider_detail_by_field: dict[str, Any],
    options: DetailRequestOptions,
    window: _DetailAddressWindow,
    updated_addresses: Sequence[Any],
) -> None:
    ep = npi_endpoint()
    provider_detail_by_field.pop("address_list", None)
    provider_detail_by_field.pop("address_pagination", None)
    response_groups: list[dict[str, Any]] = []
    member_cursor = 0
    for group_spec in window.selected_group_specs:
        member_total = len(group_spec["members"])
        member_returned = min(member_total, ep.NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT)
        group_members = [
            ep._finalize_public_provider_address(
                dict(address),
                include_sources=options.include_sources,
                include_evidence=options.include_evidence,
                suppress_conflicting_site_key=True,
            )
            for address in updated_addresses[member_cursor : member_cursor + member_returned]
            if isinstance(address, dict)
        ]
        member_cursor += member_returned
        response_groups.append(
            {
                "group_key": group_spec["group_key"],
                "grouping_basis": group_spec["grouping_basis"],
                "address_site_key": group_spec["address_site_key"],
                "address_site_key_status": group_spec["address_site_key_status"],
                "members": group_members,
                "member_pagination": ep._member_pagination(member_total, len(group_members)),
            }
        )
    provider_detail_by_field["address_grouping"] = ep.ADDRESS_GROUPING_PREMISE
    provider_detail_by_field["address_groups"] = response_groups
    provider_detail_by_field["address_group_pagination"] = ep._address_group_pagination(
        limit=options.address_limit,
        offset=options.address_offset,
        returned=len(response_groups),
        total=len(window.all_group_specs),
    )


def _attach_detail_address_payload(
    provider_detail_by_field: dict[str, Any],
    options: DetailRequestOptions,
    window: _DetailAddressWindow,
    updated_addresses: Sequence[Any],
) -> None:
    ep = npi_endpoint()
    if options.address_grouping == ep.ADDRESS_GROUPING_PREMISE:
        _attach_premise_detail_groups(provider_detail_by_field, options, window, updated_addresses)
        return
    provider_detail_by_field["address_list"] = [
        ep._finalize_public_provider_address(
            dict(address),
            include_sources=options.include_sources,
            include_evidence=options.include_evidence,
        )
        for address in updated_addresses
        if isinstance(address, dict)
    ]
    returned = len(provider_detail_by_field["address_list"])
    effective_offset = options.address_offset if options.address_limit is not None else 0
    provider_detail_by_field["address_pagination"] = {
        "limit": options.address_limit,
        "offset": effective_offset,
        "returned": returned,
        "total": window.address_total if options.include_address_total else None,
        "has_more": bool(options.address_limit is not None and effective_offset + returned < window.address_total),
    }


def _attach_detail_metadata_fields(
    provider_detail_by_field: dict[str, Any],
    options: DetailRequestOptions,
    other_names: list[dict[str, Any]],
    enrichment_payload: dict[str, Any] | None,
    profile_record: dict[str, Any] | None,
) -> None:
    provider_detail_by_field["other_name_list"] = other_names
    existing_dba_names = [name for name in (provider_detail_by_field.get("do_business_as") or []) if name]
    if existing_dba_names:
        provider_detail_by_field["do_business_as"] = list(dict.fromkeys(existing_dba_names))
    else:
        candidates = [
            entry.get("other_provider_identifier")
            for entry in other_names
            if entry.get("other_provider_identifier_type_code") == "3" and entry.get("other_provider_identifier")
        ]
        provider_detail_by_field["do_business_as"] = list(dict.fromkeys(candidates)) if candidates else []
    if enrichment_payload is not None:
        provider_detail_by_field["provider_enrichment"] = enrichment_payload
    else:
        fallback_enrichment: dict[str, Any] = {"summary": None}
        if options.provider_enrichment_view == "full":
            fallback_enrichment["enrollments"] = {
                "ffs_public": [],
                "hospital": [],
                "hha": [],
                "hospice": [],
                "fqhc": [],
                "rhc": [],
                "snf": [],
            }
        else:
            fallback_enrichment["ffs_visibility"] = {
                "show_mode": "chain" if options.include_chain_enrichment else "default",
                "chain_hidden": False,
                "chain_enrollment_count": 0,
                "chain_enrollment_ids": [],
            }
        provider_detail_by_field["provider_enrichment"] = fallback_enrichment
    if options.include_profile and profile_record:
        provider_detail_by_field["provider_directory_profile"] = profile_record["profile"]
        if options.include_evidence and profile_record.get("evidence") is not None:
            provider_detail_by_field["provider_directory_profile_evidence"] = profile_record["evidence"]


async def _load_provider_detail_identity(
    request_session: Any,
    options: DetailRequestOptions,
    profile_record: dict[str, Any] | None,
) -> tuple[dict[str, Any], bool]:
    ep = npi_endpoint()
    detail_build_map: dict[str, Any] = {
        "address_limit": 0,
        "include_address_total": False,
        "address_key": options.address_key,
    }
    if request_session is not None:
        detail_build_map["session"] = request_session
    if options.include_sources or options.include_evidence:
        detail_build_map["include_sources"] = options.include_sources
        detail_build_map["include_evidence"] = options.include_evidence
    provider_detail_by_field = await ep._build_npi_details(options.npi, **detail_build_map)
    has_provider_detail = bool(provider_detail_by_field)
    if not has_provider_detail:
        provider_detail_by_field = {"npi": options.npi}
        if profile_record:
            provider_detail_by_field["provider_directory_profile"] = profile_record["profile"]
        if options.include_evidence and profile_record and profile_record.get("evidence") is not None:
            provider_detail_by_field["provider_directory_profile_evidence"] = profile_record["evidence"]
    provider_detail_by_field.pop("address_total", None)
    return provider_detail_by_field, has_provider_detail


async def _read_detail_snapshot(
    request_session: Any,
    options: DetailRequestOptions,
) -> _DetailSnapshotBundle:
    ep = npi_endpoint()
    await ep.plan_member_read.require_plan_release_member(request_session, options.npi, options.plan_release_id)
    directory_editions = await ep._named_directory_editions(request_session, ep._runtime_db_schema())
    profile_record: dict[str, Any] | None = None
    if options.include_profile:
        from api.provider_profile_network_read import read_detail_directory_profile

        profile_record = await read_detail_directory_profile(
            request_session, options.npi, include_evidence=options.include_evidence
        )
    is_cache_enabled, cache_key = await _resolve_detail_cache_state(
        request_session, options, directory_editions, profile_record
    )
    if is_cache_enabled:
        cached_body = ep._npi_detail_response_cache_get(cache_key)
        if cached_body is not None:
            return _DetailSnapshotBundle(
                cached_response=ep.plan_member_read.detail_cache_hit_response(cached_body, options.plan_release_id)
            )
    provider_detail_by_field, has_provider_detail = await _load_provider_detail_identity(
        request_session, options, profile_record
    )
    initial_base_addresses = list(provider_detail_by_field.get("address_list") or [])
    base_candidates, overlay_addresses, promoted_exact_winner = await _load_base_detail_candidates(
        request_session, options, initial_base_addresses
    )
    addresses, score_fallback_floor = await _rank_and_authorize_detail_addresses(
        request_session,
        options,
        base_candidates,
        overlay_addresses,
        promoted_exact_winner,
        has_provider_identity=bool(has_provider_detail or profile_record),
    )
    window = await _select_and_hydrate_detail_window(
        request_session, options, addresses, score_fallback_floor, promoted_exact_winner
    )
    other_names, enrichment_payload = await _fetch_detail_other_names_and_enrichment(request_session, options)
    return _DetailSnapshotBundle(
        is_response_cache_enabled=is_cache_enabled,
        cache_key=cache_key,
        provider_detail_by_field=provider_detail_by_field,
        profile_record=profile_record,
        window=window,
        other_names=other_names,
        enrichment_payload=enrichment_payload,
    )


def _finalize_detail_response(
    options: DetailRequestOptions,
    bundle: _DetailSnapshotBundle,
    updated_addresses: Sequence[Any],
) -> Any:
    ep = npi_endpoint()
    provider_detail = bundle.provider_detail_by_field
    window = bundle.window
    assert provider_detail is not None and window is not None
    _attach_detail_address_payload(provider_detail, options, window, updated_addresses)
    _attach_detail_metadata_fields(
        provider_detail, options, bundle.other_names or [], bundle.enrichment_payload, bundle.profile_record
    )
    if options.minimum:
        provider_detail = ep._without_uncounted_postal_addresses(provider_detail)
    ep.apply_score_fallback_meta(provider_detail, window.score_fallback_floor)
    ep._redact_internal_address_fields(provider_detail, derive_scores=False)
    response_body = ep.json.dumps(provider_detail, default=str, separators=(",", ":")).encode("utf-8")
    if bundle.is_response_cache_enabled and ep._is_npi_detail_response_cacheable(
        provider_detail,
        force_address_update=options.should_force_address_update,
        sync_geocode=options.should_sync_geocode,
    ):
        ep._npi_detail_response_cache_set(
            bundle.cache_key,
            response_body,
            window.page_merged_keys,
            promoted_members=window.page_promoted_members,
            promoted_locations=window.page_promoted_locations,
        )
    return ep.plan_member_read.detail_cache_hit_response(
        response_body, options.plan_release_id, is_fallback_applied=bool(window.score_fallback_floor)
    )


async def run_read_npi_detail(request: Any, npi: Any, *, native_args: Any = None) -> Any:
    """Assemble provider detail on the real request with optional normalized arguments."""
    ep = npi_endpoint()
    options = _parse_detail_request(request, npi, native_args=native_args)
    geocode_ctx = DetailGeocodeContext(
        request=request,
        options=options,
        db_schema=ep._runtime_db_schema(),
        is_address_archive_cutover=ep._ADDRESS_ARCHIVE_CUTOVER_ENABLED,
        archive_table_cache=SimpleNamespace(resolved=False, table_name=None),
        archive_table_lock=ep.asyncio.Lock(),
    )
    update_addr_coordinates = make_update_addr_coordinates(geocode_ctx)
    async with ep.provider_profile_read_snapshot(
        ep.db, ep._runtime_db_schema(), include_detail=True
    ) as request_session:
        geocode_ctx.request_session = request_session
        bundle = await _read_detail_snapshot(request_session, options)
        if bundle.cached_response is not None:
            return bundle.cached_response
    geocode_ctx.request_session = geocode_ctx.request_session if ep.has_reader_session(ep.db) else None
    window = bundle.window
    assert window is not None
    update_address_tasks = [
        update_detail_address(geocode_ctx, address, update_addr_coordinates) for address in window.addresses if address
    ]
    updated_addresses = list(await ep.gather_reader_calls(ep.db, *update_address_tasks)) if update_address_tasks else []
    return _finalize_detail_response(options, bundle, updated_addresses)
