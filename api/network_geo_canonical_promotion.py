# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Geo-page canonical office promotion (precomputed office_key and site fallback)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from api.network_canonical_office_promotion import (
    _PUBLIC_OFFICE_FLOOR,
    _apply_promoted_display_fields,
    _fetch_public_base_by_keys,
    _fetch_public_base_by_sites,
    _is_custom_origin,
    _is_public_base_street_row,
    _normalized_status,
    _plan_public_clusters_for_npi,
    _resolved_score,
    public_base_relation_sql,
)
from api.npi_address_alias_hydration import (
    PUBLIC_MERGED_ADDRESS_KEYS_FIELD,
    STATUS_RANK,
    _canonical_uuid,
    can_merge_status,
    resolved_row_npi,
)
from api.npi_address_score_helpers import _dedupe_keyed_addresses, _rank_provider_locations

StatusCallback = Callable[[list[dict[str, Any]]], Awaitable[Any]] | None


@dataclass(frozen=True, slots=True)
class _GeoPromotionBindings:
    """Mutable per-page office key, location bound, and promoted-member maps."""

    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]]
    allowed_lks_by_office: dict[tuple[int, str], tuple[str, ...]]
    promoted_members_by_office: dict[tuple[int, str], tuple[str, ...]]


@dataclass(frozen=True, slots=True)
class _GeoPromotionContext:
    """Request scope, score floor, and status callback shared across geo promotion passes."""

    scope: Any
    effective_floor: int
    apply_statuses: StatusCallback


def has_geo_site_promotion_candidates(provider_results: Sequence[Mapping[str, Any]]) -> bool:
    """Return True when a geo page has non-custom public street rows eligible for site-level promotion."""
    return any(
        isinstance(provider_row, dict)
        and not _is_custom_origin(provider_row)
        and _is_public_base_street_row(provider_row)
        and resolved_row_npi(provider_row) is not None
        for provider_row in provider_results
    )


def _rank_public_geo_candidates(public_rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Dedupe and rank fetched public base rows identically to Detail, Batch, and List."""
    deduped_rows, unkeyed_rows = _dedupe_keyed_addresses(public_rows)
    return _rank_provider_locations([*deduped_rows, *unkeyed_rows])


def _collect_geo_promotion_targets(
    provider_results: Sequence[dict[str, Any]],
) -> list[tuple[dict[str, Any], int, str, str]]:
    promotion_entries: list[tuple[dict[str, Any], int, str, str]] = []
    for provider_row in provider_results:
        if not isinstance(provider_row, dict) or _is_custom_origin(provider_row):
            continue
        raw_npi = resolved_row_npi(provider_row)
        shown_ak = _canonical_uuid(provider_row.get("address_key"))
        office_key = _canonical_uuid(provider_row.get("_geo_office_key"))
        if raw_npi is None or not shown_ak or not office_key or shown_ak == office_key:
            continue
        promotion_entries.append((provider_row, raw_npi, shown_ak, office_key))
    return promotion_entries


def _collect_geo_site_fallback_targets(
    provider_results: Sequence[dict[str, Any]],
    *,
    handled_rows: set[int],
) -> list[tuple[dict[str, Any], int, str, str]]:
    """Collect public street geo rows where precomputed office_key equaled address_key."""
    fallback_entries: list[tuple[dict[str, Any], int, str, str]] = []
    for provider_row in provider_results:
        if (
            id(provider_row) in handled_rows
            or not isinstance(provider_row, dict)
            or _is_custom_origin(provider_row)
            or not _is_public_base_street_row(provider_row)
        ):
            continue
        raw_npi = resolved_row_npi(provider_row)
        shown_ak = _canonical_uuid(provider_row.get("address_key"))
        site_key = _canonical_uuid(provider_row.get("premise_key") or provider_row.get("address_site_key"))
        if raw_npi is None or not shown_ak or not site_key:
            continue
        fallback_entries.append((provider_row, raw_npi, shown_ak, site_key))
    return fallback_entries


def _peek_geo_matched_keys(
    provider_row: Mapping[str, Any],
    provider_npi: int,
    shown_ak: str,
    merged_keys_by_office: Mapping[tuple[int, str], tuple[str, ...]],
) -> tuple[str, ...]:
    prior_merged = merged_keys_by_office.get((provider_npi, shown_ak))
    if prior_merged is None:
        raw_public = provider_row.get(PUBLIC_MERGED_ADDRESS_KEYS_FIELD)
        prior_merged = tuple(raw_public) if isinstance(raw_public, (list, tuple)) and raw_public else (shown_ak,)
    return tuple(dict.fromkeys(ak for raw in prior_merged if (ak := _canonical_uuid(raw))))


def _resolved_geo_matched_keys(
    provider_row: Mapping[str, Any],
    provider_npi: int,
    shown_ak: str,
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]],
) -> tuple[str, ...]:
    matched_aks = _peek_geo_matched_keys(provider_row, provider_npi, shown_ak, merged_keys_by_office)
    merged_keys_by_office.pop((provider_npi, shown_ak), None)
    return matched_aks


def _apply_geo_promotion_to_row(
    provider_row: dict[str, Any],
    winner_map: Mapping[str, Any],
    *,
    office_identity: tuple[int, str, str],
    matched_aks: tuple[str, ...],
    bindings: _GeoPromotionBindings,
) -> None:
    """Mutate one geo row in place to its promoted canonical office and bind verified members."""
    provider_npi, shown_ak, canonical_ak = office_identity
    _apply_promoted_display_fields(
        provider_row,
        winner_map,
        (dict(provider_row),),
        canonical_ak=canonical_ak,
        matched_aks=matched_aks,
        preserve_geo_distance=True,
    )
    bindings.merged_keys_by_office[(provider_npi, canonical_ak)] = (
        canonical_ak,
        *(ak for ak in matched_aks if ak != canonical_ak),
    )
    bindings.promoted_members_by_office[(provider_npi, canonical_ak)] = matched_aks
    raw_loc = str(provider_row.get("_geo_location_key") or provider_row.get("location_key") or "").strip()
    if raw_loc and (provider_npi, shown_ak) not in bindings.allowed_lks_by_office:
        bindings.allowed_lks_by_office[(provider_npi, shown_ak)] = (raw_loc,)


def _page_claimed_offices(provider_results: Sequence[Mapping[str, Any]]) -> set[tuple[int, str]]:
    claimed_offices: set[tuple[int, str]] = set()
    for provider_row in provider_results:
        if not isinstance(provider_row, Mapping):
            continue
        raw_npi = resolved_row_npi(provider_row)
        shown_ak = _canonical_uuid(provider_row.get("address_key"))
        if raw_npi is not None and shown_ak:
            claimed_offices.add((raw_npi, shown_ak))
    return claimed_offices


def _public_status_by_ak(public_rows: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    status_by_ak: dict[str, str] = {}
    for public_row in public_rows:
        ak = _canonical_uuid(public_row.get("address_key"))
        if not ak:
            continue
        status = _normalized_status(public_row)
        existing = status_by_ak.get(ak)
        if existing is None or STATUS_RANK.get(status, 1) < STATUS_RANK.get(existing, 1):
            status_by_ak[ak] = status
    return status_by_ak


def _can_merge_geo_fallback_statuses(
    provider_row: Mapping[str, Any],
    shown_ak: str,
    matched_aks: Sequence[str],
    status_by_ak: Mapping[str, str],
    winner_status: str,
) -> bool:
    for member_ak in matched_aks:
        member_status = (
            _normalized_status(provider_row)
            if member_ak == shown_ak and "location_status" in provider_row
            else status_by_ak.get(member_ak, "unknown")
        )
        if not can_merge_status(member_status, winner_status):
            return False
    return True


async def _fetch_geo_base_and_statuses(
    connection: Any,
    scope: Any,
    promotion_entries: Sequence[tuple[dict[str, Any], int, str, str]],
    apply_statuses: StatusCallback,
) -> tuple[dict[tuple[int, str], dict[str, Any]], dict[tuple[int, str], str]]:
    """Fetch public base winners and resolve real location statuses without mutating geo rows."""
    lookup_pairs = {(provider_npi, office_key) for _, provider_npi, _, office_key in promotion_entries}
    if apply_statuses is not None:
        lookup_pairs.update(
            (provider_npi, shown_ak)
            for provider_row, provider_npi, shown_ak, _ in promotion_entries
            if "location_status" not in provider_row
        )
    base_by_pair = await _fetch_public_base_by_keys(connection, scope, sorted(lookup_pairs))
    if apply_statuses is None:
        return base_by_pair, {}
    probe_by_pair: dict[tuple[int, str], dict[str, Any]] = {}
    for provider_row, provider_npi, shown_ak, office_key in promotion_entries:
        winner_map = base_by_pair.get((provider_npi, office_key))
        if winner_map is None:
            continue
        probe_by_pair[(provider_npi, office_key)] = winner_map
        if "location_status" not in provider_row:
            matched_base = base_by_pair.get((provider_npi, shown_ak))
            probe_by_pair[(provider_npi, shown_ak)] = (
                dict(matched_base) if matched_base is not None else dict(provider_row)
            )
    if not probe_by_pair:
        return base_by_pair, {}
    await apply_statuses(list(probe_by_pair.values()))
    return base_by_pair, {pair: _normalized_status(probe) for pair, probe in probe_by_pair.items()}


async def _promote_precomputed_geo_offices(
    connection: Any,
    promotion_entries: Sequence[tuple[dict[str, Any], int, str, str]],
    context: _GeoPromotionContext,
    bindings: _GeoPromotionBindings,
) -> None:
    """Promote geo rows whose precomputed office_key differs from their matched address_key."""
    base_by_pair, status_by_pair = await _fetch_geo_base_and_statuses(
        connection, context.scope, promotion_entries, context.apply_statuses
    )
    for provider_row, provider_npi, shown_ak, office_key in promotion_entries:
        winner_map = base_by_pair.get((provider_npi, office_key))
        if winner_map is None:
            continue
        matched_site = _canonical_uuid(provider_row.get("premise_key") or provider_row.get("address_site_key"))
        winner_site = _canonical_uuid(winner_map.get("premise_key") or winner_map.get("address_site_key"))
        winner_score = _resolved_score(winner_map)
        if (
            not matched_site
            or matched_site != winner_site
            or winner_score is None
            or winner_score < context.effective_floor
        ):
            continue
        matched_status = (
            _normalized_status(provider_row)
            if "location_status" in provider_row
            else status_by_pair.get((provider_npi, shown_ak), "unknown")
        )
        winner_status = status_by_pair.get((provider_npi, office_key), _normalized_status(winner_map))
        if not can_merge_status(matched_status, winner_status):
            continue
        matched_aks = _resolved_geo_matched_keys(provider_row, provider_npi, shown_ak, bindings.merged_keys_by_office)
        if not matched_aks:
            continue
        _apply_geo_promotion_to_row(
            provider_row,
            winner_map,
            office_identity=(provider_npi, shown_ak, office_key),
            matched_aks=matched_aks,
            bindings=bindings,
        )


def _select_site_fallback_winner(
    provider_row: Mapping[str, Any],
    office_tuple: tuple[int, str, str],
    site_plan: tuple[dict[str, str], dict[str, dict[str, Any]], dict[str, str]],
    *,
    claimed_offices: set[tuple[int, str]],
    effective_floor: int,
    merged_keys_by_office: Mapping[tuple[int, str], tuple[str, ...]],
) -> tuple[str, dict[str, Any]] | None:
    """Validate canonical winner, ambiguity, floor, duplicate-office, and status guards."""
    provider_npi, shown_ak, site_key = office_tuple
    winner_ak_by_member, winner_row_by_ak, status_by_ak = site_plan
    canonical_ak = winner_ak_by_member.get(shown_ak)
    if not canonical_ak or canonical_ak == shown_ak or (provider_npi, canonical_ak) in claimed_offices:
        return None
    winner_map = winner_row_by_ak.get(canonical_ak)
    if winner_map is None:
        return None
    winner_site = _canonical_uuid(winner_map.get("premise_key") or winner_map.get("address_site_key"))
    winner_score = _resolved_score(winner_map)
    if winner_site != site_key or winner_score is None or winner_score < effective_floor:
        return None
    candidate_aks = _peek_geo_matched_keys(provider_row, provider_npi, shown_ak, merged_keys_by_office)
    if not candidate_aks or not _can_merge_geo_fallback_statuses(
        provider_row, shown_ak, candidate_aks, status_by_ak, _normalized_status(winner_map)
    ):
        return None
    return canonical_ak, winner_map


async def _promote_geo_site_fallbacks(
    connection: Any,
    provider_results: Sequence[dict[str, Any]],
    fallback_entries: Sequence[tuple[dict[str, Any], int, str, str]],
    context: _GeoPromotionContext,
    bindings: _GeoPromotionBindings,
) -> None:
    """Promote bare/alias geo rows whose canonical public suite had zero network_geo_search rows."""
    request_triples = [(npi, site_key, shown_ak) for _, npi, shown_ak, site_key in fallback_entries]
    public_by_npi = await _fetch_public_base_by_sites(connection, context.scope, request_triples)
    if not public_by_npi:
        return
    if context.apply_statuses is not None:
        all_public_rows = [public_row for public_rows in public_by_npi.values() for public_row in public_rows]
        if all_public_rows:
            await context.apply_statuses(all_public_rows)
    claimed_offices = _page_claimed_offices(provider_results)
    plan_by_npi: dict[int, tuple[dict[str, str], dict[str, dict[str, Any]], dict[str, str]]] = {}
    for provider_row, provider_npi, shown_ak, site_key in fallback_entries:
        public_rows = public_by_npi.get(provider_npi)
        if not public_rows or len(public_rows) <= 1:
            continue
        site_plan = plan_by_npi.get(provider_npi)
        if site_plan is None:
            winner_ak_by_member, winner_row_by_ak = _plan_public_clusters_for_npi(
                provider_npi,
                public_rows,
                min_score=context.effective_floor,
                dedupe_and_rank=_rank_public_geo_candidates,
            )
            site_plan = (winner_ak_by_member, winner_row_by_ak, _public_status_by_ak(public_rows))
            plan_by_npi[provider_npi] = site_plan
        selected = _select_site_fallback_winner(
            provider_row,
            (provider_npi, shown_ak, site_key),
            site_plan,
            claimed_offices=claimed_offices,
            effective_floor=context.effective_floor,
            merged_keys_by_office=bindings.merged_keys_by_office,
        )
        if selected is None:
            continue
        canonical_ak, winner_map = selected
        matched_aks = _resolved_geo_matched_keys(provider_row, provider_npi, shown_ak, bindings.merged_keys_by_office)
        if not matched_aks:
            continue
        _apply_geo_promotion_to_row(
            provider_row,
            winner_map,
            office_identity=(provider_npi, shown_ak, canonical_ak),
            matched_aks=matched_aks,
            bindings=bindings,
        )
        claimed_offices.discard((provider_npi, shown_ak))
        claimed_offices.add((provider_npi, canonical_ak))


async def promote_geo_page_canonical_offices(
    connection: Any,
    provider_results: Sequence[dict[str, Any]],
    *,
    scope: Any,
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]],
    allowed_lks_by_office: dict[tuple[int, str], tuple[str, ...]],
    min_score: int = _PUBLIC_OFFICE_FLOOR,
    apply_statuses: StatusCallback = None,
    include_site_fallback: bool = True,
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Promote matched network geo rows to their public canonical office winner."""
    if public_base_relation_sql(scope) is None:
        return {}
    promotion_entries = _collect_geo_promotion_targets(provider_results)
    handled_rows = {id(provider_row) for provider_row, _, _, _ in promotion_entries}
    fallback_entries = (
        _collect_geo_site_fallback_targets(provider_results, handled_rows=handled_rows) if include_site_fallback else []
    )
    if not promotion_entries and not fallback_entries:
        return {}
    context = _GeoPromotionContext(
        scope=scope,
        effective_floor=max(_PUBLIC_OFFICE_FLOOR, int(min_score or 0)),
        apply_statuses=apply_statuses,
    )
    bindings = _GeoPromotionBindings(
        merged_keys_by_office=merged_keys_by_office,
        allowed_lks_by_office=allowed_lks_by_office,
        promoted_members_by_office={},
    )
    if promotion_entries:
        await _promote_precomputed_geo_offices(connection, promotion_entries, context, bindings)
    if fallback_entries:
        await _promote_geo_site_fallbacks(connection, provider_results, fallback_entries, context, bindings)
    return bindings.promoted_members_by_office
