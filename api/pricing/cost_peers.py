# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider procedure cost profile selection and peer cost-index enrichment."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, or_, select

from api.pricing.parsing import as_float, cost_level_from_thresholds, geography_candidates, row_to_dict
from api.provider_detail_sql import build_provider_cost_profiles_query, build_provider_geography_clauses

ProviderCostPeerKey = tuple[int, int, str, str, str, str]


@dataclass(frozen=True)
class CostPeersDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    provider_procedure_cost_profile_table: Any
    procedure_peer_stats_table: Any
    is_table_available: Callable[..., Awaitable[bool]]
    geography_scope: Callable[..., tuple[dict[int, list[tuple[str, str]]], dict[str, set[str]]]]
    geography_clauses: Callable[[Mapping[str, set[str]]], list[Any]]
    load_cost_profiles: Callable[..., Awaitable[list[dict[str, Any]]]]
    select_cost_profiles: Callable[..., dict[int, dict[str, Any]]]
    collect_peer_keys: Callable[[Mapping[int, dict[str, Any]]], set[ProviderCostPeerKey]]
    load_cost_peers: Callable[..., Awaitable[list[dict[str, Any]]]]
    peers_by_key: Callable[[list[dict[str, Any]]], dict[ProviderCostPeerKey, dict[str, Any]]]
    apply_cost_indices: Callable[..., None]


def provider_cost_geography_scope(
    provider_service_rows: list[dict[str, Any]],
    fallback_state: str | None,
    fallback_city: str | None,
    fallback_zip5: str | None,
    *,
    geography_candidates_fn: Callable[..., list[tuple[str, str]]] = geography_candidates,
) -> tuple[dict[int, list[tuple[str, str]]], dict[str, set[str]]]:
    """Collect valid provider NPIs and their ordered geography fallbacks."""
    geography_candidates_by_npi: dict[int, list[tuple[str, str]]] = {}
    geography_values_by_scope: dict[str, set[str]] = {"national": {"US"}}
    for provider_service_row in provider_service_rows:
        npi_raw = provider_service_row.get("npi")
        if npi_raw is None:
            continue
        try:
            npi = int(str(npi_raw).strip())
        except TypeError, ValueError:
            continue
        if npi <= 0:
            continue

        state = str(provider_service_row.get("state") or fallback_state or "").strip().upper()
        city = str(provider_service_row.get("city") or fallback_city or "").strip().lower()
        zip5 = str(provider_service_row.get("zip5") or fallback_zip5 or "").strip()
        ordered_geographies = geography_candidates_fn(state_raw=state, city_raw=city, zip5_raw=zip5)
        if not ordered_geographies:
            continue

        geography_candidates_by_npi[npi] = ordered_geographies
        for geography_scope, geography_value in ordered_geographies:
            geography_values_by_scope.setdefault(geography_scope, set()).add(geography_value)
    return geography_candidates_by_npi, geography_values_by_scope


def provider_cost_geography_clauses(
    geography_values_by_scope: Mapping[str, set[str]],
    *,
    profile_table: Any,
) -> list[Any]:
    """Build the bounded profile-geography predicates."""
    return build_provider_geography_clauses(profile_table, geography_values_by_scope)


async def load_provider_cost_profiles(
    session: Any,
    *,
    year: int,
    internal_codes: list[int],
    geography_candidates_by_npi: Mapping[int, list[tuple[str, str]]],
    geography_clauses: list[Any],
    profile_table: Any,
) -> list[dict[str, Any]]:
    """Load provider profiles admitted by the requested geography scope."""
    profile_result = await session.execute(
        build_provider_cost_profiles_query(
            profile_table,
            year=year,
            npis=sorted(geography_candidates_by_npi.keys()),
            internal_codes=internal_codes,
            geography_clauses=geography_clauses,
        ),
    )
    return [row_to_dict(profile_row) for profile_row in profile_result]


def select_provider_cost_profiles(
    profile_rows: list[dict[str, Any]],
    geography_candidates_by_npi: Mapping[int, list[tuple[str, str]]],
) -> dict[int, dict[str, Any]]:
    """Select the most specific, best-supported profile for each provider."""
    profiles_by_npi_and_geo: dict[tuple[int, str, str], list[dict[str, Any]]] = {}
    for profile_row in profile_rows:
        npi_raw = profile_row.get("npi")
        if npi_raw is None:
            continue
        try:
            npi = int(npi_raw)
        except TypeError, ValueError:
            continue
        geography_scope = str(profile_row.get("geography_scope") or "").strip()
        geography_value = str(profile_row.get("geography_value") or "").strip()
        if not geography_scope or not geography_value:
            continue
        profiles_by_npi_and_geo.setdefault((npi, geography_scope, geography_value), []).append(profile_row)

    selected_profile_by_npi: dict[int, dict[str, Any]] = {}
    for npi, ordered_geographies in geography_candidates_by_npi.items():
        selected: dict[str, Any] | None = None
        for geography_scope, geography_value in ordered_geographies:
            candidates_for_geo = profiles_by_npi_and_geo.get((npi, geography_scope, geography_value), [])
            if not candidates_for_geo:
                continue
            selected = max(
                candidates_for_geo,
                key=lambda candidate_profile: (
                    as_float(candidate_profile.get("claim_count")) or 0.0,
                    as_float(candidate_profile.get("avg_submitted_charge")) or 0.0,
                ),
            )
            break
        if selected is not None:
            selected_profile_by_npi[npi] = selected
    return selected_profile_by_npi


def provider_cost_peer_key(
    profile: Mapping[str, Any],
    *,
    default_setting_key: str = "all",
) -> ProviderCostPeerKey | None:
    """Normalize one profile or peer row into its lookup key."""
    geography_scope = str(profile.get("geography_scope") or "").strip()
    geography_value = str(profile.get("geography_value") or "").strip()
    if not geography_scope or not geography_value:
        return None
    raw_procedure_code = profile.get("procedure_code")
    raw_profile_year = profile.get("year")
    if raw_procedure_code is None or raw_profile_year is None:
        return None
    try:
        procedure_code = int(raw_procedure_code)
        profile_year = int(raw_profile_year)
    except TypeError, ValueError:
        return None
    normalized_specialty = str(profile.get("specialty_key") or "").strip().lower()
    setting_key = str(profile.get("setting_key") or "").strip().lower() or default_setting_key
    return (
        procedure_code,
        profile_year,
        geography_scope,
        geography_value,
        normalized_specialty,
        setting_key,
    )


def collect_provider_cost_peer_keys(
    selected_profile_by_npi: Mapping[int, dict[str, Any]],
    *,
    peer_key_fn: Callable[..., ProviderCostPeerKey | None] = provider_cost_peer_key,
) -> set[ProviderCostPeerKey]:
    """Return specialty-specific and all-specialty peer lookup keys."""
    peer_key_candidates: set[ProviderCostPeerKey] = set()
    for profile in selected_profile_by_npi.values():
        peer_key = peer_key_fn(profile)
        if peer_key is None:
            continue
        if peer_key[4]:
            peer_key_candidates.add(peer_key)
        peer_key_candidates.add((*peer_key[:4], "__all__", peer_key[5]))
    return peer_key_candidates


async def load_provider_cost_peers(
    session: Any,
    peer_key_candidates: set[ProviderCostPeerKey],
    *,
    peer_stats_table: Any,
) -> list[dict[str, Any]]:
    """Load peer thresholds for the selected provider profiles."""
    peer_clauses = [
        and_(
            peer_stats_table.c.procedure_code == procedure_code,
            peer_stats_table.c.year == profile_year,
            peer_stats_table.c.geography_scope == geography_scope,
            peer_stats_table.c.geography_value == geography_value,
            peer_stats_table.c.specialty_key == peer_specialty,
            peer_stats_table.c.setting_key == setting_key,
        )
        for (
            procedure_code,
            profile_year,
            geography_scope,
            geography_value,
            peer_specialty,
            setting_key,
        ) in peer_key_candidates
    ]
    peer_result = await session.execute(select(peer_stats_table).where(or_(*peer_clauses)))
    return [row_to_dict(peer_stats_row) for peer_stats_row in peer_result]


def provider_cost_peers_by_key(
    peer_rows: list[dict[str, Any]],
    *,
    peer_key_fn: Callable[..., ProviderCostPeerKey | None] = provider_cost_peer_key,
) -> dict[ProviderCostPeerKey, dict[str, Any]]:
    """Index valid peer rows by their normalized lookup key."""
    peers_by_key: dict[ProviderCostPeerKey, dict[str, Any]] = {}
    for peer_stats_row in peer_rows:
        peer_key = peer_key_fn(peer_stats_row, default_setting_key="")
        if peer_key is not None:
            peers_by_key[peer_key] = peer_stats_row
    return peers_by_key


def apply_provider_service_cost_indices(
    provider_service_rows: list[dict[str, Any]],
    selected_profile_by_npi: Mapping[int, dict[str, Any]],
    peers_by_key: Mapping[ProviderCostPeerKey, dict[str, Any]],
    *,
    peer_key_fn: Callable[..., ProviderCostPeerKey | None] = provider_cost_peer_key,
    cost_level_fn: Callable[..., str | None] = cost_level_from_thresholds,
) -> None:
    """Apply peer-derived cost levels to provider service response rows."""
    for provider_service_row in provider_service_rows:
        npi_raw = provider_service_row.get("npi")
        if npi_raw is None:
            continue
        try:
            npi = int(str(npi_raw).strip())
        except TypeError, ValueError:
            continue

        profile = selected_profile_by_npi.get(npi)
        if profile is None:
            continue
        peer_key = peer_key_fn(profile)
        if peer_key is None:
            continue
        peer_row = peers_by_key.get(peer_key)
        if peer_row is None:
            peer_row = peers_by_key.get((*peer_key[:4], "__all__", peer_key[5]))
        if peer_row is None:
            continue

        estimated_cost_level = cost_level_fn(
            as_float(profile.get("avg_submitted_charge")),
            as_float(peer_row.get("p20")),
            as_float(peer_row.get("p40")),
            as_float(peer_row.get("p60")),
            as_float(peer_row.get("p80")),
        )
        if estimated_cost_level is None:
            continue
        provider_service_row["cost_index"] = estimated_cost_level
        provider_service_row["estimated_cost_level"] = estimated_cost_level


async def enrich_provider_service_cost_indices(
    session: Any,
    provider_service_rows: list[dict[str, Any]],
    *,
    year: int,
    internal_codes: list[int],
    fallback_state: str | None = None,
    fallback_city: str | None = None,
    fallback_zip5: str | None = None,
    deps: CostPeersDeps,
) -> None:
    """Populate provider service rows with peer-derived cost indices when available."""
    if not provider_service_rows or not internal_codes:
        return
    if not await deps.is_table_available(session, deps.provider_procedure_cost_profile_table.name):
        return
    if not await deps.is_table_available(session, deps.procedure_peer_stats_table.name):
        return
    geography_scope = deps.geography_scope(provider_service_rows, fallback_state, fallback_city, fallback_zip5)
    geography_candidates_by_npi, geography_values_by_scope = geography_scope
    geography_clauses = deps.geography_clauses(geography_values_by_scope)
    if not geography_candidates_by_npi or not geography_clauses:
        return
    profile_rows = await deps.load_cost_profiles(
        session,
        year=year,
        internal_codes=internal_codes,
        geography_candidates_by_npi=geography_candidates_by_npi,
        geography_clauses=geography_clauses,
    )
    selected_profile_by_npi = deps.select_cost_profiles(profile_rows, geography_candidates_by_npi)
    peer_key_candidates = deps.collect_peer_keys(selected_profile_by_npi)
    if not peer_key_candidates:
        return
    peer_rows = await deps.load_cost_peers(session, peer_key_candidates)
    deps.apply_cost_indices(
        provider_service_rows,
        selected_profile_by_npi,
        deps.peers_by_key(peer_rows),
    )
