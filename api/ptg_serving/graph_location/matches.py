# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Manifest location provider matching and provider-set membership loaders."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from api.address_source_filter import parse_min_address_sources
from api.code_systems import canonical_catalog_code
from api.ptg2_code_filters import _normalize_code_system
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.compat import serving_override
from api.ptg_serving.graph_location.candidates import (
    _project_graph_candidates,
    _taxonomy_filtered_candidates,
)
from api.ptg_serving.graph_location.scope import (
    _graph_candidates_for_request,
    _uses_source_npi_threshold,
)
from api.ptg_serving.hydration.enrichment import (
    _enriched_provider_rows_for_npis,
    _filter_npis_by_taxonomy,
    _is_ptg2_provider_filter_requested,
    _ptg2_manifest_location_match_limit,
)
from api.ptg_serving.manifests.scope import (
    _deduplicate_ptg2_manifest_ids,
    _provider_set_ids_for_keys,
    _require_strict_shared_v3,
)
from api.ptg_serving.v4_graph.lookups import (
    _manifest_sets_by_group,
    _provider_npis_for_sets,
    _shared_graph_members_for_id,
)
from api.ptg_serving.v4_graph.primitives import _ptg2_npi_member_id
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _graph_location_matches(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    **request_options: Any,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]] | None:
    """Resolve geo-filtered provider sets through normalized membership artifacts."""
    candidate_limit = request_options["candidate_limit"]
    plan_id = request_options["plan_id"]
    require_provider_set_coverage = bool(request_options.get("require_provider_set_coverage", False))
    requested_system = serving_override("_normalize_code_system", _normalize_code_system)(
        args.get("code_system") or args.get("reported_code_system")
    )
    requested_code = (
        serving_override("canonical_catalog_code", canonical_catalog_code)(
            requested_system, args.get("code") or args.get("reported_code")
        )
        if requested_system
        else str(args.get("code") or args.get("reported_code") or "").strip()
    )
    if not requested_code or (not plan_id and not _uses_source_npi_threshold(args)):
        return None
    candidates = await serving_override("_graph_candidates_for_request", _graph_candidates_for_request)(
        session,
        serving_tables,
        args,
        requested_code=requested_code,
        requested_system=requested_system,
        plan_id=plan_id,
        candidate_limit=candidate_limit,
        provider_set_keys=request_options.get("provider_set_keys"),
        explicit_npi_scope=request_options.get("explicit_npi_scope"),
        require_provider_set_coverage=require_provider_set_coverage,
        require_exhaustive=bool(request_options.get("require_exhaustive", False)),
    )
    if candidates is None:
        return None
    filtered_candidates = (
        candidates
        if require_provider_set_coverage
        else await serving_override("_taxonomy_filtered_candidates", _taxonomy_filtered_candidates)(
            session, args, candidates, candidate_limit
        )
    )
    if not filtered_candidates.location_rows:
        return set(), {}
    min_sources = parse_min_address_sources(args)
    return await serving_override("_project_graph_candidates", _project_graph_candidates)(
        session,
        serving_tables,
        filtered_candidates,
        plan_id=plan_id,
        snapshot_id=request_options.get("snapshot_id"),
        source_key=request_options.get("source_key"),
        include_provider_rows=not require_provider_set_coverage,
        **({"min_address_sources": min_sources} if min_sources else {}),
    )


async def _ptg2_manifest_location_provider_matches(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    **request_options: Any,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]] | None:
    """Resolve location-filtered provider sets through the strict shared graph."""

    candidate_limit = request_options.get("candidate_limit")
    plan_id = request_options.get("plan_id")
    snapshot_id = request_options.get("snapshot_id")
    source_key = request_options.get("source_key")
    provider_set_keys = request_options.get("provider_set_keys")
    explicit_npi_scope = request_options.get("explicit_npi_scope")
    require_exhaustive = bool(request_options.get("require_exhaustive", False))
    require_provider_set_coverage = bool(request_options.get("require_provider_set_coverage", False))
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    configured_match_limit = serving_override(
        "_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit
    )()
    graph_candidate_limit = configured_match_limit
    if require_exhaustive:
        graph_candidate_limit = configured_match_limit + 1
    elif candidate_limit is not None:
        requested_candidate_limit = max(int(candidate_limit), 1)
        if requested_candidate_limit > configured_match_limit:
            raise PTG2ManifestArtifactError("PTG2 location pagination exceeds its configured exactness bound")
        graph_candidate_limit = requested_candidate_limit
    matches = await serving_override("_graph_location_matches", _graph_location_matches)(
        session,
        serving_tables,
        args,
        candidate_limit=graph_candidate_limit,
        plan_id=str(plan_id or args.get("plan_id") or args.get("plan_external_id") or "").strip(),
        snapshot_id=snapshot_id,
        source_key=source_key,
        provider_set_keys=provider_set_keys,
        explicit_npi_scope=explicit_npi_scope,
        require_provider_set_coverage=require_provider_set_coverage,
        require_exhaustive=require_exhaustive,
    )
    if matches is None or not require_exhaustive or require_provider_set_coverage:
        return matches
    provider_set_ids, providers_by_set = matches
    matched_npis = {
        int(provider["npi"])
        for providers in providers_by_set.values()
        for provider in providers
        if provider.get("npi") not in (None, "")
    }
    if len(matched_npis) > configured_match_limit:
        raise PTG2ManifestArtifactError("PTG2 location traversal reached its configured exactness bound")
    return provider_set_ids, providers_by_set


async def _provider_rows_for_sets(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_global_ids: list[str] | tuple[str, ...],
    *,
    limit_per_set: int | None,
    args: dict[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]] | None:
    """Resolve enriched provider rows for each requested provider set."""

    provider_set_ids = _deduplicate_ptg2_manifest_ids(tuple(provider_set_global_ids))
    if not provider_set_ids:
        return {}
    args = args or {}
    npis_by_set = await serving_override("_provider_npis_by_set_for_request", _provider_npis_by_set_for_request)(
        session,
        serving_tables,
        provider_set_ids,
        args,
        limit_per_set,
    )
    if serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)(args):
        npis_by_set = await _filtered_provider_npis_by_set(
            session,
            args,
            provider_set_ids,
            npis_by_set,
            limit_per_set,
        )
    selected_npis_by_set = {
        provider_set_id: _limited_provider_npis(
            npis_by_set.get(provider_set_id, ()),
            limit_per_set,
        )
        for provider_set_id in provider_set_ids
    }
    all_npis = tuple(dict.fromkeys(npi for provider_npis in selected_npis_by_set.values() for npi in provider_npis))
    provider_rows = await serving_override("_enriched_provider_rows_for_npis", _enriched_provider_rows_for_npis)(
        session,
        npis=all_npis,
        limit=max(len(all_npis), 1),
        plan_id=str(args.get("plan_id") or args.get("plan_external_id") or "").strip() or None,
        snapshot_id=str(args.get("snapshot_id") or "").strip() or None,
        source_key=serving_tables.source_key or str(args.get("source_key") or "").strip() or None,
        **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
    )
    if provider_rows is None:
        return None
    providers_by_npi = {
        int(provider_npi): provider_row
        for provider_row in provider_rows
        if (provider_npi := provider_row.get("npi")) is not None
    }
    return _provider_rows_by_set(selected_npis_by_set, providers_by_npi)


async def _provider_npis_by_set_for_request(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
    args: Mapping[str, Any],
    limit_per_set: int | None,
) -> dict[str, tuple[int, ...]]:
    """Read provider memberships with headroom for exact provider filters."""

    candidate_limit = max(int(limit_per_set), 1) if limit_per_set is not None else None
    if serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)(dict(args)):
        candidate_limit = max(candidate_limit * 200, 1000) if candidate_limit is not None else None
    return await serving_override("_provider_npis_for_sets", _provider_npis_for_sets)(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=candidate_limit,
    )


def _limited_provider_npis(
    provider_npis: tuple[int, ...],
    limit_per_set: int | None,
) -> tuple[int, ...]:
    """Apply the optional positive per-set response limit."""

    if limit_per_set is None:
        return provider_npis
    return provider_npis[: max(int(limit_per_set), 1)]


async def _filtered_provider_npis_by_set(
    session,
    args: dict[str, Any],
    provider_set_ids: tuple[str, ...],
    npis_by_set: Mapping[str, tuple[int, ...]],
    limit_per_set: int | None,
) -> dict[str, tuple[int, ...]]:
    """Apply exact provider predicates independently to each provider set."""

    filtered_npis_by_set: dict[str, tuple[int, ...]] = {}
    for provider_set_id in provider_set_ids:
        provider_npis = npis_by_set.get(provider_set_id, ())
        filtered_npis_by_set[provider_set_id] = await serving_override(
            "_filter_npis_by_taxonomy", _filter_npis_by_taxonomy
        )(
            session,
            args,
            provider_npis,
            limit=(max(int(limit_per_set), 1) if limit_per_set is not None else max(len(provider_npis), 1)),
        )
    return filtered_npis_by_set


def _provider_rows_by_set(
    selected_npis_by_set: Mapping[str, tuple[int, ...]],
    providers_by_npi: Mapping[int, dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Shape provider-set rows while retaining sparse fallback identities."""

    return {
        provider_set_id: [
            providers_by_npi.get(npi) or {"npi": npi, "provider_name": "TiC provider"} for npi in selected_npis
        ]
        for provider_set_id, selected_npis in selected_npis_by_set.items()
    }


async def _provider_sets_for_npi(
    session,
    serving_tables: PTG2ServingTables,
    npi: int,
) -> tuple[str, ...]:
    return await _provider_sets_from_membership_graph(session, serving_tables, npi)


async def _provider_sets_from_membership_graph(
    session,
    serving_tables: PTG2ServingTables,
    npi: int,
) -> tuple[str, ...]:
    """Resolve reverse NPI membership from the strict shared graph."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if serving_tables.uses_v4_graph:
        provider_set_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
            session,
            serving_tables,
            (npi,),
        )
        provider_set_keys = provider_set_keys_by_npi.get(int(npi), ())
        provider_set_id_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
            session,
            serving_tables,
            provider_set_keys,
        )
        if set(provider_set_id_by_key) != set(provider_set_keys):
            raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
        return tuple(provider_set_id_by_key[provider_set_key] for provider_set_key in provider_set_keys)
    group_ids = await serving_override("_shared_graph_members_for_id", _shared_graph_members_for_id)(
        session,
        serving_tables,
        "provider_npi_group",
        serving_override("_ptg2_npi_member_id", _ptg2_npi_member_id)(npi),
    )
    if not group_ids:
        return ()
    provider_sets_by_group = await serving_override("_manifest_sets_by_group", _manifest_sets_by_group)(
        session, serving_tables, group_ids
    )
    return tuple(
        sorted(
            {
                provider_set_id
                for provider_set_ids in provider_sets_by_group.values()
                for provider_set_id in provider_set_ids
            }
        )
    )
