# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Selected-NPI provider-set lookup and hydrated provider-row builders."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
)
from typing import Any

from api.address_source_filter import parse_min_address_sources
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import (
    _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES,
    _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.graph_location.candidates import _graph_provider_data
from api.ptg_serving.hydration.enrichment import _enriched_provider_rows_for_npis
from api.ptg_serving.manifests.scope import _provider_set_ids_for_keys
from api.ptg_serving.v4_graph.lookups import (
    _manifest_sets_by_group,
    _shared_graph_members_by_id,
)
from api.ptg_serving.v4_graph.primitives import (
    _provider_cache_snapshot_key,
    _ptg2_npi_member_id,
)
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _cached_provider_set_ids_for_npis(
    shared_snapshot_key: int | str,
    npis: tuple[int, ...],
) -> tuple[dict[int, tuple[str, ...]], tuple[int, ...]]:
    """Return cached reverse memberships and NPIs that still need loading."""

    set_ids_cache = serving_override("_PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE", _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE)
    provider_set_ids_by_npi: dict[int, tuple[str, ...]] = {}
    uncached_npis: list[int] = []
    for npi in npis:
        cache_key = (shared_snapshot_key, npi)
        cached_provider_set_ids = set_ids_cache.get(cache_key)
        if cached_provider_set_ids is None:
            uncached_npis.append(npi)
            continue
        set_ids_cache.move_to_end(cache_key)
        provider_set_ids_by_npi[npi] = cached_provider_set_ids
    return provider_set_ids_by_npi, tuple(uncached_npis)


def _cache_provider_set_ids_for_npis(
    shared_snapshot_key: int | str,
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
) -> None:
    """Cache reverse provider-set memberships for one sealed snapshot."""

    set_ids_cache = serving_override("_PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE", _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE)
    max_entries = serving_override(
        "_PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES", _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES
    )
    for npi, provider_set_ids in provider_set_ids_by_npi.items():
        cache_key = (shared_snapshot_key, npi)
        set_ids_cache[cache_key] = provider_set_ids
        set_ids_cache.move_to_end(cache_key)
        while len(set_ids_cache) > max_entries:
            set_ids_cache.popitem(last=False)


async def _scoped_v4_provider_set_ids(
    session,
    serving_tables: PTG2ServingTables,
    npis: tuple[int, ...],
    allowed_provider_set_keys: frozenset[int],
) -> dict[int, tuple[str, ...]]:
    """Resolve code-scoped V4 memberships without populating the global cache."""

    if not allowed_provider_set_keys:
        return {npi: () for npi in npis}
    scoped_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
        session,
        serving_tables,
        npis,
        allowed_provider_set_keys=allowed_provider_set_keys,
    )
    referenced_keys = {
        int(provider_set_key)
        for provider_set_keys in scoped_keys_by_npi.values()
        for provider_set_key in provider_set_keys
    }
    provider_set_id_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        referenced_keys,
    )
    if set(provider_set_id_by_key) != referenced_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
    return {
        npi: tuple(provider_set_id_by_key[provider_set_key] for provider_set_key in scoped_keys_by_npi.get(npi, ()))
        for npi in npis
    }


async def _unscoped_v4_provider_set_ids(
    session,
    serving_tables: PTG2ServingTables,
    uncached_npis: tuple[int, ...],
) -> dict[int, tuple[str, ...]]:
    """Resolve snapshot-wide V4 memberships for uncached NPIs."""

    provider_set_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
        session,
        serving_tables,
        uncached_npis,
    )
    all_provider_set_keys = {
        int(provider_set_key)
        for provider_set_keys in provider_set_keys_by_npi.values()
        for provider_set_key in provider_set_keys
    }
    provider_set_id_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        all_provider_set_keys,
    )
    if set(provider_set_id_by_key) != all_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
    return {
        npi: tuple(
            provider_set_id_by_key[provider_set_key] for provider_set_key in provider_set_keys_by_npi.get(npi, ())
        )
        for npi in uncached_npis
    }


async def _legacy_provider_set_ids_for_npis(
    session,
    serving_tables: PTG2ServingTables,
    uncached_npis: tuple[int, ...],
) -> dict[int, tuple[str, ...]]:
    """Resolve legacy snapshot-wide NPI memberships through stable IDs."""

    npi_member_id_fn = serving_override("_ptg2_npi_member_id", _ptg2_npi_member_id)
    member_id_by_npi = {npi: npi_member_id_fn(npi) for npi in uncached_npis}
    groups_by_member = await serving_override("_shared_graph_members_by_id", _shared_graph_members_by_id)(
        session,
        serving_tables,
        "provider_npi_group",
        tuple(member_id_by_npi.values()),
    )
    group_ids = tuple(
        dict.fromkeys(
            group_id for member_id in member_id_by_npi.values() for group_id in groups_by_member.get(member_id, ())
        )
    )
    sets_by_group = await serving_override("_manifest_sets_by_group", _manifest_sets_by_group)(
        session,
        serving_tables,
        group_ids,
    )
    return {
        npi: tuple(
            dict.fromkeys(
                provider_set_id
                for group_id in groups_by_member.get(member_id, ())
                for provider_set_id in sets_by_group.get(group_id, ())
            )
        )
        for npi, member_id in member_id_by_npi.items()
    }


async def _provider_set_ids_for_selected_npis(
    session,
    serving_tables: PTG2ServingTables,
    npis: tuple[int, ...],
    *,
    allowed_provider_set_keys: frozenset[int] | None = None,
) -> dict[int, tuple[str, ...]]:
    """Resolve provider-set memberships for selected NPIs with sealed caching."""

    if not npis:
        return {}
    normalized_allowed_keys = (
        None
        if allowed_provider_set_keys is None
        else frozenset(int(provider_set_key) for provider_set_key in allowed_provider_set_keys)
    )
    if serving_tables.uses_v4_graph and normalized_allowed_keys is not None:
        return await _scoped_v4_provider_set_ids(
            session,
            serving_tables,
            npis,
            normalized_allowed_keys,
        )
    shared_snapshot_key = _provider_cache_snapshot_key(serving_tables)
    provider_set_ids_by_npi, uncached_npis = _cached_provider_set_ids_for_npis(
        shared_snapshot_key,
        npis,
    )
    if not uncached_npis:
        return provider_set_ids_by_npi
    if serving_tables.uses_v4_graph:
        resolved_provider_set_ids_by_npi = await _unscoped_v4_provider_set_ids(
            session,
            serving_tables,
            uncached_npis,
        )
    else:
        resolved_provider_set_ids_by_npi = await _legacy_provider_set_ids_for_npis(
            session,
            serving_tables,
            uncached_npis,
        )
    provider_set_ids_by_npi.update(resolved_provider_set_ids_by_npi)
    _cache_provider_set_ids_for_npis(
        shared_snapshot_key,
        resolved_provider_set_ids_by_npi,
    )
    return provider_set_ids_by_npi


async def _selected_provider_rows_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    npis: tuple[int, ...],
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
    args: Mapping[str, Any],
    snapshot_id: str,
    matched_location_rows_by_npi: Mapping[int, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]] | None:
    provider_rows = await serving_override("_enriched_provider_rows_for_npis", _enriched_provider_rows_for_npis)(
        session,
        npis=npis,
        limit=max(len(npis), 1),
        plan_id=str(args.get("plan_id") or args.get("plan_external_id") or "").strip() or None,
        snapshot_id=snapshot_id,
        source_key=serving_tables.source_key or str(args.get("source_key") or "").strip() or None,
        **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
    )
    if provider_rows is None:
        return None
    provider_by_npi = {
        int(provider_row["npi"]): provider_row for provider_row in provider_rows if provider_row.get("npi") is not None
    }
    if matched_location_rows_by_npi is not None:
        missing_location_npis = set(npis).difference(matched_location_rows_by_npi)
        if missing_location_npis:
            raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost a selected location witness")
        provider_by_npi = {
            npi: _graph_provider_data(
                dict(matched_location_rows_by_npi[npi]),
                provider_by_npi.get(npi),
                "entity_address_unified",
                **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
            )
            for npi in npis
        }
    provider_set_ids = tuple(
        dict.fromkeys(provider_set_id for npi in npis for provider_set_id in provider_set_ids_by_npi.get(npi, ()))
    )
    return {
        provider_set_id: [
            provider_by_npi.get(npi) or {"npi": npi, "provider_name": "TiC provider"}
            for npi in npis
            if provider_set_id in provider_set_ids_by_npi.get(npi, ())
        ]
        for provider_set_id in provider_set_ids
    }


def _candidate_audit_provider_rows_by_set(
    *,
    candidate_npi: int,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Resolve only the audited NPI, without requiring address enrichment."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    candidate_provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id
            for serving_row in serving_rows
            if (provider_set_id := manifest_id_fn(serving_row.get("provider_set_global_id_128")))
        )
    )
    return {
        provider_set_id: [
            {
                "npi": candidate_npi,
                "provider_name": "TiC provider",
            }
        ]
        for provider_set_id in candidate_provider_set_ids
    }


async def _exact_npi_provider_rows_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    npi: int,
    serving_rows: Iterable[Mapping[str, Any]],
    args: Mapping[str, Any],
    snapshot_id: str,
) -> dict[str, list[dict[str, Any]]] | None:
    """Enrich only the requested NPI for its already-proven provider sets."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id
            for serving_row in serving_rows
            if (provider_set_id := manifest_id_fn(serving_row.get("provider_set_global_id_128")))
        )
    )
    return await serving_override("_selected_provider_rows_by_set", _selected_provider_rows_by_set)(
        session,
        serving_tables,
        npis=(npi,),
        provider_set_ids_by_npi={npi: provider_set_ids},
        args=args,
        snapshot_id=snapshot_id,
    )
