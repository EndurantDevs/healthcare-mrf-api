# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Graph-backed provider location probing, candidate projection, and set mapping."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from api.ptg2_address_policy import PTG2_LEGACY_ADDRESS_COLUMNS as _PTG2_LEGACY_ADDRESS_COLUMNS
from api.ptg2_db_sidecars import lookup_shared_graph_members_from_db
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import (
    PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
    PTG2_V3_GRAPH_NPI_TO_GROUP,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _ptg2_address_serving_table
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    PTG2LocationScopeError,
    _ManifestRateScope,
    _ptg2_address_location_source,
)
from api.ptg_serving.address.provenance import (
    _PTG_LOCATION_CONTACT_FIELDS,
    _PTG_UNPROVEN_ADDRESS_MARKER,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.enrichment import (
    _enriched_provider_rows_for_npis,
    _filter_npis_by_taxonomy,
    _is_ptg2_provider_filter_requested,
    _ptg2_manifest_location_match_limit,
)
from api.ptg_serving.hydration.membership_rows import _membership_location_rows
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _provider_set_ids_for_keys,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.lookups import _shared_graph_members_by_id
from api.ptg_serving.v4_graph.primitives import _ptg2_npi_from_member_id
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass
class _GraphLocationCandidates:
    location_rows: list[dict[str, Any]]
    provider_set_keys_by_npi: dict[int, set[int]]
    taxonomy_filtered: bool = False


async def _legacy_set_keys_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    normalized_npis: tuple[int, ...],
    allowed_provider_set_keys: frozenset[int],
) -> dict[int, set[int]]:
    """Intersect legacy NPI groups with one exact provider-set scope."""

    shared_snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
        serving_tables
    )
    group_keys_by_npi = await serving_override(
        "lookup_shared_graph_members_from_db", lookup_shared_graph_members_from_db
    )(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_NPI_TO_GROUP,
        normalized_npis,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    group_keys = tuple(
        sorted({int(group_key) for npi_group_keys in group_keys_by_npi.values() for group_key in npi_group_keys})
    )
    if not group_keys:
        return {}
    provider_set_keys_by_group = await serving_override(
        "lookup_shared_graph_members_from_db", lookup_shared_graph_members_from_db
    )(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
        group_keys,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if set(provider_set_keys_by_group) != set(group_keys):
        raise PTG2ManifestArtifactError("PTG2 shared graph is missing a group-to-provider-set owner")
    return {
        npi: matches
        for npi in normalized_npis
        if (
            matches := {
                int(provider_set_key)
                for group_key in group_keys_by_npi.get(npi, ())
                for provider_set_key in provider_set_keys_by_group.get(int(group_key), ())
                if int(provider_set_key) in allowed_provider_set_keys
            }
        )
    }


async def _shared_provider_set_keys_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    candidate_npis: Iterable[int],
    rate_provider_set_keys: Iterable[int],
    *,
    max_members: int | None = None,
) -> dict[int, set[int]]:
    """Intersect candidate NPIs with a rate scope using dense graph keys."""

    normalized_npis = tuple(sorted({int(npi) for npi in candidate_npis}))
    allowed_provider_set_keys = frozenset(int(provider_set_key) for provider_set_key in rate_provider_set_keys)
    if not normalized_npis or not allowed_provider_set_keys:
        return {}
    if serving_tables.uses_v4_graph:
        return {
            npi: set(provider_set_keys)
            for npi, provider_set_keys in (
                await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
                    session,
                    serving_tables,
                    normalized_npis,
                    allowed_provider_set_keys=allowed_provider_set_keys,
                    max_members=max_members,
                )
            ).items()
            if provider_set_keys
        }
    return await _legacy_set_keys_by_npi(
        session,
        serving_tables,
        normalized_npis,
        allowed_provider_set_keys,
    )


async def _append_rate_matched_locations(
    session,
    serving_tables: PTG2ServingTables,
    rate_provider_set_keys: frozenset[int],
    candidate_location_rows: list[dict[str, Any]],
    matched_location_rows: list[dict[str, Any]],
    provider_set_keys_by_npi: dict[int, set[int]],
    seen_candidate_npis: set[int],
) -> int:
    """Append locations whose dense NPI graph intersects the rate scope."""
    new_location_rows = [
        location
        for location in candidate_location_rows
        if location.get("npi") not in (None, "") and int(location["npi"]) not in seen_candidate_npis
    ]
    if not new_location_rows:
        return 0
    prior_match_count = len(matched_location_rows)
    seen_candidate_npis.update(int(location["npi"]) for location in new_location_rows)
    matches_by_npi = await serving_override("_shared_provider_set_keys_by_npi", _shared_provider_set_keys_by_npi)(
        session,
        serving_tables,
        (int(location["npi"]) for location in new_location_rows),
        rate_provider_set_keys,
    )
    for location_data in new_location_rows:
        npi = int(location_data["npi"])
        matching_provider_set_keys = matches_by_npi.get(npi, set())
        if matching_provider_set_keys:
            provider_set_keys_by_npi[npi].update(matching_provider_set_keys)
            matched_location_rows.append(location_data)
    return len(matched_location_rows) - prior_match_count


async def _direct_group_ids_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    rate_scope: _ManifestRateScope,
) -> dict[int, set[str]] | None:
    """Expand a bounded rate group scope directly into its member NPIs."""
    if not rate_scope.group_ids or len(rate_scope.group_ids) > 1024:
        return None
    member_ids_by_group = await serving_override("_shared_graph_members_by_id", _shared_graph_members_by_id)(
        session,
        serving_tables,
        "provider_group_npi",
        rate_scope.group_ids,
    )
    group_ids_by_npi: dict[int, set[str]] = defaultdict(set)
    for group_id, member_ids in member_ids_by_group.items():
        for member_id in member_ids:
            npi = _ptg2_npi_from_member_id(member_id)
            if npi is not None:
                group_ids_by_npi[npi].add(group_id)
    return group_ids_by_npi if len(group_ids_by_npi) <= 200_000 else None


@dataclass
class _GraphLocationProbeState:
    matched_location_rows: list[dict[str, Any]] = field(default_factory=list)
    provider_set_keys_by_npi: dict[int, set[int]] = field(default_factory=lambda: defaultdict(set))
    seen_candidate_npis: set[int] = field(default_factory=set)
    filtered_candidates: _GraphLocationCandidates | None = None
    provider_set_coverage_required: bool = False

    def _retain_provider_set_witnesses(self) -> None:
        """Keep the first geo-qualified witness for each priced provider set."""

        covered_provider_set_keys: set[int] = set()
        witness_location_rows: list[dict[str, Any]] = []
        witness_provider_set_keys_by_npi: dict[int, set[int]] = {}
        for location_data in self.matched_location_rows:
            npi = int(location_data["npi"])
            uncovered_provider_set_keys = set(self.provider_set_keys_by_npi.get(npi, ())).difference(
                covered_provider_set_keys
            )
            if not uncovered_provider_set_keys:
                continue
            witness_location_rows.append(location_data)
            witness_provider_set_keys_by_npi[npi] = uncovered_provider_set_keys
            covered_provider_set_keys.update(uncovered_provider_set_keys)
        self.matched_location_rows = witness_location_rows
        self.provider_set_keys_by_npi = defaultdict(
            set,
            witness_provider_set_keys_by_npi,
        )

    def covered_provider_set_keys(self) -> set[int]:
        """Return priced provider sets proven to have a qualifying location."""

        return {
            int(provider_set_key)
            for provider_set_keys in self.provider_set_keys_by_npi.values()
            for provider_set_key in provider_set_keys
        }

    async def has_enough_after_append(
        self,
        session,
        serving_tables: PTG2ServingTables,
        args: dict[str, Any],
        rate_provider_set_keys: frozenset[int],
        candidate_location_rows: list[dict[str, Any]],
        *,
        taxonomy_filter_requested: bool,
        candidate_limit: int,
    ) -> bool:
        """Add one ordered address prefix and report when enough matches exist."""
        appended_count = await serving_override("_append_rate_matched_locations", _append_rate_matched_locations)(
            session,
            serving_tables,
            rate_provider_set_keys,
            candidate_location_rows,
            self.matched_location_rows,
            self.provider_set_keys_by_npi,
            self.seen_candidate_npis,
        )
        if self.provider_set_coverage_required:
            if taxonomy_filter_requested:
                raise PTG2ManifestArtifactError("PTG2 provider-set coverage cannot bypass a taxonomy filter")
            self._retain_provider_set_witnesses()
            return rate_provider_set_keys.issubset(self.covered_provider_set_keys())
        if not appended_count:
            return False
        current_candidates = _GraphLocationCandidates(
            self.matched_location_rows,
            dict(self.provider_set_keys_by_npi),
        )
        if not taxonomy_filter_requested:
            return len(self.matched_location_rows) >= candidate_limit
        self.filtered_candidates = await serving_override(
            "_taxonomy_filtered_candidates", _taxonomy_filtered_candidates
        )(
            session,
            args,
            current_candidates,
            candidate_limit,
        )
        return len(self.filtered_candidates.location_rows) >= candidate_limit

    def observed_match_count(
        self,
        *,
        taxonomy_filter_requested: bool,
    ) -> int:
        """Return matches relevant to the next density projection."""
        if self.provider_set_coverage_required:
            return len(self.covered_provider_set_keys())
        if taxonomy_filter_requested and self.filtered_candidates is not None:
            return len(self.filtered_candidates.location_rows)
        return len(self.matched_location_rows)

    def required_match_count(
        self,
        rate_provider_set_keys: frozenset[int],
        candidate_limit: int,
    ) -> int:
        """Return the exact target for the active traversal mode."""

        if self.provider_set_coverage_required:
            return len(rate_provider_set_keys)
        return candidate_limit

    def raise_unproven_bound(self) -> None:
        """Raise the typed failure for an unconsumed address source."""

        if self.provider_set_coverage_required:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        raise PTG2ManifestArtifactError("PTG2 location traversal reached its configured exactness bound")

    def result(self, *, taxonomy_filter_requested: bool) -> _GraphLocationCandidates:
        """Build the final candidate view after the bounded probe loop."""
        if taxonomy_filter_requested:
            return self.filtered_candidates or _GraphLocationCandidates([], {}, taxonomy_filtered=True)
        return _GraphLocationCandidates(
            self.matched_location_rows,
            dict(self.provider_set_keys_by_npi),
        )


def _graph_location_probe_batch_size(
    candidate_limit: int,
    *,
    taxonomy_filter_requested: bool,
) -> int:
    """Choose a bounded first probe that accounts for sparse taxonomies."""
    batch_size = min(max((candidate_limit * 3 + 1) // 2, 64), 1000)
    if taxonomy_filter_requested:
        return min(max(batch_size, candidate_limit * 16), 2000)
    return batch_size


def _next_graph_location_probe_limit(
    current_limit: int,
    *,
    batch_size: int,
    max_candidates: int,
    observed_matches: int,
    required_matches: int,
) -> int:
    """Grow a prefix probe from observed match density without changing its result set."""
    current_limit = max(int(current_limit), 1)
    batch_size = max(int(batch_size), 1)
    max_candidates = max(int(max_candidates), current_limit)
    minimum_growth = max(current_limit * 2, current_limit + batch_size)
    if observed_matches <= 0:
        proposed_limit = current_limit * 4
    else:
        required_matches = max(int(required_matches), 1)
        projected_limit = (current_limit * required_matches + int(observed_matches) - 1) // int(observed_matches)
        proposed_limit = projected_limit + max(projected_limit // 4, batch_size)
    return min(max(minimum_growth, proposed_limit), current_limit * 8, max_candidates)


def _is_graph_location_source_exhausted(
    candidate_location_rows: Sequence[dict[str, Any]],
    probe_limit: int,
) -> bool:
    """Return whether a location probe consumed the full available source."""
    if "_ptg_source_exhausted" in candidate_location_rows[0]:
        return bool(candidate_location_rows[0].get("_ptg_source_exhausted"))
    return len(candidate_location_rows) < probe_limit


def _graph_location_probe_setup(
    candidate_limit: int,
    batch_size: int,
    require_provider_set_coverage: bool,
) -> tuple[int, bool, _GraphLocationProbeState]:
    """Return the cap, rejection policy, and request-scoped probe state."""
    configured_match_limit = serving_override(
        "_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit
    )()
    return (
        max(configured_match_limit * 20, batch_size),
        candidate_limit > configured_match_limit and not require_provider_set_coverage,
        _GraphLocationProbeState(provider_set_coverage_required=require_provider_set_coverage),
    )


def _advance_unproven_graph_probe(
    probe_state: _GraphLocationProbeState,
    rate_provider_set_keys: frozenset[int],
    *,
    probe_limit: int,
    batch_size: int,
    max_candidates: int,
    candidate_limit: int,
    taxonomy_filter_requested: bool,
    should_reject_unproven_expansion: bool,
) -> int:
    """Advance a bounded graph probe or reject an unprovable expansion."""
    if should_reject_unproven_expansion:
        raise PTG2LocationScopeError(
            "Cost-ordered geographic provider search is too broad for exact "
            "online expansion. Narrow the ZIP radius, add an NPI or provider "
            "taxonomy filter, or set order_by=distance."
        )
    if probe_limit >= max_candidates:
        probe_state.raise_unproven_bound()
    return _next_graph_location_probe_limit(
        probe_limit,
        batch_size=batch_size,
        max_candidates=max_candidates,
        observed_matches=probe_state.observed_match_count(
            taxonomy_filter_requested=taxonomy_filter_requested,
        ),
        required_matches=probe_state.required_match_count(
            rate_provider_set_keys,
            candidate_limit,
        ),
    )


async def _paged_graph_candidates(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_provider_set_keys: frozenset[int],
    candidate_limit: int,
    *,
    require_provider_set_coverage: bool = False,
) -> _GraphLocationCandidates | None:
    """Scan indexed addresses in bounded pages and reverse-check graph membership."""
    is_provider_filter_requested = serving_override(
        "_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested
    )(args)
    batch_size = serving_override("_graph_location_probe_batch_size", _graph_location_probe_batch_size)(
        candidate_limit, taxonomy_filter_requested=is_provider_filter_requested
    )
    max_candidates, should_reject_unproven_expansion, probe_state = _graph_location_probe_setup(
        candidate_limit, batch_size, require_provider_set_coverage
    )
    probe_limit = batch_size
    while probe_limit <= max_candidates:
        candidate_location_rows = await serving_override("_membership_location_rows", _membership_location_rows)(
            session,
            serving_tables,
            args,
            candidate_npis=None,
            limit=probe_limit,
            offset=0,
        )
        if candidate_location_rows is None:
            return None
        if not candidate_location_rows:
            break
        has_enough_matches = await probe_state.has_enough_after_append(
            session,
            serving_tables,
            args,
            rate_provider_set_keys,
            candidate_location_rows,
            taxonomy_filter_requested=is_provider_filter_requested,
            candidate_limit=candidate_limit,
        )
        if has_enough_matches:
            return probe_state.result(taxonomy_filter_requested=is_provider_filter_requested)
        if _is_graph_location_source_exhausted(candidate_location_rows, probe_limit):
            break
        probe_limit = _advance_unproven_graph_probe(
            probe_state,
            rate_provider_set_keys,
            probe_limit=probe_limit,
            batch_size=batch_size,
            max_candidates=max_candidates,
            candidate_limit=candidate_limit,
            taxonomy_filter_requested=is_provider_filter_requested,
            should_reject_unproven_expansion=should_reject_unproven_expansion,
        )
    return probe_state.result(taxonomy_filter_requested=is_provider_filter_requested)


async def _graph_location_candidates(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_provider_set_keys: frozenset[int],
    candidate_limit: int,
    *,
    require_provider_set_coverage: bool = False,
) -> _GraphLocationCandidates | None:
    """Resolve nearby NPIs before intersecting the dense rate scope."""

    return await _paged_graph_candidates(
        session,
        serving_tables,
        args,
        rate_provider_set_keys,
        candidate_limit,
        require_provider_set_coverage=require_provider_set_coverage,
    )


async def _taxonomy_filtered_candidates(
    session,
    args: dict[str, Any],
    candidates: _GraphLocationCandidates,
    candidate_limit: int,
) -> _GraphLocationCandidates:
    """Apply provider taxonomy filters after graph membership resolution."""
    if candidates.taxonomy_filtered:
        return candidates
    if not candidates.location_rows:
        return _GraphLocationCandidates([], {}, taxonomy_filtered=True)
    matching_npis = set(
        await serving_override("_filter_npis_by_taxonomy", _filter_npis_by_taxonomy)(
            session,
            args,
            tuple(int(location["npi"]) for location in candidates.location_rows),
            limit=len(candidates.location_rows),
        )
    )
    filtered_location_rows = [
        location for location in candidates.location_rows if int(location["npi"]) in matching_npis
    ][:candidate_limit]
    filtered_provider_set_keys_by_npi = {
        int(location["npi"]): candidates.provider_set_keys_by_npi.get(int(location["npi"]), set())
        for location in filtered_location_rows
    }
    return _GraphLocationCandidates(
        filtered_location_rows,
        filtered_provider_set_keys_by_npi,
        taxonomy_filtered=True,
    )


def _graph_provider_data(
    location_data: dict[str, Any],
    enriched_data: dict[str, Any] | None,
    location_source: str,
    *,
    min_address_sources=0,
) -> dict[str, Any]:
    """Keep a filtered office atomic; preserve richer contacts for ordinary reads."""
    npi = int(location_data["npi"])
    provider_data_map = dict(enriched_data or {"npi": npi, "provider_name": "TiC provider"})
    location_fields = ("distance_miles", "location_hash")
    is_address_unproven = location_data.get(_PTG_UNPROVEN_ADDRESS_MARKER) is True
    if is_address_unproven:
        provider_data_map.update(
            {
                "state": None,
                "city": None,
                "zip5": None,
                "address_payload": json.dumps({}),
            }
        )
    elif (
        min_address_sources
        or _has_street_address_payload(location_data.get("address_payload"))
        or not _has_street_address_payload(provider_data_map.get("address_payload"))
    ):
        location_fields += ("state", "city", "zip5", "address_payload")
    provider_data_map.update({field: location_data.get(field) for field in location_fields})
    if is_address_unproven:
        provider_data_map.update({field: None for field in _PTG_LOCATION_CONTACT_FIELDS})
    else:
        provider_data_map.update(
            {
                field: location_data.get(field)
                for field in _PTG_LOCATION_CONTACT_FIELDS
                if min_address_sources or location_data.get(field) is not None
            }
        )
    provider_data_map["location_source"] = location_source
    provider_data_map["location_confidence_code"] = location_source
    return provider_data_map


def _has_street_address_payload(address_payload: Any) -> bool:
    if not address_payload:
        return False
    try:
        address_data = json.loads(address_payload) if isinstance(address_payload, str) else address_payload
    except TypeError, json.JSONDecodeError:
        return False
    if not isinstance(address_data, dict):
        return False
    return bool(str(address_data.get("first_line") or "").strip())


def _graph_providers_by_set(
    candidates: _GraphLocationCandidates,
    provider_data_by_npi: dict[int, dict[str, Any]],
    provider_set_ids_by_key: Mapping[int, str],
    location_source: str,
    *,
    min_address_sources=0,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]]:
    """Project matched dense provider-set keys onto response IDs."""
    provider_set_ids: set[str] = set()
    providers_by_set: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_npis_by_set: dict[str, set[int]] = defaultdict(set)
    for location_data in candidates.location_rows:
        npi = int(location_data["npi"])
        provider_data = _graph_provider_data(
            location_data,
            provider_data_by_npi.get(npi),
            location_source,
            **({"min_address_sources": min_address_sources} if min_address_sources else {}),
        )
        for provider_set_key in candidates.provider_set_keys_by_npi.get(npi, ()):
            provider_set_id = provider_set_ids_by_key.get(int(provider_set_key))
            if provider_set_id is None:
                continue
            if npi in seen_npis_by_set[provider_set_id]:
                continue
            seen_npis_by_set[provider_set_id].add(npi)
            provider_set_ids.add(provider_set_id)
            providers_by_set[provider_set_id].append(provider_data)
    return provider_set_ids, dict(providers_by_set)


async def _project_graph_candidates(
    session,
    serving_tables: PTG2ServingTables,
    candidates: _GraphLocationCandidates,
    *,
    plan_id: str,
    snapshot_id: str | None,
    source_key: str | None,
    include_provider_rows: bool = True,
    min_address_sources=0,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]] | None:
    """Enrich candidate NPIs and map dense provider-set keys to IDs."""
    provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for matching_provider_set_keys in (candidates.provider_set_keys_by_npi.values())
                for provider_set_key in matching_provider_set_keys
            }
        )
    )
    provider_set_ids_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        provider_set_keys,
    )
    if set(provider_set_ids_by_key) != set(provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 shared graph references a missing provider-set dictionary key")
    provider_set_ids = set(provider_set_ids_by_key.values())
    if not include_provider_rows:
        return provider_set_ids, {}
    enriched_provider_rows = await serving_override(
        "_enriched_provider_rows_for_npis", _enriched_provider_rows_for_npis
    )(
        session,
        npis=tuple(int(location["npi"]) for location in candidates.location_rows),
        limit=len(candidates.location_rows),
        plan_id=plan_id,
        snapshot_id=snapshot_id,
        source_key=source_key or serving_tables.source_key,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    provider_data_by_npi = {int(provider_data["npi"]): provider_data for provider_data in enriched_provider_rows or []}
    address_table = await serving_override("_ptg2_address_serving_table", _ptg2_address_serving_table)(
        session,
        _PTG2_LEGACY_ADDRESS_COLUMNS,
        require_legacy_available=True,
    )
    location_source = _ptg2_address_location_source(
        address_table or f"{serving_override('PTG2_SCHEMA', PTG2_SCHEMA)}.npi_address"
    )
    return _graph_providers_by_set(
        candidates,
        provider_data_by_npi,
        provider_set_ids_by_key,
        location_source,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
