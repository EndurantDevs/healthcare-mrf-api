# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Statewide price pages find plan members by state in the shared provider geo search, not a per-plan copy."""

import numpy as np
from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api.address_score_filter import parse_min_address_score
from api.network_address_scope import (
    current_network_address_scope,
    scoped_address_parameters,
    scoped_address_relation_sql,
)
from api.npi_address_score_helpers import _projection_facility_ownership_guard_sql
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PlanPricingProjectionUnavailable
from api.plan_pricing_projection_source import _pricing_address_relations, projection_provider_rows_for_npis
from api.plan_pricing_projection_v3_provider_cells import _normalized_taxonomy_codes, _state_fragment
from api.plan_pricing_shared_providers import _binding_members, _contains, shared_eligibility, shared_geo_search

_CHUNK = 4096
# Chunks one page reads before it stops short, its cursor at the scan position (large state and plan, little overlap).
MAX_PAGE_CHUNKS = 64
_COL_PROBE_SQL = text(
    "SELECT array_agg(attname::text) FROM pg_catalog.pg_attribute "
    "WHERE attrelid = to_regclass(:table_ref) AND attnum > 0 AND NOT attisdropped"
)


async def _table_column_set(session, table_ref: str) -> set[str]:
    """Return physical column names for table_ref, or an empty set when absent or mocked."""
    cols = await session.scalar(_COL_PROBE_SQL, {"table_ref": table_ref})
    return set(cols) if isinstance(cols, (list, tuple, set, frozenset)) else set()


async def _state_walk_ownership_guard(session, search) -> str:
    """Reject overlapping facility_anchor rows on Layout 8 shared geo search before pagination."""
    if getattr(search, "has_facility_ownership", False) or not hasattr(session, "scalar"):
        return ""
    if "location_key" not in await _table_column_set(session, search.table_sql):
        return ""
    is_scoped = current_network_address_scope() is not None
    address_relation, _own_rel, probe_relation, scope = _pricing_address_relations(use_scoped=is_scoped)
    pinned_cols = getattr(scope.manifest, "address_columns", None) if scope is not None else None
    col_set = set(pinned_cols) if pinned_cols else await _table_column_set(session, probe_relation)
    if "entity_type" not in col_set:
        return ""
    has_inferred_npi = "inferred_npi" in col_set
    if scope is not None and scope.legacy_checksums is None:
        proj_cols = (
            ("npi", "inferred_npi", "address_key", "entity_type", "type", "location_key")
            if has_inferred_npi
            else ("npi", "address_key", "entity_type", "type", "location_key")
        )
        own_relation = scoped_address_relation_sql(
            f"{contract.SCHEMA}.entity_address_unified", location_lookup=True, columns=proj_cols
        )
    else:
        own_relation = address_relation
    guard = _projection_facility_ownership_guard_sql("a", own_relation, has_inferred_npi=has_inferred_npi)
    return f" AND {guard}"


def _members_after(member_arrays, position, count):
    """The first `count` of the bindings' sorted member union above the position."""
    parts = [members[np.searchsorted(members, position, side="right") :][:count] for members in member_arrays]
    return np.unique(np.concatenate(parts))[:count] if parts else np.empty(0, dtype=np.int64)


def _member_count(member_arrays, low, high):
    """Members in (low, high], counted per binding: an upper bound on the union."""
    return sum(
        int(np.searchsorted(members, high, side="right") - np.searchsorted(members, low, side="right"))
        for members in member_arrays
    )


class _StateWalk:
    """Read eligible state NPIs above a position, from the state index or by probing members, whichever is sparser."""

    def __init__(self, session, search, state, args):
        self.session = session
        self.search = search
        self.state = state
        self.floor = parse_min_address_score(args)
        self.eligibility, self.parameter_by_name = shared_eligibility(args)
        self.ownership_guard: str | None = None

    async def npis(self, *, after=None, among=None, limit=None):
        """Eligible state NPIs above `after` (the first `limit`), or those among the given member NPIs."""
        if self.ownership_guard is None:
            self.ownership_guard = await _state_walk_ownership_guard(self.session, self.search)
        bound = "a.npi > :after" if among is None else "a.npi = ANY(CAST(:among AS bigint[]))"
        params_by_name = {
            **self.parameter_by_name,
            "state": self.state,
            **({"after": after} if among is None else {"among": among.tolist()}),
            **({"limit": limit} if limit else {}),
        }
        if self.ownership_guard and current_network_address_scope() is not None:
            params_by_name = scoped_address_parameters(params_by_name)
        result = await self.session.execute(
            text(f"""SELECT DISTINCT a.npi FROM {self.search.table_sql} a
                      WHERE a.pricing_state = :state AND {bound} AND {self.eligibility}{self.ownership_guard}
                      ORDER BY a.npi {"LIMIT :limit" if limit else ""}"""),
            params_by_name,
        )
        return np.asarray(result.scalars().all(), dtype=np.int64)


async def _member_hits(walk, member_arrays, after_npi, wanted):
    """Return (members with an eligible office in the state, in NPI order, at most `wanted`; scan position or None)."""
    found, position, is_probing_members = [], after_npi, False
    for _ in range(MAX_PAGE_CHUNKS):
        if is_probing_members:
            batch = _members_after(member_arrays, position, _CHUNK)
            if not batch.size:
                return found, None
            hits, position, is_done = await walk.npis(among=batch), int(batch[-1]), batch.size < _CHUNK
        else:
            state_npis = await walk.npis(after=position, limit=_CHUNK)
            is_member = np.zeros(state_npis.size, dtype=np.bool_)
            for members in member_arrays:
                is_member |= _contains(members, state_npis)
            hits, is_done = state_npis[is_member], state_npis.size < _CHUNK
            if not is_done:
                # Fewer members than state NPIs in this NPI range: probe members from here on.
                is_probing_members = _member_count(member_arrays, position, int(state_npis[-1])) < state_npis.size
                position = int(state_npis[-1])
        found.extend(hits.tolist())
        if len(found) >= wanted:
            return found[:wanted], None
        if is_done:
            return found, None
    return found, position


async def state_search(session, selection, minimum_sources):
    """Choose one state index for both cursor validation and this page's reads."""
    if selection.pricing_projection_contract != FACTOR_CONTRACT or minimum_sources:
        return None
    search = await shared_geo_search(session)
    return search if search is not None and search.has_state_index else None


async def shared_state_page(session, search, projection_id, ordinals, state, after_npi, limit, args):
    """Return one bounded NPI page with its eligible state fragments and continuation position."""
    if not ordinals:
        return (), {}, False, None
    walk = _StateWalk(session, search, state, args)
    member_arrays = [await _binding_members(session, projection_id, ordinal) for ordinal in ordinals]
    found, scan_position = await _member_hits(walk, member_arrays, after_npi, limit + 1)
    page_npis = tuple(found[:limit])
    try:
        fragments_by_npi = await _state_fragments(session, walk, page_npis) if page_npis else {}
    except ValueError as error:
        raise PlanPricingProjectionUnavailable("statewide provider offices are not readable yet") from error
    # A member with no assured, proven eligible office in the state has no fragment and is skipped like an ineligible one.
    return page_npis, fragments_by_npi, len(found) > limit or scan_position is not None, scan_position


async def _state_fragments(session, walk, npis):
    """Build the copy's state witness for each NPI from its best-ranked eligible office in the state."""
    rows_by_npi = await projection_provider_rows_for_npis(
        session, npis, address_state=walk.state, min_address_score=walk.floor
    )
    return {
        npi: _state_fragment(provider, _normalized_taxonomy_codes(provider))
        for npi, provider_rows in rows_by_npi.items()
        for provider in provider_rows
        if provider.get("state") == walk.state and provider.get("state_address_rank") == 1
    }
