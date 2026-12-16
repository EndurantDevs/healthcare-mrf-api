# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Statewide price pages find plan members by state in the shared provider geo search, not a per-plan copy."""

import numpy as np
from sqlalchemy import text

from api.address_score_filter import parse_min_address_score
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PlanPricingProjectionUnavailable
from api.plan_pricing_projection_source import projection_provider_rows_for_npis
from api.plan_pricing_projection_v3_provider_cells import _normalized_taxonomy_codes, _state_fragment
from api.plan_pricing_shared_providers import _binding_members, _contains, shared_eligibility, shared_geo_search

_CHUNK = 4096
# Chunks one page reads before it stops short, its cursor at the scan position (large state and plan, little overlap).
MAX_PAGE_CHUNKS = 64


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

    async def npis(self, *, after=None, among=None, limit=None):
        """Eligible state NPIs above `after` (the first `limit`), or those among the given member NPIs."""
        bound = "a.npi > :after" if among is None else "a.npi = ANY(CAST(:among AS bigint[]))"
        result = await self.session.execute(
            text(f"""SELECT DISTINCT a.npi FROM {self.search.table_sql} a
                      WHERE a.pricing_state = :state AND {bound} AND {self.eligibility}
                      ORDER BY a.npi {"LIMIT :limit" if limit else ""}"""),
            {
                **self.parameter_by_name,
                "state": self.state,
                **({"after": after} if among is None else {"among": among.tolist()}),
                **({"limit": limit} if limit else {}),
            },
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
