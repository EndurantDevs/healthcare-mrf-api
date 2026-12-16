# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Statewide price pages from the shared geo search: walk direction, read cap, fragments and cursor."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import numpy as np
import pytest

from api import plan_pricing_shared_state as shared_state
from api import plan_pricing_state_scan as scan
from api.endpoint.pagination import PaginationParams
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PlanPricingProjectionUnavailable
from tests.test_plan_pricing_provider_state_witness import NPI, _state_provider
from tests.test_plan_pricing_state_scan import _args, _selection
from tests.test_plan_pricing_state_scan_adaptive import _install_cursor


class _Walk:
    """Answer state reads from fixed eligible state NPIs and record which side each read used."""

    def __init__(self, state_npis):
        self.state_npis = np.asarray(state_npis, dtype=np.int64)
        self.reads = []

    async def npis(self, *, after=None, among=None, limit=None):
        if among is not None:
            self.reads.append(("members", int(among.size)))
            return self.state_npis[np.isin(self.state_npis, among)]
        self.reads.append(("state", after))
        return self.state_npis[self.state_npis > after][:limit]


def _members(*values):
    return [np.asarray(sorted(values), dtype=np.int64)]


@pytest.mark.asyncio
async def test_walk_reads_the_state_while_it_is_sparser_than_the_members(monkeypatch):
    monkeypatch.setattr(shared_state, "_CHUNK", 4)
    walk = _Walk([10, 20, 30, 40, 50, 60])
    members = [np.arange(1, 100, dtype=np.int64), np.asarray([30, 60], dtype=np.int64)]

    assert await shared_state._member_hits(walk, members, 0, 3) == ([10, 20, 30], None)
    assert walk.reads == [("state", 0)]
    assert await shared_state._member_hits(walk, members, 40, 9) == ([50, 60], None)


@pytest.mark.asyncio
async def test_walk_probes_members_once_they_are_sparser(monkeypatch):
    monkeypatch.setattr(shared_state, "_CHUNK", 4)
    walk = _Walk(range(1, 1000))
    members = _members(2, 500, 700, 900, 950)

    assert await shared_state._member_hits(walk, members, 0, 9) == ([2, 500, 700, 900, 950], None)
    # One state read covers 1..4 and holds one member; the rest is probed member by member.
    assert walk.reads == [("state", 0), ("members", 4)]


@pytest.mark.asyncio
async def test_walk_stops_at_its_read_cap_with_the_scan_position(monkeypatch):
    monkeypatch.setattr(shared_state, "_CHUNK", 2)
    monkeypatch.setattr(shared_state, "MAX_PAGE_CHUNKS", 3)
    walk = _Walk(range(1, 100, 2))

    # Read 1: state 1..3 (members sparser, switch); reads 2-3: members 4..10, none in the state.
    assert await shared_state._member_hits(walk, _members(*range(2, 100, 2)), 0, 5) == ([], 10)


@pytest.mark.asyncio
async def test_state_page_builds_rank_one_fragments_from_eligible_offices(monkeypatch):
    search = SimpleNamespace(table_sql="geo", has_state_index=True)
    monkeypatch.setattr(shared_state, "shared_geo_search", AsyncMock(return_value=search))
    monkeypatch.setattr(shared_state, "_binding_members", AsyncMock(return_value=np.asarray([NPI], dtype=np.int64)))
    monkeypatch.setattr(shared_state, "_member_hits", AsyncMock(return_value=([NPI], None)))
    rows = AsyncMock(return_value={NPI: (_state_provider("48104", 1), _state_provider("48105", 2))})
    monkeypatch.setattr(shared_state, "projection_provider_rows_for_npis", rows)

    page = await shared_state.shared_state_page(object(), search, "projection", (0,), "MI", 0, 5, {})

    assert page[0] == (NPI,) and list(page[1]) == [NPI] and page[2:] == (False, None)
    assert b'"zip5":"48104"' in page[1][NPI]
    assert rows.await_args.kwargs == {"min_address_score": 45, "address_state": "MI"}
    # The same member in another state has no witness there, so it is skipped, not served.
    assert (await shared_state.shared_state_page(object(), search, "projection", (0,), "OH", 0, 5, {}))[1] == {}
    rows.side_effect = ValueError("pricing projection provider-state provenance is incomplete")
    with pytest.raises(PlanPricingProjectionUnavailable):
        await shared_state.shared_state_page(object(), search, "projection", (0,), "MI", 0, 5, {})
    selection = _selection(contract=FACTOR_CONTRACT)
    assert await shared_state.state_search(object(), selection, 0) is search
    assert await shared_state.state_search(object(), selection, 2) is None
    search.has_state_index = False
    assert await shared_state.state_search(object(), selection, 0) is None


@pytest.mark.asyncio
async def test_capped_page_resumes_after_its_scan_position(monkeypatch):
    _install_cursor(monkeypatch)
    afters = []

    async def provider_page(_session, _projection, _state, after_npi, _limit, _args, _options, _search):
        afters.append(after_npi)
        return ((), {}, True, 1000000500) if after_npi == 0 else ((), {}, False, None)

    monkeypatch.setattr(scan, "_provider_page", provider_page)
    pagination = PaginationParams(page=1, limit=4, offset=0, source="page")
    first = await scan.search_plan_pricing_state_scan(object(), _selection(), _args(), pagination)
    assert first["items"] == [] and first["pagination"]["has_more"] is True
    cursor_args = _args(cursor=first["pagination"]["next_cursor"])
    second = await scan.search_plan_pricing_state_scan(object(), _selection(), cursor_args, pagination)

    assert afters == [0, 1000000500]
    assert second["pagination"]["has_more"] is False


def test_cursor_fingerprint_binds_only_a_non_default_score_floor():
    fingerprint = scan._request_fingerprint
    assert fingerprint(_args(), "CPT", "93320", "MI", 4) == fingerprint(
        _args(min_address_score="45"), "CPT", "93320", "MI", 4
    )
    assert fingerprint(_args(), "CPT", "93320", "MI", 4) != fingerprint(
        _args(min_address_score="0"), "CPT", "93320", "MI", 4
    )


def _witness(npi, state):
    return {**_state_provider("48104", 1), "npi": npi, "state": state}


@pytest.mark.asyncio
async def test_page_skips_a_witness_without_lineage_and_checks_only_its_state(monkeypatch):
    from api import plan_pricing_projection_source as projection_source
    from api import ptg2_serving as serving

    kept, unproven, elsewhere = _witness(1, "MI"), _witness(2, "MI"), _witness(3, "OH")
    hydrated_rows = []

    async def drop_unproven(_session, rows, **_options):
        hydrated_rows.extend(rows)
        rows[:] = [row for row in rows if row is not unproven]
        return "available"

    monkeypatch.setattr(serving, "_is_relation_available", AsyncMock(return_value=True))
    monkeypatch.setattr(serving, "_hydrate_address_provenance", drop_unproven)
    await projection_source._hydrate_page_state_provenance(object(), [kept, unproven, elsewhere], "MI")

    assert hydrated_rows == [kept, unproven]
    assert (kept["state_address_rank"], unproven["state_address_rank"], elsewhere["state_address_rank"]) == (1, None, 1)
    # An unreadable evidence table must not read as a page of providers without offices.
    monkeypatch.setattr(serving, "_is_relation_available", AsyncMock(return_value=False))
    with pytest.raises(ValueError, match="unavailable"):
        await projection_source._hydrate_page_state_provenance(object(), [_witness(1, "MI")], "MI")


@pytest.mark.asyncio
async def test_state_cursor_expires_when_geo_generation_or_default_changes(monkeypatch):
    from api.address_score_filter import DEFAULT_MIN_ADDRESS_SCORE_ENV
    from api.billing_search_cursor import BillingSearchCursorError

    _install_cursor(monkeypatch)
    selection = _selection(contract=FACTOR_CONTRACT)
    search = SimpleNamespace(table_sql="geo_one", has_state_index=True)
    lookup = AsyncMock(return_value=search)
    monkeypatch.setattr(shared_state, "shared_geo_search", lookup)
    read = AsyncMock(return_value=((), {}, True, 1000000500))
    monkeypatch.setattr(shared_state, "shared_state_page", read)
    pagination = PaginationParams(page=1, limit=4, offset=0, source="page")
    first = await scan.search_plan_pricing_state_scan(object(), selection, _args(), pagination)
    assert lookup.await_count == 1 and read.await_args.args[1] is search
    cursor_args = _args(cursor=first["pagination"]["next_cursor"])
    for replacement in (SimpleNamespace(table_sql="geo_next", has_state_index=True), None):
        lookup.return_value = replacement
        with pytest.raises(BillingSearchCursorError):
            await scan.search_plan_pricing_state_scan(object(), selection, cursor_args, pagination)
    lookup.return_value = search
    monkeypatch.setenv(DEFAULT_MIN_ADDRESS_SCORE_ENV, "70")
    with pytest.raises(BillingSearchCursorError):
        await scan.search_plan_pricing_state_scan(object(), selection, cursor_args, pagination)
    assert read.await_count == 1
