# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
from types import SimpleNamespace

import numpy as np
import pytest

from api import plan_pricing_geographic_factors as factors
from api import plan_pricing_shared_providers as shared
from api.plan_pricing_projection_contract import PlanPricingProjectionUnsupported


@pytest.mark.asyncio
async def test_office_evidence_batches_only_candidate_pairs():
    queries = []

    async def verify(_statement, parameters):
        pairs = list(zip(parameters["npis"], parameters["cells"], strict=True))
        queries.append(pairs)
        return [pair for pair in pairs if pair != (101, "10001")]

    bit_by_cell = {"10003": 1, "10001": 2, "10002": 4}
    prefix = dict.fromkeys(range(1000, 1255), 0b010)
    mask_by_npi = {**prefix, 101: 0b111, 102: 0b010, 103: 0b100}
    result = await shared._assured_cells(SimpleNamespace(execute=verify), mask_by_npi, bit_by_cell, {})
    assert [len(batch) for batch in queries] == [256, 4]
    assert queries[0][-1] == (101, "10003")
    assert queries[1] == [(101, "10001"), (101, "10002"), (102, "10001"), (103, "10002")]
    assert result == {**prefix, 101: 0b101, 102: 0b010, 103: 0b100}


class _Offices:
    """Expose one forward-only cursor, including short reads at the end of the radius."""

    def __init__(self, offices):
        self.offices = offices
        self.scans = []
        self.closed = False

    async def stream(self, _statement, parameters):
        self.offices = self.offices[: parameters["probe"]]
        return self

    async def fetchmany(self, size):
        self.scans.append(size)
        batch, self.offices = self.offices[:size], self.offices[size:]
        return batch

    async def execute(self, _statement, parameters):
        return [(npi, npi) for npi in parameters["locations"]]

    async def close(self):
        self.closed = True


class _Prices:
    def __init__(self, priced):
        self.priced = priced
        self.minimum_by_npi = {}

    async def selected_card_prices(self, _session, _schema, page):
        return {npi: (self.minimum_by_npi[npi], self.minimum_by_npi[npi], 1) for npi in page}


@pytest.mark.asyncio
async def test_nearest_scan_widens_until_the_window_holds_priced_providers(monkeypatch):
    offices = [SimpleNamespace(npi=npi, location_key=npi, zip5="10001", meters=npi) for npi in range(1, 2001)]
    # A priced provider's second, farther office must not move it or count twice.
    offices.insert(100, SimpleNamespace(npi=100, location_key=100, zip5="10002", meters=100.5))
    prices = _Prices({npi for npi in range(1, 1001) if npi % 100 == 0})

    async def read_vectors(_session, _schema, read_prices, cells_by_npi):
        read_prices.minimum_by_npi |= {npi: npi for npi in cells_by_npi if npi in read_prices.priced}

    monkeypatch.setattr(factors, "_read_member_vectors", read_vectors)
    session = _Offices(offices)
    page, priced_count, is_exhausted = await shared._nearest_priced(session, prices, "schema", None, {}, 3)
    assert [office.npi for office, _ in page] == [100, 200, 300] and page[0][0].meters == 100
    assert session.scans == [256, 1024] and (priced_count, is_exhausted) == (10, False)
    page, priced_count, is_exhausted = await shared._nearest_priced(
        _Offices(offices[:5]), _Prices({2}), "schema", None, {}, 3
    )
    assert [office.npi for office, _ in page] == [2] and (priced_count, is_exhausted) == (1, True)
    # Priced providers on either side of a batch boundary retain the same order and the nearest office.
    monkeypatch.setattr(shared, "MAX_SCANNED_OFFICES", 256)
    offices.insert(500, SimpleNamespace(npi=100, location_key=100, zip5="10002", meters=499.5))
    page, count, exhausted = await shared._nearest_priced(
        _Offices(offices), _Prices({100, 1999}), "schema", None, {}, 3
    )
    assert [office.npi for office, _ in page] == [100, 1999] and page[0][0].meters == 100
    assert (count, exhausted) == (2, True)
    assert session.closed

    # A true work bound closes the cursor and fails explicitly instead of changing geographic eligibility.
    monkeypatch.setattr(shared, "_MAX_AREA_ROWS", 256)
    over_limit = _Offices(offices)
    with pytest.raises(PlanPricingProjectionUnsupported, match="work bound"):
        await shared._nearest_priced(over_limit, _Prices({100, 1999}), "schema", None, {}, 3)
    assert over_limit.closed


def test_only_a_radius_distance_order_reads_nearest_first():
    assert shared.uses_nearest_order({"order_by": "distance", "zip5": "10001", "zip_radius_miles": "5"})
    assert not shared.uses_nearest_order({"order_by": "distance", "zip5": "10001"})
    assert not shared.uses_nearest_order({"order_by": "price", "lat": 1, "long": 2, "radius_miles": 5})
    with pytest.raises(PlanPricingProjectionUnsupported):
        shared.uses_nearest_order({"order_by": "distance", "order": "desc", "radius_miles": 5})


def test_member_lookup_matches_sorted_binding_members():
    members = np.asarray([3, 7, 11], dtype=np.int64)
    assert shared._contains(members, np.asarray([1, 3, 8, 11, 12], dtype=np.int64)).tolist() == [
        False,
        True,
        False,
        True,
        False,
    ]
    assert not shared._contains(np.asarray([], dtype=np.int64), np.asarray([5], dtype=np.int64)).any()
