# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
from types import SimpleNamespace

import numpy as np
import pytest

from api import plan_pricing_geographic_factors as factors
from api import plan_pricing_shared_providers as shared
from api.plan_pricing_projection_contract import PlanPricingProjectionUnsupported


class _Offices:
    """Answer nearest-office scans from one distance-ordered list, honouring LIMIT :scan."""

    def __init__(self, offices):
        self.offices = offices
        self.scans = []

    async def execute(self, _statement, parameters):
        self.scans.append(parameters["scan"])
        return SimpleNamespace(all=lambda: self.offices[: parameters["scan"]])


class _Prices:
    def __init__(self, priced):
        self.priced = priced
        self.minimum_by_npi = {}

    async def selected_card_prices(self, _session, _schema, page):
        return {npi: (self.minimum_by_npi[npi], self.minimum_by_npi[npi], 1) for npi in page}


@pytest.mark.asyncio
async def test_nearest_scan_widens_until_the_window_holds_priced_providers(monkeypatch):
    offices = [SimpleNamespace(npi=npi, address_key=None, zip5="10001", meters=npi) for npi in range(1, 2001)]
    # A priced provider's second, farther office must not move it or count twice.
    offices.insert(100, SimpleNamespace(npi=100, address_key="far", zip5="10002", meters=100.5))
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
    # At the scan bound the caller prices the whole radius instead of paging past what it found.
    monkeypatch.setattr(shared, "MAX_SCANNED_OFFICES", 1024)
    assert await shared._nearest_priced(_Offices(offices), _Prices({1999}), "schema", None, {}, 3) is None


@pytest.mark.asyncio
async def test_area_fallback_orders_by_distance_and_reports_a_lower_bound():
    offices = [SimpleNamespace(npi=npi, address_key=None, zip5="10001", meters=10.0 - npi) for npi in (1, 2)]
    prices = _Prices({1, 2})
    prices.minimum_by_npi = {1: 5, 2: 9}
    page, priced_count, is_exhausted = await shared._nearest_from_area(
        _Offices(offices), prices, "schema", None, {"scan": 10}, 1
    )
    assert [office.npi for office, _ in page] == [2] and (priced_count, is_exhausted) == (2, False)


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
