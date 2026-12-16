# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise office filtering through the request and projection dispatchers."""

from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import InvalidUsage
from sanic.request.parameters import RequestParameters

from api import plan_pricing_geographic_cards as cards
from api import plan_pricing_geographic_factors as factors
from api import plan_pricing_projection_read as reader
from api import ptg2_serving as serving
from api.endpoint import pricing
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PlanPricingProjectionUnsupported
from tests.ptg2_factorized_card_support import factorized_selection
from tests.test_plan_pricing_state_scan import _args as state_args
from tests.test_pricing_api import make_request


def _request(monkeypatch, options_by_name, scores):
    selection = factorized_selection(contract=FACTOR_CONTRACT)
    monkeypatch.setattr(pricing, "resolve_plan_release_serving", AsyncMock(return_value=selection))
    values_by_name = {
        "code_system": "CPT",
        "code": "70551",
        **options_by_name,
        "plan_release_id": selection.plan_release_id,
    }
    args = RequestParameters({name: [value] for name, value in values_by_name.items()})
    if scores:
        args["min_address_score"] = scores
    return make_request([], args=args)


@pytest.mark.asyncio
@pytest.mark.parametrize("providers", ["true", "false"])
@pytest.mark.parametrize("score", [None, "", "0", "85"])
async def test_zip_pricing_forwards_only_explicit_scores(monkeypatch, providers, score):
    options_by_name = {"view": "card", "zip5": "60601", "zip_radius_miles": "0", "include_providers": providers}
    request = _request(monkeypatch, options_by_name, [score] if score is not None else [])
    prices = AsyncMock(return_value=factors.GeographicPrices(("60601",)))
    monkeypatch.setattr(cards if providers == "true" else factors, "geographic_prices", prices)
    assert (await pricing.list_providers_by_procedure(request)).status == 200
    prices.assert_awaited_once()
    filters = prices.await_args.args[5]
    if score in (None, ""):
        assert "min_address_score" not in filters
    else:
        assert filters["min_address_score"] == int(score)


@pytest.mark.asyncio
@pytest.mark.parametrize("order_by", ["distance", "distance_miles"])
async def test_distance_order_reaches_shared_cards(monkeypatch, order_by):
    options_by_name = {"view": "card", "lat": "41", "long": "-87", "order_by": order_by, "radius_miles": "5"}
    request = _request(monkeypatch, options_by_name, ["0"])
    nearest = AsyncMock(return_value=(serving._FactorizedCardCandidateSelection({}, 0, True), []))
    monkeypatch.setattr(serving, "_plan_pricing_projection_geo_cells", AsyncMock(return_value=["60601"]))
    monkeypatch.setattr(cards, "nearest_cards", nearest)
    assert (await pricing.list_providers_by_procedure(request)).status == 200
    nearest.assert_awaited_once()
    assert nearest.await_args.args[-2]["min_address_score"] == 0


@pytest.mark.asyncio
async def test_state_scan_receives_explicit_zero(monkeypatch):
    request = _request(monkeypatch, state_args(), ["0"])
    scan = AsyncMock(return_value={"items": []})
    monkeypatch.setattr(pricing, "search_plan_pricing_state_scan", scan)
    assert (await pricing.list_providers_by_procedure(request)).status == 200
    assert scan.await_args.args[2]["min_address_score"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("options_by_name", [state_args(), {"view": "card"}, {"include_providers": "false"}])
@pytest.mark.parametrize("scores", [["0", "85"], ["", "85"], ["101"]])
async def test_invalid_scores_fail_before_shared_reads(monkeypatch, options_by_name, scores):
    request = _request(monkeypatch, options_by_name, scores)
    with pytest.raises(InvalidUsage, match="min_address_score"):
        await pricing.list_providers_by_procedure(request)


def test_distance_exemption_is_limited_to_shared_cards():
    filters_by_name = {"view": "card", "code_system": "CPT", "code": "70551", "order_by": "distance"}
    with pytest.raises(PlanPricingProjectionUnsupported, match="order_by"):
        reader._validated_projection_request(factorized_selection(), filters_by_name)
    selection = factorized_selection(contract=FACTOR_CONTRACT)
    assert reader._validated_projection_request(selection, {**filters_by_name, "include_providers": "false"}) is None
    with pytest.raises(PlanPricingProjectionUnsupported, match="specialty"):
        reader._validated_projection_request(selection, {**filters_by_name, "specialty": "trauma"})
