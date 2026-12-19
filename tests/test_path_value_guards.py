# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""URL path values that cannot name a record answer 404 before any query runs."""

import types

import pytest
import sanic.exceptions

from api.endpoint.issuer import get_issuer_data
from api.endpoint.plan import get_plan


class UnqueriedSession:
    async def execute(self, *_args, **_kwargs):
        raise AssertionError("the database must not be asked")


def _request():
    return types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=UnqueriedSession()))


@pytest.mark.asyncio
@pytest.mark.parametrize("issuer_id", ["abc", "-1", "1.5", "2147483648", "99999999999999999999", "１２３"])
async def test_issuer_lookup_rejects_values_that_are_not_issuer_ids(issuer_id):
    with pytest.raises(sanic.exceptions.NotFound):
        await get_issuer_data(_request(), issuer_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("year", ["abcd", "20x7", "-202", "20270", "99999999999999999999", "２０２７"])
async def test_plan_lookup_rejects_values_that_are_not_plan_years(year):
    with pytest.raises(sanic.exceptions.NotFound):
        await get_plan(_request(), "72001KY0020002", year)
