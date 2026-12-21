# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for CMS Medicare facility affiliation profile composition."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import DBAPIError

from api import provider_profile as profile_api
from api import provider_profile_facility_affiliation as fac_api

NPI = 1000000004


def _sample_rows():
    return [
        {
            "year": 2024,
            "medicare_ccn": "990001",
            "facility_type": "hospital",
            "affiliation_rank": 1,
            "facility_name": "EXAMPLE GENERAL HOSPITAL",
            "city": "EXAMPLETOWN",
            "state": "EX",
            "overall_star_rating": 5.0,
            "source": "cms_27ea-46a8",
            "updated_at": datetime(2026, 12, 19, 10, 0, 0),
        },
        {
            "year": 2024,
            "medicare_ccn": "990002",
            "facility_type": "hospital",
            "affiliation_rank": 2,
            "facility_name": "SECOND MEDICAL CENTER",
            "city": "EXAMPLEVILLE",
            "state": "EX",
            "overall_star_rating": None,
            "source": "cms_27ea-46a8",
            "updated_at": datetime(2026, 12, 19, 10, 0, 0),
        },
    ]


def test_facility_affiliation_projection_and_composition():
    projection = fac_api.cms_facility_affiliation_projection(NPI, _sample_rows())
    assert projection is not None
    assert projection["generation_id"] == "cms_27ea-46a8:2024"
    assert projection["source"]["source_key"] == fac_api.SOURCE_KEY
    items = projection["categories"]["affiliations"]["items"]
    assert len(items) == 2
    assert items[0]["display"] == "EXAMPLE GENERAL HOSPITAL (EXAMPLETOWN, EX)"
    assert items[0]["value"]["medicare_ccn"] == "990001"
    assert items[0]["value"]["overall_star_rating"] == 5.0
    assert "overall_star_rating" not in items[1]["value"]

    merged = profile_api.merge_state_profile_projection(NPI, None, projection)
    profile = profile_api.compose_provider_profile(NPI, state_projection=merged, fhir_profile=None)
    assert profile is not None
    assert profile["categories"]["affiliations"]["availability"] == "available"
    assert profile["categories"]["affiliations"]["total"] == 2
    assert any("facility affiliations" in ctx.lower() for ctx in profile["important_context"])

    # Source-filtered profile must preserve facility affiliations (no street address fields)
    filtered = profile_api.compose_source_filtered_profile(NPI, 2, state_projection=merged, fhir_profile=None)
    assert filtered is not None
    assert filtered["categories"]["affiliations"]["total"] == 2
    assert filtered["categories"]["affiliations"]["items"][0]["value"]["city"] == "EXAMPLETOWN"


def test_empty_rows_return_none():
    assert fac_api.cms_facility_affiliation_projection(NPI, []) is None


@pytest.mark.asyncio
async def test_missing_table_returns_none_without_failing(monkeypatch):
    class _MissingSession:
        async def execute(self, statement, params=None):
            orig = type("PgError", (Exception,), {"sqlstate": "42P01"})()
            raise DBAPIError(str(statement), {}, orig)

    @asynccontextmanager
    async def transaction():
        yield _MissingSession()

    monkeypatch.setattr(fac_api, "db", SimpleNamespace(transaction=transaction))
    assert await fac_api.fetch_cms_facility_affiliation_projection(NPI) is None
