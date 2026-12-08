# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for plan-scoped provider membership and office reads."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import plan_member_read as plan_members

_RELEASE_ID = "hprelease_" + "1" * 26
_LOC_A = "11111111-1111-4111-8111-111111111111"
_LOC_B = "22222222-2222-4222-8222-222222222222"
_KEY_A = "a" * 64
_KEY_B = "b" * 64


class _MappingResult:
    def __init__(self, rows):
        self._rows = rows

    def mappings(self):
        return self

    def one(self):
        return self._rows[0]

    def all(self):
        return list(self._rows)

    def scalar(self):
        return self._rows[0] if self._rows else None


class _FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls: list[tuple[str, dict]] = []

    async def execute(self, statement, params=None):
        self.calls.append((str(statement), dict(params or {})))
        return _MappingResult(self._responses.pop(0))


def _request(query_string: str = "", body: bytes = b""):
    return SimpleNamespace(query_string=query_string, body=body, args={})


@pytest.mark.parametrize(
    "query_string",
    [
        "",
        "plan_release_id=bad",
        f"plan_release_id={_RELEASE_ID}&unknown=1",
        f"plan_release_id={_RELEASE_ID}&plan_release_id={_RELEASE_ID}",
        f"plan_release_id={_RELEASE_ID}&limit=0",
        f"plan_release_id={_RELEASE_ID}&limit=101",
        f"plan_release_id={_RELEASE_ID}&offset=1000001",
        f"plan_release_id={_RELEASE_ID}&membership_level=unknown",
        f"plan_release_id={_RELEASE_ID}&membership_level=provider&location_id={_LOC_A}",
        f"plan_release_id={_RELEASE_ID}&membership_level=provider&lat=25.7&long=-80.1&radius_miles=5",
        f"plan_release_id={_RELEASE_ID}&membership_level=provider&min_address_sources=1",
        f"plan_release_id={_RELEASE_ID}&membership_level=provider&min_address_score=45",
        f"plan_release_id={_RELEASE_ID}&lat=25.7",
        f"plan_release_id={_RELEASE_ID}&lat=25.7&long=-80.1&radius_miles=101",
        f"plan_release_id={_RELEASE_ID}&min_address_score=101",
    ],
)
@pytest.mark.asyncio
async def test_serve_plan_member_page_rejects_invalid_queries(query_string):
    reply = await plan_members.serve_plan_member_page(_request(query_string))
    assert reply.status == 400
    assert json.loads(reply.body) == {"error": {"code": "plan_member_request_invalid"}}
    assert reply.headers["cache-control"] == "private, no-store"


@pytest.mark.asyncio
async def test_serve_plan_member_detail_rejects_invalid_selector_and_provider_level():
    bad_level = await plan_members.serve_plan_member_detail(
        _request(f"plan_release_id={_RELEASE_ID}&membership_level=provider"), "npi", "1000000004"
    )
    assert bad_level.status == 400
    bad_page_arg = await plan_members.serve_plan_member_detail(
        _request(f"plan_release_id={_RELEASE_ID}&limit=10"), "npi", "1000000004"
    )
    assert bad_page_arg.status == 400
    bad_id = await plan_members.serve_plan_member_detail(
        _request(f"plan_release_id={_RELEASE_ID}"), "npi", "not-an-npi"
    )
    assert bad_id.status == 400


@pytest.mark.asyncio
async def test_read_plan_member_page_provider_level(monkeypatch):
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=("SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:k)", {"k": [1]})),
    )
    session = _FakeSession([[{"total_count": 3, "page_npis": [1000000004, 1000000012]}]])
    query = plan_members.PlanMemberQuery(plan_release_id=_RELEASE_ID, membership_level="provider", limit=2, offset=0)

    payload = await plan_members.read_plan_member_page(session, query)

    assert payload == {
        "membership_level": "provider",
        "plan_release_id": _RELEASE_ID,
        "total_count": 3,
        "limit": 2,
        "offset": 0,
        "has_more": True,
        "providers": [
            {"provider_system": "npi", "provider_id": "1000000004", "display_name": None, "npi": 1000000004},
            {"provider_system": "npi", "provider_id": "1000000012", "display_name": None, "npi": 1000000012},
        ],
    }
    assert len(session.calls) == 1
    assert "plan_members AS MATERIALIZED" in session.calls[0][0]


def _office_record(
    npi: int,
    location_id: str,
    location_key: str,
    entity_name: str,
    first_line: str,
    *,
    second_line: str | None = None,
    lat: float | None = 25.76,
    long: float | None = -80.19,
):
    return {
        "npi": npi,
        "location_id": location_id,
        "location_key": location_key,
        "entity_name": entity_name,
        "first_line": first_line,
        "second_line": second_line,
        "city_name": "Example City",
        "state_name": "FL",
        "postal_code": "33101",
        "country_code": "US",
        "lat": lat,
        "long": long,
    }


@pytest.mark.asyncio
async def test_read_plan_member_page_bare_office_hydrates_deduped_sorted_locations(monkeypatch):
    """Deduplicate offices, sort by location_id, and null unpaired coordinates."""
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=("SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:k)", {"k": [1]})),
    )
    session = _FakeSession(
        [
            [{"total_count": 2, "page_npis": [1000000004, 1000000012]}],
            [
                _office_record(1000000004, _LOC_B, _KEY_B, "Example Clinic B", "200 Oak St", second_line=""),
                _office_record(
                    1000000004,
                    _LOC_A,
                    _KEY_A,
                    "Example Clinic A",
                    "100 Main St",
                    second_line="Ste 2",
                    lat=25.77,
                    long=None,
                ),
                _office_record(1000000004, _LOC_A, _KEY_A, "Duplicate Office", "100 Main St", lat=25.77, long=-80.20),
            ],
        ]
    )
    query = plan_members.PlanMemberQuery(plan_release_id=_RELEASE_ID, membership_level="office", limit=50, offset=0)

    page_document = await plan_members.read_plan_member_page(session, query)

    assert page_document["total_count"] == 2 and page_document["has_more"] is False
    first_provider, second_provider = page_document["providers"]
    assert first_provider["display_name"] == "Duplicate Office"
    assert [loc["location_id"] for loc in first_provider["locations"]] == [_LOC_A, _LOC_B]
    assert first_provider["locations"][0]["lat"] is None and first_provider["locations"][0]["long"] is None
    assert first_provider["locations"][1]["lat"] == 25.76 and first_provider["locations"][1]["long"] == -80.19
    assert second_provider == {
        "provider_system": "npi",
        "provider_id": "1000000012",
        "display_name": None,
        "npi": 1000000012,
        "locations": [],
    }


@pytest.mark.asyncio
async def test_read_plan_member_page_spatial_uses_geo_search_full_join(monkeypatch):
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=("SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:k)", {"k": [1]})),
    )
    session = _FakeSession([[{"total_count": 0, "page_npis": []}]])
    geo_search = SimpleNamespace(table_sql="mrf.provider_geo_search_g33", has_address_score=True)
    query = plan_members.PlanMemberQuery(
        plan_release_id=_RELEASE_ID,
        membership_level="office",
        limit=25,
        offset=0,
        lat=25.76,
        long=-80.19,
        radius_miles=10.0,
        min_address_score=45,
    )

    payload = await plan_members.read_plan_member_page(session, query, geo_search=geo_search)

    assert payload["total_count"] == 0 and payload["providers"] == []
    sql, params = session.calls[0]
    assert "mrf.provider_geo_search_g33" in sql
    assert "FULL JOIN plan_members AS pm" in sql
    assert "EXISTS (SELECT 1 FROM plan_members)" in sql
    assert "a.address_score >= :min_address_score" in sql
    assert params["min_address_score"] == 45


@pytest.mark.asyncio
async def test_read_plan_member_detail_membership_and_filter_semantics(monkeypatch):
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=("SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:k)", {"k": [1]})),
    )
    query = plan_members.PlanMemberQuery(plan_release_id=_RELEASE_ID, membership_level="office", limit=50, offset=0)

    with pytest.raises(plan_members.PlanMemberNotFound):
        await plan_members.read_plan_member_detail(
            _FakeSession([]), query, provider_system="manual", provider_id=_LOC_A
        )

    with pytest.raises(plan_members.PlanMemberNotFound):
        await plan_members.read_plan_member_detail(
            _FakeSession([[False]]), query, provider_system="npi", provider_id="1000000020"
        )

    # Spatial filter with zero matching offices returns 404.
    spatial_query = plan_members.PlanMemberQuery(
        plan_release_id=_RELEASE_ID,
        membership_level="office",
        limit=50,
        offset=0,
        lat=25.76,
        long=-80.19,
        radius_miles=5.0,
    )
    with pytest.raises(plan_members.PlanMemberNotFound):
        await plan_members.read_plan_member_detail(
            _FakeSession([[True], []]), spatial_query, provider_system="npi", provider_id="1000000004"
        )

    # min_address_sources filter with zero matching offices keeps in-network provider with locations=[].
    source_query = plan_members.PlanMemberQuery(
        plan_release_id=_RELEASE_ID, membership_level="office", limit=50, offset=0, min_address_sources=3
    )
    detail = await plan_members.read_plan_member_detail(
        _FakeSession([[True], []]), source_query, provider_system="npi", provider_id="1000000004"
    )
    assert detail["provider"]["locations"] == []
    assert detail["plan_release_id"] == _RELEASE_ID


@pytest.mark.asyncio
async def test_serve_plan_member_page_sets_private_and_release_headers(monkeypatch):
    @asynccontextmanager
    async def snapshot(_request, *, is_spatial):
        assert is_spatial is False
        yield _FakeSession([[{"total_count": 1, "page_npis": [1000000004]}]]), None

    monkeypatch.setattr(plan_members, "_plan_member_snapshot", snapshot)
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=("SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:k)", {"k": [1]})),
    )
    reply = await plan_members.serve_plan_member_page(
        _request(f"plan_release_id={_RELEASE_ID}&membership_level=provider&limit=10&offset=0")
    )
    assert reply.status == 200
    assert reply.headers["cache-control"] == "private, no-store"
    assert reply.headers["x-plan-release-id"] == _RELEASE_ID
    body = json.loads(reply.body)
    assert body["total_count"] == 1 and body["providers"][0]["npi"] == 1000000004


@pytest.mark.asyncio
async def test_serve_plan_member_page_maps_oversized_response_to_503(monkeypatch):
    """Map oversized JSON responses from _encode_bounded_json to 503 plan_member_unavailable."""

    @asynccontextmanager
    async def snapshot(_request, *, is_spatial):
        assert is_spatial is False
        yield _FakeSession([[{"total_count": 1, "page_npis": [1000000004]}]]), None

    monkeypatch.setattr(plan_members, "_plan_member_snapshot", snapshot)
    monkeypatch.setattr(plan_members, "MAX_RESPONSE_BYTES", 16)
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=("SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:k)", {"k": [1]})),
    )
    reply = await plan_members.serve_plan_member_page(
        _request(f"plan_release_id={_RELEASE_ID}&membership_level=provider&limit=10&offset=0")
    )
    assert reply.status == 503
    assert json.loads(reply.body) == {"error": {"code": "plan_member_unavailable"}}
    assert reply.headers["cache-control"] == "private, no-store"
    assert reply.headers["x-plan-release-id"] == _RELEASE_ID
