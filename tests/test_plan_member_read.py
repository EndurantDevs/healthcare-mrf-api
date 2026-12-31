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
    geo_search = SimpleNamespace(
        table_sql="mrf.provider_geo_search_g33", has_address_score=True, has_telehealth_only=True
    )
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

    page_document = await plan_members.read_plan_member_page(session, query, geo_search=geo_search)

    assert page_document["total_count"] == 0 and page_document["providers"] == []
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


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_table", ["mrf.ptg2_v4_npi_scope", '"ptg_payload_1"."ptg2_v4_npi_scope"'])
async def test_single_snapshot_unfiltered_page_uses_index_order_and_caches_count(monkeypatch, scope_table):
    """Single-snapshot ptg2_v4_npi_scope (quoted or unquoted) uses index-ordered paging and snapshot-keyed counts."""
    plan_members.clear_plan_member_count_cache()
    scope_sql = f"SELECT npi FROM {scope_table} WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=(scope_sql, {"plan_scope_snapshot_keys_0": [801]})),
    )
    engine = object()

    class _BoundSession(_FakeSession):
        bind = engine

    session1 = _BoundSession([[{"total_count": 250, "page_npis": [1000000004, 1000000012]}]])
    query = plan_members.PlanMemberQuery(plan_release_id=_RELEASE_ID, membership_level="provider", limit=2, offset=0)
    page1 = await plan_members.read_plan_member_page(session1, query)
    assert page1["total_count"] == 250 and page1["has_more"] is True and "DISTINCT" not in session1.calls[0][0]
    assert (
        f"FROM {scope_table} WHERE snapshot_key = :single_snapshot_key ORDER BY npi LIMIT :limit OFFSET :offset"
        in (session1.calls[0][0])
    )
    assert session1.calls[0][1]["single_snapshot_key"] == 801

    session2 = _BoundSession([[{"page_npis": [1000000020]}]])
    page2 = await plan_members.read_plan_member_page(
        session2,
        plan_members.PlanMemberQuery(plan_release_id=_RELEASE_ID, membership_level="provider", limit=2, offset=2),
    )
    assert page2["total_count"] == 250 and [provider["npi"] for provider in page2["providers"]] == [1000000020]
    assert "COUNT(*)" not in session2.calls[0][0]

    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(return_value=(scope_sql, {"plan_scope_snapshot_keys_0": [809]})),
    )
    session3 = _BoundSession([[{"total_count": 260, "page_npis": [1000000004]}]])
    page3 = await plan_members.read_plan_member_page(session3, query)
    assert page3["total_count"] == 260 and "COUNT(*)" in session3.calls[0][0]

    detail_session = _BoundSession([[True], []])
    detail = await plan_members.read_plan_member_detail(
        detail_session, query, provider_system="npi", provider_id="1000000004"
    )
    assert detail["provider"]["npi"] == 1000000004
    assert f"FROM {scope_table} WHERE snapshot_key = :single_snapshot_key AND npi = :npi" in detail_session.calls[0][0]
    assert detail_session.calls[0][1] == {"single_snapshot_key": 809, "npi": 1000000004}


def _mock_network_provider_plan_delegation(monkeypatch, release_b: str):
    from api.endpoint import network_providers

    monkeypatch.setattr(
        plan_members,
        "plan_release_npi_scope",
        AsyncMock(
            return_value=(
                "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)",
                {"plan_scope_snapshot_keys_0": [801, 802]},
            )
        ),
    )
    monkeypatch.setattr(network_providers, "require_registry_auth", lambda _req: None)
    return network_providers, release_b


@pytest.mark.asyncio
async def test_multi_plan_member_delegation_and_single_plan_compat(monkeypatch):
    """Multi-plan healthporta_plan_ids resolve releases, union NPIs, and delegate from network_providers."""
    plan_a = "hpplan_" + "A" * 26
    plan_b = "hpplan_" + "B" * 26
    network_providers, release_b = _mock_network_provider_plan_delegation(monkeypatch, "hprelease_" + "2" * 26)
    sessions = iter(
        [
            _FakeSession(
                [
                    [
                        {"healthporta_plan_id": plan_a, "plan_release_id": _RELEASE_ID},
                        {"healthporta_plan_id": plan_b, "plan_release_id": release_b},
                    ],
                    [{"total_count": 2, "page_npis": [1000000004, 1000000012]}],
                ]
            ),
            _FakeSession(
                [
                    [{"healthporta_plan_id": plan_a, "plan_release_id": _RELEASE_ID}],
                    [{"total_count": 1, "page_npis": [1000000004]}],
                ]
            ),
        ]
    )

    @asynccontextmanager
    async def fake_snapshot(_request, *, is_spatial):
        assert is_spatial is False
        yield next(sessions), None

    monkeypatch.setattr(plan_members, "_plan_member_snapshot", fake_snapshot)
    repeated_query = f"healthporta_plan_ids={plan_b}&healthporta_plan_ids={plan_a}&membership_level=provider&limit=5"
    delegated_reply = await network_providers.network_provider_page(_request(repeated_query))
    delegated_json = json.loads(delegated_reply.body)
    assert (
        delegated_reply.status == 200 and delegated_reply.headers["x-plan-release-id"] == f"{_RELEASE_ID},{release_b}"
    )
    assert delegated_json["plan_release_ids"] == [_RELEASE_ID, release_b]
    assert [entry["npi"] for entry in delegated_json["providers"]] == [1000000004, 1000000012]

    single_reply = await network_providers.network_provider_page(
        _request(f"healthporta_plan_ids={plan_a}&membership_level=provider")
    )
    single_json = json.loads(single_reply.body)
    assert (
        single_reply.status == 200
        and single_json["plan_release_id"] == _RELEASE_ID
        and "plan_release_ids" not in single_json
    )

    fifty_plans = [f"hpplan_{index:026d}" for index in range(50)]
    fifty_query = "&".join(f"healthporta_plan_ids={plan_id}" for plan_id in fifty_plans) + "&membership_level=provider"
    parsed_fifty = plan_members._parse_query(_request(fifty_query), is_detail=False)
    assert len(parsed_fifty.healthporta_plan_ids) == 50 and network_providers._uses_plan_member_scope(
        _request(fifty_query)
    )


@pytest.mark.asyncio
async def test_multi_plan_member_not_found_and_conflict_rejection(monkeypatch):
    """Missing logical plans return 404 and conflicting or duplicate plan selectors return 400."""
    from api.endpoint import network_providers

    plan_a = "hpplan_" + "A" * 26
    plan_b = "hpplan_" + "B" * 26
    fake_session_missing = _FakeSession([[{"healthporta_plan_id": plan_a, "plan_release_id": _RELEASE_ID}]])

    @asynccontextmanager
    async def fake_missing_snapshot(_request, *, is_spatial):
        assert is_spatial is False
        yield fake_session_missing, None

    monkeypatch.setattr(plan_members, "_plan_member_snapshot", fake_missing_snapshot)
    monkeypatch.setattr(network_providers, "require_registry_auth", lambda _req: None)
    missing_reply = await plan_members.serve_plan_member_page(
        _request(f"healthporta_plan_ids={plan_a},{plan_b}&membership_level=provider")
    )
    assert missing_reply.status == 404
    assert json.loads(missing_reply.body) == {"error": {"code": "plan_member_not_found"}}

    for invalid_query in (
        f"network_ids=7&healthporta_plan_ids={plan_a}",
        f"plan_release_id={_RELEASE_ID}&healthporta_plan_ids={plan_a}",
        f"healthporta_plan_id={plan_a}&healthporta_plan_ids={plan_b}",
        f"healthporta_plan_ids={plan_a},{plan_a}",
        f"healthporta_plan_ids={plan_a}&healthporta_plan_ids={plan_a}",
    ):
        conflict_reply = await network_providers.network_provider_page(_request(invalid_query))
        assert conflict_reply.status == 400, invalid_query
