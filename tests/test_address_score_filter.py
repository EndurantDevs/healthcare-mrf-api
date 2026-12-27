# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for calibrated V5 ``min_address_score`` parsing, SQL, and rollout guards."""

from __future__ import annotations

import pytest
from sanic.exceptions import InvalidUsage
from sanic.request.parameters import RequestParameters
from sqlalchemy import Column, MetaData, SmallInteger, String, Table

from api import address_score_filter as address_score_filter_module
from api.address_score_filter import (
    ADDRESS_SCORE_FALLBACK_HEADER,
    ADDRESS_SCORE_FILTER_CONTRACT,
    ADDRESS_SCORE_FILTER_HEADER,
    DEFAULT_HYBRID_FALLBACK_SCORE,
    DEFAULT_MIN_ADDRESS_SCORE,
    acknowledge_address_score_filter,
    address_score_filter,
    address_score_filter_sql,
    apply_score_fallback_meta,
    default_hybrid_fallback_score,
    default_min_address_score,
    filter_address_score_list,
    filter_address_score_rows,
    filter_address_score_with_meta,
    is_strict_address_score,
    network_geo_score_filter_sql,
    parse_min_address_score,
    parse_min_address_score_with_flag,
    with_score_fallback_header,
)
from api.provider_geo_search import ProviderGeoSearch, nearby_search_fields, provider_geo_search_sql
from api.provider_geo_sql import NearbySqlQuery
from process import network_geo_search, provider_geo_search
from process.network_stats_sql import DEFAULT_VERIFIED_ADDRESS_SCORE, verified_address_score_predicate


def test_parse_min_address_score_defaults_and_overrides(monkeypatch):
    assert default_min_address_score() == 45
    assert DEFAULT_MIN_ADDRESS_SCORE == 45
    assert DEFAULT_HYBRID_FALLBACK_SCORE == 20

    assert parse_min_address_score_with_flag({}) == (45, False)
    assert parse_min_address_score_with_flag({"min_address_score": ""}) == (45, False)
    assert parse_min_address_score_with_flag({"min_address_score": "  "}) == (45, False)
    assert parse_min_address_score_with_flag({}, use_default=False) == (0, False)

    assert parse_min_address_score_with_flag({"min_address_score": "0"}) == (0, True)
    assert parse_min_address_score_with_flag({"min_address_score": "10"}) == (10, True)
    assert parse_min_address_score_with_flag({"min_address_score": "45"}) == (45, True)
    assert parse_min_address_score_with_flag({"min_address_score": "85"}) == (85, True)
    assert parse_min_address_score_with_flag({"min_address_score": 100}) == (100, True)
    assert parse_min_address_score({"min_address_score": "75"}) == 75

    monkeypatch.setattr(address_score_filter_module, "DEFAULT_MIN_ADDRESS_SCORE", 60)
    assert parse_min_address_score_with_flag({}) == (60, False)
    assert parse_min_address_score_with_flag({"min_address_score": "0"}) == (0, True)

    monkeypatch.setattr(address_score_filter_module, "DEFAULT_HYBRID_FALLBACK_SCORE", 25)
    assert default_hybrid_fallback_score() == 25


@pytest.mark.parametrize("bad_value", ["-1", "101", "abc", "45.5", True, None, "99999"])
def test_parse_min_address_score_rejects_invalid(bad_value):
    with pytest.raises(InvalidUsage):
        parse_min_address_score({"min_address_score": bad_value})


def test_parse_min_address_score_rejects_duplicate_query_param():
    args = RequestParameters({"min_address_score": ["45", "85"]})
    with pytest.raises(InvalidUsage):
        parse_min_address_score_with_flag(args)


def test_is_strict_address_score():
    assert is_strict_address_score({}) is False
    assert is_strict_address_score({"strict_address_score": "false"}) is False
    assert is_strict_address_score({"strict_address_score": "true"}) is True
    assert is_strict_address_score({"strict_address_score": "1"}) is True


def test_address_score_filter_sql_is_pure_sargable_range_and_guards_legacy():
    assert address_score_filter_sql("a", 0) == "TRUE"
    assert address_score_filter_sql("a", 45, score_column="address_score") == "a.address_score >= 45"
    assert "IS NULL" not in address_score_filter_sql("a", 45, score_column="address_score")
    assert address_score_filter_sql("a", 45, has_score_column=False, explicit=False) == "TRUE"
    assert address_score_filter_sql("a", 45, has_score_column=False, explicit=True) == "FALSE"


def test_network_geo_score_filter_sql_upper_bound_and_loo():
    assert network_geo_score_filter_sql("a", 0, [692]) == "TRUE"
    assert network_geo_score_filter_sql("a", 45) == "a.max_network_score >= 45"
    sql = network_geo_score_filter_sql("a", 45, [692, 710])
    assert sql.startswith("(a.max_network_score >= 45 AND (")
    assert "COALESCE(a.network_scores[public.idx(a.canonical_network_ids, 692)], -1) >= 45" in sql
    assert "COALESCE(a.network_scores[public.idx(a.canonical_network_ids, 710)], -1) >= 45" in sql
    assert network_geo_score_filter_sql("a", 45, [692], has_network_scores=False, has_confidence_score=True) == (
        "a.confidence_score >= 45"
    )
    assert (
        network_geo_score_filter_sql(
            "a", 45, [692], has_network_scores=False, has_confidence_score=False, explicit=False
        )
        == "TRUE"
    )
    assert (
        network_geo_score_filter_sql(
            "a", 45, [692], has_network_scores=False, has_confidence_score=False, explicit=True
        )
        == "FALSE"
    )
    wide_ids = list(range(100, 148))
    wide_sql = network_geo_score_filter_sql("a", 45, wide_ids)
    assert wide_sql.startswith("(a.max_network_score >= 45 AND (")
    assert "public.idx(" in wide_sql
    assert "unnest(" not in wide_sql

    from api import npi_address_score_helpers as score_helpers
    from api.provider_geo_sql import NearbySqlQuery, nearby_effective_score_expr_sql

    wide_nearby = NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="",
        search_table_sql="net.network_geo_search",
        search_has_network_scores=True,
        search_network_ids=tuple(wide_ids),
    )
    wide_expr = nearby_effective_score_expr_sql(wide_nearby, alias="a")
    assert wide_expr is not None and wide_expr.startswith("GREATEST(") and "unnest(" not in wide_expr

    guard_sql = score_helpers._projection_facility_ownership_guard_sql("a", "(SELECT * FROM scoped_net)")
    assert guard_sql.startswith("NOT EXISTS (")
    assert "COALESCE(_own.npi, _own.inferred_npi) = COALESCE(_fac.npi, _fac.inferred_npi)" in guard_sql
    assert "FROM (SELECT * FROM scoped_net) AS _own" in guard_sql


def test_sqlalchemy_address_score_filter():
    meta = MetaData()
    scored = Table("scored", meta, Column("confidence_score", SmallInteger))
    legacy = Table("legacy", meta, Column("first_line", String))
    assert "confidence_score >= 45" in str(address_score_filter(scored, 45))
    assert str(address_score_filter(legacy, 45, explicit=False)) == "true"
    assert str(address_score_filter(legacy, 45, explicit=True)) == "false"


def test_filter_address_score_list_hybrid_fallback_and_unscored_rollout():
    unscored_items = [{"first_line": "100 MAIN ST"}, {"first_line": "200 OAK AVE"}]
    assert len(filter_address_score_list(unscored_items, 45, explicit=False)) == 2
    assert filter_address_score_list(unscored_items, 45, explicit=True) == []

    mixed_items = [
        {"first_line": "HIGH", "address_score": 88},
        {"first_line": "MED", "address_score": 32},
        {"first_line": "LOW", "address_score": 11},
    ]
    assert [
        address_row["first_line"] for address_row in filter_address_score_list(mixed_items, 45, explicit=False)
    ] == ["HIGH"]
    assert [address_row["first_line"] for address_row in filter_address_score_list(mixed_items, 0, explicit=True)] == [
        "HIGH",
        "MED",
        "LOW",
    ]
    assert [address_row["first_line"] for address_row in filter_address_score_list(mixed_items, 10, explicit=True)] == [
        "HIGH",
        "MED",
        "LOW",
    ]
    assert [address_row["first_line"] for address_row in filter_address_score_list(mixed_items, 85, explicit=True)] == [
        "HIGH"
    ]

    mid_score_items = [
        {"first_line": "MID", "confidence_score": 32},
        {"first_line": "LOW", "confidence_score": 12},
    ]
    assert [
        address_row["first_line"] for address_row in filter_address_score_list(mid_score_items, 45, explicit=False)
    ] == ["MID"]
    assert filter_address_score_list(mid_score_items, 45, explicit=False, strict=True) == []
    assert filter_address_score_list(mid_score_items, 45, explicit=True) == []

    members: set[int] = set()
    filtered_map = filter_address_score_rows(
        {1111111111: mid_score_items, 2222222222: []}, 45, explicit=True, member_npis=members
    )
    assert members == {1111111111}
    assert filtered_map == {1111111111: [], 2222222222: []}


def test_provider_geo_search_layout_5_rewrites_confidence_score_predicate():
    proj_v5 = ProviderGeoSearch(
        '"mrf".provider_geo_search_g32',
        layout=provider_geo_search.LAYOUT,
        has_entity_type_code=True,
        has_address_score=True,
    )
    proj_v4 = ProviderGeoSearch(
        '"mrf".provider_geo_search_g31',
        layout=provider_geo_search.LAYOUT_WITH_ZIP,
        has_entity_type_code=True,
        has_address_score=False,
    )
    assert provider_geo_search.LAYOUT == 10
    assert provider_geo_search.LAYOUT_WITH_FACILITY_OWNERSHIP == 9
    assert provider_geo_search.LAYOUT_WITH_PRICING_INDEXES == 8
    assert provider_geo_search.LAYOUT_WITH_SOURCE_COUNT == 7
    assert provider_geo_search.LAYOUT_WITH_ZIP_VALID == 6
    assert provider_geo_search.LAYOUT_WITH_SCORE == 5
    assert provider_geo_search_sql(proj_v5, "AND a.confidence_score >= 45") == proj_v5.table_sql
    assert provider_geo_search_sql(proj_v4, "AND a.confidence_score >= 45") is None

    fields = nearby_search_fields(None, proj_v5, "AND a.confidence_score >= 45")
    assert fields["search_has_address_score"] is True
    nearby_query = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n            AND a.confidence_score >= 45",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=True,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="TRUE",
        **fields,
    )
    assert "a.address_score >= 45" in nearby_query.search_extra_clause
    assert "a.confidence_score >= 45" in nearby_query.extra_clause


def test_network_geo_search_v2_and_loo_update_sql():
    assert network_geo_search.CONTRACT == "network_geo_search.postgres.v3"
    assert network_geo_search.V2_CONTRACT == "network_geo_search.postgres.v2"
    assert network_geo_search.LEGACY_CONTRACT == "network_geo_search.postgres.v1"
    sql = network_geo_search.network_loo_scores_update_sql(
        '"cand".network_geo_search',
        '"mrf".entity_address_unified',
        '"mrf".npi_building_payer_credit',
        "network_parent_map(network_id, parent_key) AS (VALUES (1, 'PAYER_A'))",
    )
    assert "a.global_logit - c.pos_logit" in sql
    assert "max_network_score" in sql
    assert "network_scores" in sql
    assert DEFAULT_VERIFIED_ADDRESS_SCORE == 45
    assert verified_address_score_predicate("o") == "COALESCE(o.max_network_score, 0) >= 45"
    assert verified_address_score_predicate("o", minimum=0) == "TRUE"


def test_acknowledge_address_score_filter_header():
    class _Headers(dict):
        def get_all(self, key):
            return list(self.get(key, []))

        def popall(self, key, default=None):
            return self.pop(key, default)

    req = type("Req", (), {"headers": _Headers({ADDRESS_SCORE_FILTER_HEADER: [ADDRESS_SCORE_FILTER_CONTRACT]})})()
    resp = type("Resp", (), {"status": 200, "headers": _Headers()})()
    acknowledge_address_score_filter(req, resp)
    assert resp.headers[ADDRESS_SCORE_FILTER_HEADER] == ADDRESS_SCORE_FILTER_CONTRACT


def test_with_optional_address_columns_wraps_legacy_heaps():
    from process.network_compact_layout import OPTIONAL_ADDRESS_COLUMN_DEFAULTS, with_optional_address_columns

    inner_sql = "SELECT npi, location_key FROM ONLY mrf.entity_address_unified"
    assert with_optional_address_columns(inner_sql, ("npi", "location_key")) == inner_sql
    partial_sql = with_optional_address_columns(inner_sql, ("npi", "confidence_tier", "is_hospital_facility"))
    assert 'AS legacy("confidence_tier","is_hospital_facility")' in partial_sql
    assert "NULL::smallint,FALSE::boolean" in partial_sql
    assert "CROSS JOIN LATERAL" in partial_sql
    full_sql = with_optional_address_columns(inner_sql)
    for col_name, _default_sql in OPTIONAL_ADDRESS_COLUMN_DEFAULTS:
        assert f'"{col_name}"' in full_sql


@pytest.mark.asyncio
async def test_cached_unified_table_columns_preserves_request_observed_columns_without_schema_cache(monkeypatch):
    import asyncio

    from api.endpoint import npi as npi_module

    class _FakeResult:
        def __init__(self, cols):
            self._cols = [(c,) for c in cols]

        def all(self):
            return self._cols

    async def _fake_execute_stmt(_stmt, *, session=None, params=None):
        del session
        if params and "other_table" in str(params.get("table_ref")):
            return _FakeResult(["id"])
        return _FakeResult(["npi", "confidence_score", "global_logit"])

    monkeypatch.setattr(npi_module, "ENABLE_NPI_SCHEMA_CACHE", False)
    monkeypatch.setattr(npi_module, "_TABLE_COLUMNS_CACHE", {})
    monkeypatch.setattr(npi_module, "_execute_stmt", _fake_execute_stmt)

    # Without prior observation in this task, returns empty without issuing SQL.
    assert npi_module._cached_unified_table_columns(None) == set()

    # Observing entity_address_unified records columns in the task context even when schema cache is disabled.
    cols = await npi_module._table_columns(npi_module.EntityAddressUnified.__tablename__, session=None)
    assert "global_logit" in cols
    assert "global_logit" in npi_module._cached_unified_table_columns(None)

    # Observing another table in the same request preserves entity_address_unified columns.
    await npi_module._table_columns("other_table", session=None)
    assert "global_logit" in npi_module._cached_unified_table_columns(None)

    # A separate request context starts clean (no cross-request leak).
    import contextvars

    fresh_ctx = contextvars.Context()
    assert fresh_ctx.run(npi_module._cached_unified_table_columns, None) == set()
    await asyncio.sleep(0)


def test_address_score_filter_sql_suppress_index_fences_btree_bitmap():
    assert address_score_filter_sql("c", 85, explicit=True, suppress_index=True) == "(c.confidence_score + 0) >= 85"
    assert (
        address_score_filter_sql("c", 45, explicit=False, allow_null=True, suppress_index=True)
        == "((c.confidence_score + 0) IS NULL OR (c.confidence_score + 0) >= 45)"
    )


@pytest.mark.asyncio
async def test_zip_npi_all_uses_computed_order_and_score_fence(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from api.endpoint import npi as npi_module
    from tests.test_npi_all_names_like import FakeAcquire, RecordingConnection

    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    await npi_module.get_all(
        SimpleNamespace(args={"zip_code": "10019", "min_address_score": "85", "include_total": "1"})
    )
    page_sql = next(sql for sql, _ in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _ in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    assert "ORDER BY npi + 0" in page_sql
    assert "(c.confidence_score + 0) >= 85" in page_sql
    assert "(c.confidence_score + 0) >= 85" in count_sql


def test_replay_address_canon_v5_migration_metadata_and_no_new_functions():
    import importlib.util
    from pathlib import Path

    migration_path = (
        Path(__file__).resolve().parent.parent
        / "alembic"
        / "versions"
        / "20261208120000_replay_address_canon_v5_functions.py"
    )
    spec = importlib.util.spec_from_file_location("_replay_v5_canon", migration_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.revision == "20261208120000_replay_address_canon_v5_functions"
    assert module.down_revision == "20261207150000_address_payer_corroboration_columns"
    assert "CREATE FUNCTION" not in migration_path.read_text(encoding="utf-8").upper()


@pytest.mark.asyncio
async def test_rust_scores_and_credits_apply_to_the_same_candidate(tmp_path):
    from unittest.mock import AsyncMock, MagicMock

    from process import address_corroboration_rust_runner as runner

    connection = MagicMock()
    connection.execute = AsyncMock()
    connection.copy_to_table = AsyncMock(return_value="COPY 1")
    scores = tmp_path / "scores.tsv"
    scores.write_text("row\n")
    await runner._apply_scores_to_stage(connection, "candidate", "offices", scores, expected_rows=1)
    statements = [call.args[0] for call in connection.execute.await_args_list]
    assert "ON COMMIT DROP" in statements[0]
    assert "payer_positive_logits" in statements[-1] and "UPDATE candidate.offices" in statements[-1]
    assert all("npi_building_payer_credit" not in sql for sql in statements)
    assert connection.copy_to_table.await_args.kwargs["columns"][-1] == "payer_positive_logits"
    connection.execute.reset_mock()
    with pytest.raises(RuntimeError, match="score count differs"):
        await runner._apply_scores_to_stage(connection, "candidate", "offices", scores, expected_rows=2)
    assert len(connection.execute.await_args_list) == 1


def test_provider_batch_filter_preserves_second_pass_members():
    from sanic.request.parameters import RequestParameters

    from api.provider_batch import _filter_batch_address_state, _NativeBatchState

    state = _NativeBatchState(
        details={1003000001: {}, 1003000002: {}},
        addresses={
            1003000001: [],
            1003000002: [{"first_line": "10 Main St", "address_score": 10}],
        },
        address_members=frozenset({1003000001}),
    )
    filtered = _filter_batch_address_state(state, RequestParameters({"min_address_score": ["80"]}))
    assert filtered.address_members == frozenset({1003000001, 1003000002})
    assert filtered.addresses[1003000002] == []


def test_filter_address_score_with_meta_reports_fallback_and_headers():
    mid_items = [{"first_line": "MID", "address_score": 32}, {"first_line": "LOW", "address_score": 12}]
    high_items = [{"first_line": "HIGH", "address_score": 88}, {"first_line": "MID", "address_score": 32}]
    below_floor_items = [{"first_line": "LOW", "address_score": 12}]
    unscored_items = [{"first_line": "UNSCORED"}]

    mid_outcome = filter_address_score_with_meta(mid_items, 45, explicit=False)
    assert mid_outcome.fallback_applied is True
    assert mid_outcome.effective_min_address_score == 20
    assert [entry["first_line"] for entry in mid_outcome.addresses] == ["MID"]

    high_outcome = filter_address_score_with_meta(high_items, 45, explicit=False)
    assert high_outcome.fallback_applied is False
    assert high_outcome.effective_min_address_score == 45
    assert [entry["first_line"] for entry in high_outcome.addresses] == ["HIGH"]

    for candidate_items, kwargs_by_name, expected_min in (
        (below_floor_items, {"explicit": False}, 45),
        (mid_items, {"explicit": True}, 45),
        (mid_items, {"explicit": False, "strict": True}, 45),
        (unscored_items, {"explicit": False}, 45),
        (mid_items, {"explicit": True}, 0),
    ):
        outcome = filter_address_score_with_meta(candidate_items, expected_min, **kwargs_by_name)
        assert outcome.fallback_applied is False
        assert outcome.effective_min_address_score == expected_min

    floors_by_npi: dict[int, int] = {}
    filtered_by_npi = filter_address_score_rows(
        {1004000001: mid_items, 1004000002: high_items, 1004000003: below_floor_items},
        45,
        explicit=False,
        fallback_floors_by_npi=floors_by_npi,
    )
    assert floors_by_npi == {1004000001: 20}
    assert len(filtered_by_npi[1004000001]) == 1

    provider_by_field: dict[str, object] = {"npi": 1004000001}
    apply_score_fallback_meta(provider_by_field, None)
    assert "address_score_fallback_applied" not in provider_by_field
    apply_score_fallback_meta(provider_by_field, 20)
    assert provider_by_field["address_score_fallback_applied"] is True
    assert provider_by_field["effective_min_address_score"] == 20

    assert with_score_fallback_header(None, is_fallback_applied=False) is None
    assert with_score_fallback_header(None, is_fallback_applied=True) == {ADDRESS_SCORE_FALLBACK_HEADER: "true"}
    assert with_score_fallback_header({"Cache-Control": "private, no-store"}, is_fallback_applied=True) == {
        "Cache-Control": "private, no-store",
        ADDRESS_SCORE_FALLBACK_HEADER: "true",
    }


def _patch_detail_fallback_deps(monkeypatch, npi_module, candidates_by_npi):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    @asynccontextmanager
    async def _fake_snapshot(*_args, **_kwargs):
        yield None

    async def _fetch_candidates(provider_npi, **_kwargs):
        return [dict(addr) for addr in candidates_by_npi.get(int(provider_npi), ())]

    async def _hydrate(_provider_npi, selected, **_kwargs):
        return [dict(addr) for addr in selected]

    monkeypatch.setattr(npi_module, "provider_profile_read_snapshot", _fake_snapshot)
    monkeypatch.setattr(npi_module, "provider_read_savepoint", _fake_snapshot)
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_profile_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay", AsyncMock(return_value=[]))
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_build_npi_details", AsyncMock(side_effect=lambda *_a, **_kw: {"npi": 1004000011}))
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates", _fetch_candidates)
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())
    monkeypatch.setattr(npi_module, "_hydrate_selected_provider_locations", _hydrate)
    monkeypatch.setattr(npi_module, "_fetch_other_names", AsyncMock(return_value=[]))
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_detail", AsyncMock(return_value=None))


@pytest.mark.asyncio
async def test_npi_detail_fallback_meta_and_cache_header(monkeypatch):
    import json
    from types import SimpleNamespace

    from api.endpoint import npi as npi_module

    mid_addr_by_field = {
        "first_line": "200 Oak Ave",
        "city_name": "Austin",
        "state_code": "TX",
        "postal_code": "78701",
        "address_precision": "street",
        "address_key": "00000000-0000-0000-0000-000000000001",
        "confidence_score": 32,
    }
    high_addr_by_field = {**mid_addr_by_field, "first_line": "100 Main St", "confidence_score": 88}
    _patch_detail_fallback_deps(monkeypatch, npi_module, {1004000011: [mid_addr_by_field]})
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS", 60)
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS", 16)
    npi_module._NPI_DETAIL_RESPONSE_CACHE.clear()
    npi_module._NPI_DETAIL_RESPONSE_CACHE_MERGED.clear()

    req = SimpleNamespace(
        args=RequestParameters({"sync_geocode": ["0"], "lookup_stored_geocode": ["0"]}),
        app=SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
        ctx=SimpleNamespace(),
    )
    fresh_resp = await npi_module.read_npi_detail(req, 1004000011)
    fresh_body = json.loads(fresh_resp.body)
    assert fresh_body["address_score_fallback_applied"] is True
    assert fresh_body["effective_min_address_score"] == 20
    assert fresh_resp.headers[ADDRESS_SCORE_FALLBACK_HEADER] == "true"

    cached_resp = await npi_module.read_npi_detail(req, 1004000011)
    assert cached_resp.headers[ADDRESS_SCORE_FALLBACK_HEADER] == "true"
    assert json.loads(cached_resp.body)["address_score_fallback_applied"] is True

    strict_req = SimpleNamespace(
        args=RequestParameters({"sync_geocode": ["0"], "lookup_stored_geocode": ["0"], "strict_address_score": ["1"]}),
        app=SimpleNamespace(config={"NPI_API_UPDATE_GEOCODE": False}),
        ctx=SimpleNamespace(),
    )
    strict_resp = await npi_module.read_npi_detail(strict_req, 1004000011)
    strict_body = json.loads(strict_resp.body)
    assert strict_body["address_list"] == []
    assert "address_score_fallback_applied" not in strict_body
    assert ADDRESS_SCORE_FALLBACK_HEADER not in strict_resp.headers

    _patch_detail_fallback_deps(monkeypatch, npi_module, {1004000011: [high_addr_by_field, mid_addr_by_field]})
    npi_module._NPI_DETAIL_RESPONSE_CACHE.clear()
    normal_resp = await npi_module.read_npi_detail(req, 1004000011)
    normal_body = json.loads(normal_resp.body)
    assert "address_score_fallback_applied" not in normal_body
    assert ADDRESS_SCORE_FALLBACK_HEADER not in normal_resp.headers


def _patch_batch_fallback_deps(monkeypatch, npi_module, batch_module, candidates_by_npi):
    from unittest.mock import AsyncMock

    async def _fetch_map(npis, **_kwargs):
        return {identity: [dict(addr) for addr in candidates_by_npi.get(identity, ())] for identity in npis}

    async def _hydrate_map(npis, ranked_by_npi, **_kwargs):
        return {identity: [dict(addr) for addr in ranked_by_npi.get(identity, ())] for identity in npis}

    monkeypatch.setattr(
        npi_module,
        "_build_npi_identity_details_map",
        AsyncMock(side_effect=lambda npis, **_kw: {n: {"npi": n} for n in npis}),
    )
    monkeypatch.setattr(npi_module, "_fetch_npi_location_candidates_map", _fetch_map)
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_address_overlay_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock())
    monkeypatch.setattr(npi_module, "_hydrate_npi_batch_addresses", _hydrate_map)
    monkeypatch.setattr(npi_module, "_fetch_other_names_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", AsyncMock(return_value={}))
    monkeypatch.setattr(batch_module, "_project_batch_provider_metadata", AsyncMock())


@pytest.mark.asyncio
async def test_batch_endpoint_surfaces_fallback_meta_and_header(monkeypatch):
    import json
    from types import SimpleNamespace

    from api import provider_batch as batch_module
    from api.endpoint import npi as npi_module

    base_addr_by_field = {
        "city_name": "Austin",
        "state_code": "TX",
        "postal_code": "78701",
        "address_precision": "street",
    }
    candidates_by_npi = {
        1004000021: [
            {
                **base_addr_by_field,
                "first_line": "300 Pine St",
                "address_key": "00000000-0000-0000-0000-000000000021",
                "confidence_score": 30,
            }
        ],
        1004000022: [
            {
                **base_addr_by_field,
                "first_line": "400 Cedar St",
                "address_key": "00000000-0000-0000-0000-000000000022",
                "confidence_score": 85,
            }
        ],
    }
    _patch_batch_fallback_deps(monkeypatch, npi_module, batch_module, candidates_by_npi)

    mixed_req = SimpleNamespace(json={"npis": [1004000021, 1004000022]}, args=RequestParameters(), headers={})
    mixed_resp = await batch_module.serve_native_batch.__wrapped__(mixed_req)
    mixed_body = json.loads(mixed_resp.body)
    by_npi = {entry["npi"]: entry["provider"] for entry in mixed_body["items"]}
    assert by_npi[1004000021]["address_score_fallback_applied"] is True
    assert by_npi[1004000021]["effective_min_address_score"] == 20
    assert "address_score_fallback_applied" not in by_npi[1004000022]
    assert mixed_resp.headers[ADDRESS_SCORE_FALLBACK_HEADER] == "true"

    normal_req = SimpleNamespace(json={"npis": [1004000022]}, args=RequestParameters(), headers={})
    normal_resp = await batch_module.serve_native_batch.__wrapped__(normal_req)
    assert ADDRESS_SCORE_FALLBACK_HEADER not in normal_resp.headers


def test_filter_batch_address_state_tracks_and_clears_fallback_floors():
    from api.provider_batch import _filter_batch_address_state, _NativeBatchState

    fallback_addr_by_field = {
        "first_line": "10 Main St",
        "address_score": 30,
        "address_key": "00000000-0000-0000-0000-000000000031",
    }
    state = _NativeBatchState(
        details={1004000031: {}},
        addresses={1004000031: [fallback_addr_by_field]},
    )
    kept = _filter_batch_address_state(state, RequestParameters({}))
    assert kept.score_fallback_floors == {1004000031: 20}
    cleared = _filter_batch_address_state(
        kept,
        RequestParameters({"address_key": ["00000000-0000-0000-0000-000000000099"]}),
    )
    assert cleared.score_fallback_floors == {}


def _compact_network_scope_fixture(*, with_custom: bool):
    from types import SimpleNamespace

    from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout

    cand_id = "00000000-0000-0000-0000-000000000017"
    cand_schema = "network_candidate_00000000000000000000000000000017"
    base_rel = CompactAddressRelation("mrf", "entity_address_unified_retained_42")
    custom_rel = CompactAddressRelation(cand_schema, "entity_address_unified") if with_custom else None
    layout = CompactNetworkLayout(
        ref_map=CompactAddressRelation(cand_schema, "network_slice_ref"),
        base=base_rel,
        artifacts=(CompactEdgeArtifact(cand_id, cand_schema),),
        custom=custom_rel,
    )
    return SimpleNamespace(
        is_compact_network_selection=True,
        network_ids=(2108,),
        provider_only=None,
        manifest=SimpleNamespace(compact_layout=layout),
    )


@pytest.mark.asyncio
async def test_compact_network_facility_ownership_guard_uses_direct_base_lookup():
    """Verify compact scopes without custom overlays target physical base heap for _fac checks."""
    from types import SimpleNamespace

    from api import npi_address_score_helpers as score_helpers

    no_custom_scope = _compact_network_scope_fixture(with_custom=False)
    with_custom_scope = _compact_network_scope_fixture(with_custom=True)
    non_compact_scope = SimpleNamespace(is_compact_network_selection=False, manifest=None)

    expected_base_sql = 'ONLY "mrf"."entity_address_unified_retained_42"'
    assert score_helpers._network_facility_lookup_sql(no_custom_scope) == expected_base_sql
    assert score_helpers._network_facility_lookup_sql(with_custom_scope) is None
    assert score_helpers._network_facility_lookup_sql(non_compact_scope) is None
    assert score_helpers._network_facility_lookup_sql(None) is None

    scoped_rel = "(SELECT * FROM scoped_net)"
    direct_guard = score_helpers._projection_facility_ownership_guard_sql(
        "a", scoped_rel, has_inferred_npi=True, facility_lookup_sql=expected_base_sql
    )
    assert direct_guard.startswith("(COALESCE(a.type, '') <> 'site' OR NOT EXISTS (")
    assert f"FROM {expected_base_sql} AS _fac" in direct_guard
    assert "AND _fac.row_origin <> 'network_custom'" in direct_guard
    assert f"FROM {scoped_rel} AS _own" in direct_guard

    unified_cols = {"entity_type", "inferred_npi", "confidence_score", "global_logit"}
    for min_score in (45, 0):
        for scope, expect_direct in ((no_custom_scope, True), (with_custom_scope, False)):
            filters: list[str] = []
            ctx = score_helpers._NearbyScoreFilterContext(
                min_score=min_score,
                is_score_explicit=(min_score == 0),
                address_table_sql=scoped_rel,
                is_unified_geo=True,
                has_network_projection=True,
                has_scoped_scores=True,
                active_network_scope=scope,
                has_provider_projection=False,
                has_provider_scores=False,
            )
            await score_helpers._append_nearby_score_and_ownership_filters(filters, ctx, unified_cols)
            joined_sql = " ".join(filters)
            if expect_direct:
                assert "(COALESCE(a.type, '') <> 'site' OR NOT EXISTS (" in joined_sql
                assert f"FROM {expected_base_sql} AS _fac" in joined_sql
                assert "AND _fac.row_origin <> 'network_custom'" in joined_sql
                assert f"FROM {scoped_rel} AS _own" in joined_sql
            else:
                assert "(COALESCE(a.type, '') <> 'site' OR NOT EXISTS (" in joined_sql
                assert f"FROM {scoped_rel} AS _fac" in joined_sql
                assert expected_base_sql not in joined_sql
