# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for calibrated V5 ``min_address_score`` parsing, SQL, and rollout guards."""

from __future__ import annotations

import pytest
from sanic.exceptions import InvalidUsage
from sanic.request.parameters import RequestParameters
from sqlalchemy import Column, MetaData, SmallInteger, String, Table

from api.address_score_filter import (
    ADDRESS_SCORE_FILTER_CONTRACT,
    ADDRESS_SCORE_FILTER_HEADER,
    DEFAULT_HYBRID_FALLBACK_SCORE,
    DEFAULT_MIN_ADDRESS_SCORE,
    acknowledge_address_score_filter,
    address_score_filter,
    address_score_filter_sql,
    default_hybrid_fallback_score,
    default_min_address_score,
    filter_address_score_list,
    filter_address_score_rows,
    is_strict_address_score,
    network_geo_score_filter_sql,
    parse_min_address_score,
    parse_min_address_score_with_flag,
)
from api.provider_geo_search import ProviderGeoSearch, nearby_search_fields, provider_geo_search_sql
from api.provider_geo_sql import NearbySqlQuery
from process import network_geo_search, provider_geo_search
from process.network_stats_sql import DEFAULT_VERIFIED_ADDRESS_SCORE, verified_address_score_predicate


def test_parse_min_address_score_defaults_and_overrides(monkeypatch):
    monkeypatch.delenv("HLTHPRT_DEFAULT_MIN_ADDRESS_SCORE", raising=False)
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

    monkeypatch.setenv("HLTHPRT_DEFAULT_MIN_ADDRESS_SCORE", "60")
    assert parse_min_address_score_with_flag({}) == (60, False)
    assert parse_min_address_score_with_flag({"min_address_score": "0"}) == (0, True)

    monkeypatch.setenv("HLTHPRT_DEFAULT_HYBRID_FALLBACK_SCORE", "25")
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
