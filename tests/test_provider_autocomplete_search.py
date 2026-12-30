# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and endpoint tests for fast provider autocomplete parsing, tiered relevance, NPI-in-q, and fuzzy fallback."""

from __future__ import annotations

import json
import types
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock

import pytest
import sanic.exceptions

from api import provider_autocomplete_sql
from api.endpoint import npi as npi_module
from api.provider_name_search_sql import (
    escape_like_literal,
    extract_npi_from_query,
    fuzzy_name_filter_clause,
    nickname_variants,
    parse_provider_query,
    parsed_query_filter_clause,
    token_like_variants,
)


def _sample_provider_mapping(
    provider_npi: int,
    *,
    first_name: str = "JORDAN",
    last_name: str = "KELLER",
    credential: str = "M.D.",
    city_name: str = "NEW HAVEN",
    state_name: str = "CT",
    postal_code: str = "06511",
) -> dict[str, object]:
    return {
        "npi_code": provider_npi,
        "npi": provider_npi,
        "entity_type_code": 1,
        "provider_first_name": first_name,
        "provider_middle_name": "M",
        "provider_last_name": last_name,
        "provider_credential_text": credential,
        "provider_organization_name": None,
        "do_business_as": [],
        "type": "primary",
        "first_line": "100 EXAMPLE ST",
        "city_name": city_name,
        "state_name": state_name,
        "postal_code": postal_code,
        "location_key": f"loc-{provider_npi}",
        "address_key": f"00000000-0000-4000-8000-{provider_npi:012d}",
        "confidence_score": 90,
        "multi_source_confirmed": True,
        "source_count": 4,
        "provider_address_total": 1,
    }


class _RowAdapter:
    def __init__(self, mapping_by_col: dict[str, object]):
        self._mapping = mapping_by_col

    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self._mapping.values())[key]
        return self._mapping[key]

    def __len__(self) -> int:
        return len(self._mapping)


class _ScriptedConnection:
    def __init__(self, responder):
        self._responder = responder
        self.recorded_calls: list[tuple[str, dict[str, object]]] = []
        self.tx_count = 0

    @asynccontextmanager
    async def transaction(self):
        self.tx_count += 1
        yield

    async def all(self, stmt, **params_by_name):
        sql_text = str(stmt)
        self.recorded_calls.append((sql_text, dict(params_by_name)))
        return self._responder(sql_text, params_by_name)


class _FakeAcquire:
    def __init__(self, connection):
        self._connection = connection

    async def __aenter__(self):
        return self._connection

    async def __aexit__(self, exc_type, exc, tb):
        return False


def test_extract_npi_from_query_handles_prefixes_and_rejects_non_npis():
    assert extract_npi_from_query("1234567890") == 1234567890
    assert extract_npi_from_query("  1234567890  ") == 1234567890
    assert extract_npi_from_query("NPI 1234567890") == 1234567890
    assert extract_npi_from_query("npi:1234567890") == 1234567890
    assert extract_npi_from_query("NPI #1234567890") == 1234567890
    assert extract_npi_from_query("npi-1234567890") == 1234567890

    for non_npi in ("", "0123456789", "203-555-1234", "06511", "12345678901", "123456789", "1234567890 Keller"):
        assert extract_npi_from_query(non_npi) is None


def test_parse_provider_query_handles_titles_credentials_and_surname_guards():
    dr_space = parse_provider_query("Dr. Jordan Keller")
    assert dr_space.tokens == ("jordan", "keller")
    assert parse_provider_query("Dr.Jordan Keller").tokens == ("jordan", "keller")
    assert parse_provider_query("Doctor Jordan Keller, M.D.").tokens == ("jordan", "keller")
    assert parse_provider_query("Doctor Jordan Keller, M.D.").credential_hints == ("md",)
    assert parse_provider_query("Jordan Keller PA-C").tokens == ("jordan", "keller")
    assert parse_provider_query("Jordan Keller Jr.").tokens == ("jordan", "keller")
    assert parse_provider_query("Dr").tokens == ("dr",)

    # Guard real surnames and partial words against over-stripping.
    assert parse_provider_query("MD Rahman").tokens == ("md", "rahman")
    assert parse_provider_query("Kim Do").tokens == ("kim", "do")
    assert parse_provider_query("Orofacial pa").tokens == ("orofacial", "pa")

    # Comma-separated or dotted ambiguous credentials are stripped immediately.
    dotted_do = parse_provider_query("Jordan Keller D.O.")
    assert dotted_do.tokens == ("jordan", "keller") and dotted_do.credential_hints == ("do",)
    comma_do = parse_provider_query("Keller, DO")
    assert comma_do.tokens == ("keller",) and comma_do.credential_hints == ("do",)

    # 3-token bare ambiguous credential is preserved primary with a 0-hit fallback.
    bare_do = parse_provider_query("Jordan Keller DO")
    assert bare_do.tokens == ("jordan", "keller", "do")
    assert bare_do.fallback_without_trailing_credential is not None
    assert bare_do.fallback_without_trailing_credential.tokens == ("jordan", "keller")
    assert bare_do.fallback_without_trailing_credential.credential_hints == ("do",)


def test_parse_provider_query_handles_commas_middle_names_and_pasted_strings():
    comma_name = parse_provider_query("Keller, Jordan M")
    assert comma_name.comma_reversed is True
    assert comma_name.tokens == ("keller", "jordan")
    assert comma_name.middle_hint == "m"

    trailing_comma = parse_provider_query("Keller,")
    assert trailing_comma.comma_reversed is False
    assert trailing_comma.tokens == ("keller",)

    middle_initial = parse_provider_query("Jordan M Keller")
    assert middle_initial.tokens == ("jordan", "keller")
    assert middle_initial.middle_hint == "m"

    full_middle = parse_provider_query("Jordan Mason Keller")
    assert full_middle.tokens == ("jordan", "mason", "keller")
    assert full_middle.fallback_without_middle is not None
    assert full_middle.fallback_without_middle.tokens == ("jordan", "keller")
    assert full_middle.fallback_without_middle.middle_hint == "m"

    pasted = parse_provider_query("Jordan Keller DDS River Rock Oral Surgery")
    assert pasted.fallback_leading_person is not None
    assert pasted.fallback_leading_person.tokens == ("jordan", "keller")
    assert pasted.fallback_leading_person.credential_hints == ("dds",)

    org_query = parse_provider_query("West Valley Medical Center")
    assert org_query.has_org_hint is True
    assert org_query.fallback_leading_person is None


def test_variants_nicknames_compound_surnames_and_escaping():
    assert token_like_variants("o'brien") == ("o'brien", "obrien")
    assert token_like_variants("obrien") == ("obrien", "o'brien")
    assert token_like_variants("keller-vance") == ("keller-vance", "keller vance", "kellervance")
    assert "david" in nickname_variants("dave") and "dave" in nickname_variants("david")
    assert escape_like_literal(r"a%b_c\d") == r"a\%b\_c\\d"

    st_parsed = parse_provider_query("St.John")
    st_sql, st_params = parsed_query_filter_clause("b", st_parsed, "q")
    assert "st%john%" in st_params["q_cmp"] and "saint%john%" in st_params["q_cmp"]
    assert "LIKE ANY" in st_sql

    apo_parsed = parse_provider_query("O Brien")
    _apo_sql, apo_params = parsed_query_filter_clause("b", apo_parsed, "q")
    assert "o'brien%" in apo_params["q_apo"]


def test_fuzzy_name_filter_clause_calibration_and_guards():
    assert fuzzy_name_filter_clause("b", parse_provider_query("1234567890")) is None
    assert fuzzy_name_filter_clause("b", parse_provider_query("abcd")) is None
    assert fuzzy_name_filter_clause("b", parse_provider_query("clinic")) is None
    assert fuzzy_name_filter_clause("b", parse_provider_query("Jordan Mason Keller")) is None

    short_spec = fuzzy_name_filter_clause("b", parse_provider_query("kellyx"))
    assert short_spec is not None and short_spec[2] == 0.50

    long_spec = fuzzy_name_filter_clause("b", parse_provider_query("kellerxx"))
    assert long_spec is not None and long_spec[2] == 0.45

    mixed_spec = fuzzy_name_filter_clause("b", parse_provider_query("david kellerxx"))
    assert mixed_spec is not None
    mixed_where, mixed_params, session_threshold, mixed_score = mixed_spec
    assert session_threshold == 0.45
    assert ">= 0.50" in mixed_where
    assert mixed_params["q_fuzzy_lf"] == "kellerxx" and mixed_params["q_fuzzy_ff"] == "david"
    assert "GREATEST(" in mixed_score


def test_tiered_relevance_sql_and_card_order_builders():
    assert "c.confidence_score DESC NULLS LAST" in provider_autocomplete_sql.card_address_order_clause(
        "c", "mrf.entity_address_unified"
    )
    partial_order = provider_autocomplete_sql.card_address_order_clause(
        "c", "mrf.entity_address_unified", frozenset({"first_line", "lat", "long", "type"})
    )
    assert "confidence_score" not in partial_order and "CASE c.type" in partial_order
    assert "c.date_added DESC NULLS LAST" in provider_autocomplete_sql.card_address_order_clause("c", "mrf.npi_address")

    parsed = parse_provider_query("Dr. Dave M Keller, MD")
    sql_text, params_by_name = provider_autocomplete_sql.build_tiered_relevance_page_sql(
        provider_autocomplete_sql.TieredRelevanceContext(
            parsed_query=parsed,
            address_table_sql="mrf.entity_address_unified",
            provider_npi_sql="COALESCE(c.npi, c.inferred_npi)",
            address_clauses=("c.type IN ('primary','secondary','practice','site')",),
            entity_type_code=1,
            is_unified_search=True,
            available_columns=frozenset({"source_count"}),
            start=0,
            limit=5,
        )
    )
    assert "WITH tiered_pool AS (" in sql_text
    assert "npi_deactivation_date" in sql_text
    assert ":_rel_middle_hint" in sql_text and params_by_name["_rel_middle_hint"] == "m"
    assert ":_rel_cred_patterns" in sql_text and params_by_name["_rel_cred_patterns"] == ["%md%"]
    assert params_by_name["_tr_2fe"] == "dave" and params_by_name["_tr_2le"] == "keller"
    assert "david%" in params_by_name["_tr_2fp"]
    assert "LEFT JOIN LATERAL" in sql_text

    legacy_sql, _ = provider_autocomplete_sql.build_tiered_relevance_page_sql(
        provider_autocomplete_sql.TieredRelevanceContext(
            parsed_query=parse_provider_query("clinic"),
            address_table_sql="mrf.npi_address",
            provider_npi_sql="c.npi",
            address_clauses=("c.type = 'primary'",),
            entity_type_code=None,
            is_unified_search=False,
            available_columns=frozenset(),
            start=0,
            limit=5,
        )
    )
    assert "max_source_count" not in legacy_sql


def test_tiered_relevance_prioritizes_compound_surname_prefixes():
    st_sql, st_params = provider_autocomplete_sql.build_tiered_relevance_page_sql(
        provider_autocomplete_sql.TieredRelevanceContext(
            parsed_query=parse_provider_query("St John"),
            address_table_sql="mrf.entity_address_unified",
            provider_npi_sql="COALESCE(c.npi, c.inferred_npi)",
            address_clauses=("c.type IN ('primary')",),
            entity_type_code=None,
            is_unified_search=True,
            available_columns=frozenset(),
            start=0,
            limit=5,
        )
    )
    assert "SELECT b.npi, 0 AS tier" in st_sql and "saint%john%" in st_params["_tr_2cmp"]


def test_resolve_npi_in_query_checks_conflicts():
    parsed = parse_provider_query("NPI 1234567890")
    assert provider_autocomplete_sql.resolve_npi_in_query(parsed, None) == 1234567890
    assert provider_autocomplete_sql.resolve_npi_in_query(parsed, 1234567890) == 1234567890
    with pytest.raises(sanic.exceptions.InvalidUsage, match="must match"):
        provider_autocomplete_sql.resolve_npi_in_query(parsed, 1987654321)


@pytest.mark.asyncio
async def test_get_all_exact_npi_in_q_fast_path_and_base_fallback(monkeypatch):
    def responder(sql_text, params_by_name):
        if "COUNT(DISTINCT" in sql_text:
            return [(1,)]
        if "FROM mrf.npi_taxonomy" in sql_text:
            return [
                _RowAdapter(
                    {
                        "npi": 1234567890,
                        "healthcare_provider_taxonomy_code": "207Q00000X",
                        "healthcare_provider_primary_taxonomy_switch": "Y",
                        "taxonomy_display": "Family Medicine",
                    }
                )
            ]
        if "page_npis AS" in sql_text:
            assert params_by_name["npi_filter"] == 1234567890
            return [_RowAdapter(_sample_provider_mapping(1234567890))]
        return []

    conn = _ScriptedConnection(responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", AsyncMock(side_effect=AssertionError("should skip")))

    resp = await npi_module.get_all(
        types.SimpleNamespace(args={"q": "NPI 1234567890", "order_by": "relevance", "view": "card", "limit": "5"})
    )
    body = json.loads(resp.body)
    assert body["total"] == 1
    assert len(body["rows"]) == 1
    assert body["rows"][0]["npi"] == 1234567890
    assert body["rows"][0]["display_name"] == "JORDAN KELLER"
    assert body["rows"][0]["primary_specialty"]["display"] == "Family Medicine"
    page_sql = next(sql for sql, _ in conn.recorded_calls if "page_npis AS" in sql)
    assert "confidence_score >=" not in page_sql
    assert "LIMIT 1" in page_sql
    assert not any("location_key = ANY" in sql for sql, _ in conn.recorded_calls)

    with pytest.raises(sanic.exceptions.InvalidUsage, match="must match"):
        await npi_module.get_all(types.SimpleNamespace(args={"q": "1234567890", "npi": "1987654321"}))


@pytest.mark.asyncio
async def test_get_all_exact_npi_in_q_unscoped_base_npi_fallback(monkeypatch):
    def responder(sql_text, params_by_name):
        if "COUNT(DISTINCT" in sql_text:
            return [(0,)]
        if "FROM mrf.npi AS b WHERE b.npi = :npi_filter" in sql_text:
            return [
                _RowAdapter(
                    {
                        "npi_code": 1987654321,
                        "npi": 1987654321,
                        "entity_type_code": 1,
                        "provider_first_name": "SAM",
                        "provider_last_name": "KELLER",
                        "provider_credential_text": "DO",
                    }
                )
            ]
        return []

    conn = _ScriptedConnection(responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    resp = await npi_module.get_all(types.SimpleNamespace(args={"q": "1987654321", "view": "card"}))
    body = json.loads(resp.body)
    assert body["total"] == 1
    assert body["rows"][0]["npi"] == 1987654321
    assert body["rows"][0]["display_name"] == "SAM KELLER"
    assert body["rows"][0]["city"] is None


@pytest.mark.asyncio
async def test_get_all_stage2_fuzzy_appends_and_handles_timeout(monkeypatch):
    def responder(sql_text, params_by_name):
        if "current_setting(" in sql_text:
            return [("0.3", "0")]
        if "set_config(" in sql_text:
            return [("0.45", "100ms")]
        if "WITH fuzzy_candidates AS" in sql_text:
            assert params_by_name["_fuzzy_exclude_npis"] == [1111111111]
            return [(2222222222,)]
        if "UNNEST(CAST(:_fuzzy_npis" in sql_text:
            return [_RowAdapter(_sample_provider_mapping(2222222222, first_name="JORDAN", last_name="KELLER"))]
        if "page_npis AS" in sql_text:
            return [_RowAdapter(_sample_provider_mapping(1111111111, first_name="ALEX", last_name="KELLERK"))]
        return []

    conn = _ScriptedConnection(responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    resp = await npi_module.get_all(
        types.SimpleNamespace(args={"q": "kellerk", "order_by": "relevance", "view": "card", "limit": "5"})
    )
    body = json.loads(resp.body)
    assert [entry["npi"] for entry in body["rows"]] == [1111111111, 2222222222]
    assert conn.tx_count == 1
    assert any("set_config('pg_trgm.similarity_threshold'" in sql for sql, _ in conn.recorded_calls)

    # Timeout in Stage-2 fuzzy must keep strict matches intact without failing.
    def timeout_responder(sql_text, _params):
        if "WITH fuzzy_candidates AS" in sql_text:
            raise TimeoutError("statement timeout")
        if "page_npis AS" in sql_text:
            return [_RowAdapter(_sample_provider_mapping(1111111111, first_name="ALEX", last_name="KELLERK"))]
        return []

    timeout_conn = _ScriptedConnection(timeout_responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(timeout_conn))
    timeout_resp = await npi_module.get_all(
        types.SimpleNamespace(args={"q": "kellerk", "order_by": "relevance", "view": "card", "limit": "5"})
    )
    assert [entry["npi"] for entry in json.loads(timeout_resp.body)["rows"]] == [1111111111]


@pytest.mark.asyncio
async def test_get_all_zero_hit_fallbacks_for_ambiguous_credential_and_pasted_string(monkeypatch):
    seen_tier_params: list[dict[str, object]] = []

    def responder(sql_text, params_by_name):
        if "page_npis AS" in sql_text:
            seen_tier_params.append(dict(params_by_name))
            if params_by_name.get("_tr_2fe") == "jordan" and params_by_name.get("_tr_2le") == "keller":
                return [_RowAdapter(_sample_provider_mapping(3333333333, credential="DO"))]
        return []

    conn = _ScriptedConnection(responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    resp = await npi_module.get_all(
        types.SimpleNamespace(args={"q": "Jordan Keller DO", "order_by": "relevance", "view": "card", "limit": "5"})
    )
    assert [entry["npi"] for entry in json.loads(resp.body)["rows"]] == [3333333333]
    assert len(seen_tier_params) == 2

    seen_tier_params.clear()
    pasted_resp = await npi_module.get_all(
        types.SimpleNamespace(
            args={
                "q": "Jordan Keller DDS River Rock Oral Surgery",
                "order_by": "relevance",
                "view": "card",
                "limit": "5",
            }
        )
    )
    assert [entry["npi"] for entry in json.loads(pasted_resp.body)["rows"]] == [3333333333]
    assert len(seen_tier_params) == 2


@pytest.mark.asyncio
async def test_nearby_rows_with_fallbacks_appends_fuzzy_and_handles_npi_in_q():
    strict_row = _RowAdapter({"npi_code": 1111111111, "address_key": "00000000-0000-4000-8000-000000000001"})
    fuzzy_row = _RowAdapter({"npi_code": 2222222222, "address_key": "00000000-0000-4000-8000-000000000002"})
    seen_ilikes: list[str] = []

    async def fake_fetch_page(_conn, active_query, _params):
        seen_ilikes.append(active_query.ilike_clause)
        if "%" in active_query.ilike_clause:
            return [strict_row, fuzzy_row]
        return [strict_row]

    conn = _ScriptedConnection(lambda sql_text, _p: [("0.3", "0")] if "current_setting" in sql_text else [])
    fake_db = types.SimpleNamespace(acquire=lambda: _FakeAcquire(conn))
    base_query = npi_module.NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="\n            AND LOWER(COALESCE(d.provider_last_name, '')) LIKE :q_l",
        use_taxonomy_filter=False,
        primary_only=True,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="a.type IN ('primary')",
    )

    combined = await provider_autocomplete_sql.fetch_nearby_rows_with_fallbacks(
        provider_autocomplete_sql.NearbyFallbackContext(
            database=fake_db,
            request_session=None,
            nearby_query=base_query,
            query_params_by_name={"q_l": "kellerk%"},
            parsed_query=parse_provider_query("kellerk"),
            limit=5,
            fetch_page_fn=fake_fetch_page,
            can_run_fallbacks=True,
        )
    )
    assert len(combined) == 2
    assert any("% :_q_fuzzy" in clause for clause in seen_ilikes)
    assert any("set_config('pg_trgm.similarity_threshold'" in sql for sql, _ in conn.recorded_calls)


def test_should_run_stage2_fuzzy_policy():
    single_token = parse_provider_query("kellerk")
    two_tokens = parse_provider_query("jordan keller")
    exact_npi = parse_provider_query("1234567890")

    assert provider_autocomplete_sql.should_run_stage2_fuzzy(single_token, 0, 5) is True
    assert provider_autocomplete_sql.should_run_stage2_fuzzy(single_token, 1, 5) is True
    assert provider_autocomplete_sql.should_run_stage2_fuzzy(single_token, 5, 5) is False
    assert provider_autocomplete_sql.should_run_stage2_fuzzy(two_tokens, 0, 5) is True
    assert provider_autocomplete_sql.should_run_stage2_fuzzy(two_tokens, 1, 5) is False
    assert provider_autocomplete_sql.should_run_stage2_fuzzy(exact_npi, 0, 5) is False
    assert provider_autocomplete_sql.adjusted_nearby_total(None, 3) is None
    assert provider_autocomplete_sql.adjusted_nearby_total(0, 3) == 3
    assert provider_autocomplete_sql.adjusted_nearby_total(9, 3) == 9


@pytest.mark.asyncio
async def test_get_all_two_token_strict_hit_skips_fuzzy(monkeypatch):
    def strict_responder(sql_text, _params):
        if "page_npis AS" in sql_text:
            return [_RowAdapter(_sample_provider_mapping(1111111111, first_name="JORDAN", last_name="KELLER"))]
        return []

    strict_conn = _ScriptedConnection(strict_responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(strict_conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    strict_resp = await npi_module.get_all(
        types.SimpleNamespace(args={"q": "Jordan Keller", "order_by": "relevance", "view": "card", "limit": "5"})
    )
    assert [entry["npi"] for entry in json.loads(strict_resp.body)["rows"]] == [1111111111]
    assert not any("WITH fuzzy_candidates AS" in sql for sql, _ in strict_conn.recorded_calls)

    def typo_responder(sql_text, _params):
        if "current_setting(" in sql_text:
            return [("0.3", "0")]
        if "set_config(" in sql_text:
            return [("0.45", "100ms")]
        if "WITH fuzzy_candidates AS" in sql_text:
            return [(2222222222,)]
        if "UNNEST(CAST(:_fuzzy_npis" in sql_text:
            return [_RowAdapter(_sample_provider_mapping(2222222222, first_name="JORDAN", last_name="KELLER"))]
        return []

    typo_conn = _ScriptedConnection(typo_responder)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(typo_conn))
    typo_resp = await npi_module.get_all(
        types.SimpleNamespace(args={"q": "Jordan Kellerk", "order_by": "relevance", "view": "card", "limit": "5"})
    )
    assert [entry["npi"] for entry in json.loads(typo_resp.body)["rows"]] == [2222222222]
    assert any("WITH fuzzy_candidates AS" in sql for sql, _ in typo_conn.recorded_calls)


def _sample_nearby_entry(npi_number: int, addr_suffix: str) -> _RowAdapter:
    return _RowAdapter(
        {
            "npi_code": npi_number,
            "npi": npi_number,
            "address_key": f"00000000-0000-4000-8000-0000000000{addr_suffix}",
            "entity_type_code": 1,
            "provider_first_name": "JORDAN",
            "provider_last_name": "KELLER",
            "provider_credential_text": "M.D.",
            "city_name": "NEW HAVEN",
            "state_name": "CT",
            "postal_code": "06511",
            "distance_miles": 2.4,
            "distance": 2.4,
            "cursor_distance_meters": 3862.4,
            "_cursor_distance_meters": 3862.4,
            "_cursor_npi": npi_number,
            "_cursor_address_key": f"00000000-0000-4000-8000-0000000000{addr_suffix}",
        }
    )


@pytest.mark.asyncio
async def test_get_near_npi_include_total_runs_fuzzy_fallback(monkeypatch):
    """Verify include_total=1 nearby queries still run Stage-2 fuzzy fallback and adjust total_count."""
    seen_ilikes: list[str] = []

    async def fake_collect(_conn, nearby_query, _query_params, _cursor, _target, _opts, _cursor_filter, _fetch_batch):
        seen_ilikes.append(nearby_query.ilike_clause)
        if "% :_q_fuzzy" in nearby_query.ilike_clause:
            return [
                _sample_nearby_entry(1111111111, "01"),
                _sample_nearby_entry(2222222222, "02"),
                _sample_nearby_entry(3333333333, "03"),
            ]
        return []

    @asynccontextmanager
    async def fake_geo_snapshot(_db, _schema):
        yield None

    def count_and_trgm_responder(sql_text, _params):
        if "current_setting(" in sql_text:
            return [("0.3", "0")]
        if "total_count" in sql_text or "COUNT(" in sql_text:
            return [_RowAdapter({"total_count": 0})]
        return []

    conn = _ScriptedConnection(count_and_trgm_responder)

    @asynccontextmanager
    async def fake_list_connection(_database, _import_context, _request_session, **_kwargs):
        yield conn

    monkeypatch.setattr(npi_module, "_provider_list_connection", fake_list_connection)
    monkeypatch.setattr(npi_module, "provider_geo_read_snapshot", fake_geo_snapshot)
    monkeypatch.setattr(npi_module, "request_geo_search", AsyncMock(return_value=None))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    monkeypatch.setattr(npi_module, "_warm_unified_table_columns", AsyncMock(return_value=set()))
    monkeypatch.setattr(npi_module, "collect_nearby_page_rows", fake_collect)

    args_by_name = {
        "q": "kellerk",
        "lat": "41.3083",
        "long": "-72.9279",
        "radius": "25",
        "limit": "2",
        "include_total": "1",
        "view": "card",
    }
    resp = await npi_module.get_near_npi(types.SimpleNamespace(args=args_by_name))
    body = json.loads(resp.body)
    assert [entry["npi"] for entry in body["items"]] == [1111111111, 2222222222]
    assert body["total_count"] == 2
    assert body["has_more"] is False
    assert body["next_cursor"] is None
    assert any("% :_q_fuzzy" in clause for clause in seen_ilikes)


@pytest.mark.asyncio
async def test_get_near_npi_exact_npi_in_q_filters_by_npi(monkeypatch):
    captured_queries: list[tuple[Any, dict[str, Any]]] = []

    async def fake_collect(_conn, nearby_query, query_params, _cursor, _target, _opts, _cursor_filter, _fetch_batch):
        captured_queries.append((nearby_query, dict(query_params)))
        return [
            _RowAdapter(
                {
                    "npi_code": 1234567890,
                    "npi": 1234567890,
                    "address_key": "00000000-0000-4000-8000-000000000010",
                    "entity_type_code": 1,
                    "provider_first_name": "JORDAN",
                    "provider_last_name": "KELLER",
                    "provider_credential_text": "M.D.",
                    "city_name": "NEW HAVEN",
                    "state_name": "CT",
                    "postal_code": "06511",
                    "distance_miles": 2.4,
                    "distance": 2.4,
                }
            )
        ]

    @asynccontextmanager
    async def fake_geo_snapshot(_db, _schema):
        yield None

    conn = _ScriptedConnection(lambda _sql, _params: [])
    monkeypatch.setattr(npi_module.db, "acquire", lambda: _FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "provider_geo_read_snapshot", fake_geo_snapshot)
    monkeypatch.setattr(npi_module, "request_geo_search", AsyncMock(return_value=None))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    monkeypatch.setattr(npi_module, "_warm_unified_table_columns", AsyncMock(return_value=set()))
    monkeypatch.setattr(npi_module, "collect_nearby_page_rows", fake_collect)

    resp = await npi_module.get_near_npi(
        types.SimpleNamespace(
            args={
                "q": "NPI 1234567890",
                "lat": "41.3083",
                "long": "-72.9279",
                "radius": "25",
                "limit": "5",
                "view": "card",
            }
        )
    )
    cards = json.loads(resp.body)
    assert len(cards) == 1
    assert cards[0]["npi"] == 1234567890
    assert cards[0]["display_name"] == "JORDAN KELLER"
    assert len(captured_queries) == 1
    nearby_query, query_params = captured_queries[0]
    assert nearby_query.ilike_clause == ""
    assert "a.npi = :q_npi" in nearby_query.extra_clause
    assert query_params["q_npi"] == 1234567890


def test_nearby_fuzzy_entries_deduplicate_by_npi():
    strict_entries = [_sample_nearby_entry(1111111111, "01")]
    strict_identities = provider_autocomplete_sql._nearby_identities(strict_entries)
    fuzzy_entries = [
        _sample_nearby_entry(1111111111, "02"),
        _sample_nearby_entry(2222222222, "01"),
        _sample_nearby_entry(2222222222, "01"),
        _sample_nearby_entry(2222222222, "02"),
        _sample_nearby_entry(2222222222, "03"),
        _sample_nearby_entry(3333333333, "01"),
        _sample_nearby_entry(4444444444, "01"),
    ]
    combined = provider_autocomplete_sql._append_capped_nearby_fuzzy_entries(
        strict_entries,
        fuzzy_entries,
        strict_identities=strict_identities,
        limit=3,
    )
    kept_pairs = [(entry._mapping["npi_code"], entry._mapping["address_key"][-2:]) for entry in combined]
    assert kept_pairs == [
        (1111111111, "01"),
        (2222222222, "01"),
        (2222222222, "01"),
        (3333333333, "01"),
    ]


@pytest.mark.asyncio
async def test_collect_nearby_page_rows_counts_distinct_npis():
    """Verify distinct-NPI mode continues fetching past one multi-office NPI while strict mode stops."""
    from dataclasses import replace

    paged_batches = [
        [
            _sample_nearby_entry(1111111111, "01"),
            _sample_nearby_entry(1111111111, "02"),
            _sample_nearby_entry(1111111111, "03"),
        ],
        [_sample_nearby_entry(2222222222, "01"), _sample_nearby_entry(3333333333, "01")],
    ]
    call_indices: list[int] = []

    async def fake_fetch_batch(_conn, _query, _cursor_clause, _params, _opts, **_kwargs):
        batch_index = len(call_indices)
        call_indices.append(batch_index)
        return paged_batches[batch_index] if batch_index < len(paged_batches) else []

    base_query = npi_module.NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=True,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="a.type IN ('primary')",
    )
    strict_entries = await npi_module.collect_nearby_page_rows(
        None, base_query, {}, None, 3, {"use_search_page": False}, lambda _c: ("", {}), fake_fetch_batch
    )
    assert len(call_indices) == 1
    assert len(strict_entries) == 3

    call_indices.clear()
    fuzzy_query = replace(base_query, count_distinct_npis=True)
    fuzzy_entries = await npi_module.collect_nearby_page_rows(
        None, fuzzy_query, {}, None, 3, {"use_search_page": False}, lambda _c: ("", {}), fake_fetch_batch
    )
    assert len(call_indices) == 2
    assert {entry._mapping["npi_code"] for entry in fuzzy_entries} == {1111111111, 2222222222, 3333333333}


@pytest.mark.asyncio
async def test_nearby_fallbacks_stop_when_shared_deadline_expires(monkeypatch):
    """Stop parsed fallbacks (including on 57014) and skip Stage-2 fuzzy once shared deadline expires."""
    from types import SimpleNamespace

    from sqlalchemy.exc import DBAPIError

    from api.provider_name_search_sql import parse_provider_query

    ticks = iter([100.0, 102.0, 106.1])
    monkeypatch.setattr(provider_autocomplete_sql, "time", types.SimpleNamespace(monotonic=lambda: next(ticks)))

    calls: list[str] = []
    applied_timeouts: list[str] = []

    class _FallbackConn:
        async def all(self, statement, **kwargs):
            if "_fallback_timeout" in kwargs:
                applied_timeouts.append(kwargs["_fallback_timeout"])
            return [("8500ms",)]

    async def fake_fetch_page(_conn, active_query, _params):
        calls.append(active_query.ilike_clause)
        if len(calls) == 2:
            raise DBAPIError(None, None, SimpleNamespace(sqlstate="57014"))
        return []

    @asynccontextmanager
    async def fake_list_conn(_db, _import_ctx, _session):
        yield _FallbackConn()

    fuzzy_calls: list[bool] = []

    async def fake_fuzzy(*_args, **_kwargs):
        fuzzy_calls.append(True)
        return []

    monkeypatch.setattr(provider_autocomplete_sql, "fetch_nearby_fuzzy_rows", fake_fuzzy)
    base_query = npi_module.NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="\n AND TRUE",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="a.type IN ('primary')",
    )
    ctx = provider_autocomplete_sql.NearbyFallbackContext(
        None,
        None,
        base_query,
        {},
        parse_provider_query("Jordan Martin Keller"),
        10,
        fake_fetch_page,
        True,
        fake_list_conn,
    )
    fallback_entries = await provider_autocomplete_sql.fetch_nearby_rows_with_fallbacks(ctx)
    assert fallback_entries == [] and len(calls) == 2 and applied_timeouts == ["2500ms"] and not fuzzy_calls


def test_list_fuzzy_hydration_omits_filtered_npi_cte():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "api/endpoint/npi.py").read_text(encoding="utf-8")
    snippet = "if network_page is not None or not npi_where"
    assert snippet in source
    assert 'else f"{address_table_sql} as c"' in source

    sql = provider_autocomplete_sql.build_fuzzy_hydration_sql(
        search_npi_projection="b.npi",
        candidate_projection="c.checksum",
        hydration_source="mrf.entity_address_unified as c",
        hydration_clauses=("c.type IN ('primary')",),
        provider_npi_sql="COALESCE(c.npi, c.inferred_npi)",
        lateral_order_sql="c.location_key ASC",
        is_card_mode=False,
    )
    assert "FROM mrf.entity_address_unified as c" in sql
    assert "filtered_npi" not in sql
    assert "AND COALESCE(c.npi, c.inferred_npi) = pn.npi" in sql
