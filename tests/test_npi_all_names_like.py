# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import json
import re
import types
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
import sanic.exceptions

from api import provider_profile_snapshot, provider_search_sql
from api.endpoint import npi as npi_module
from api.endpoint.npi import get_all
from api.network_address_scope import NetworkAddressReadScope, network_address_read_scope, scoped_address_relation_sql
from process.network_compact_layout import CompactAddressRelation, bind_compact_geo_search
from tests.network_compact_address_postgres_support import _layout, _lookup_manifest


class RecordingConnection:
    def __init__(self, taxonomy_ids=()):
        self.calls = 0
        self.last_sql = None
        self.last_params = None
        self.sql_calls = []
        self.taxonomy_ids = taxonomy_ids

    async def all(self, sql, **params):
        sql_text = str(sql)
        self.calls += 1
        self.last_sql = sql_text
        self.last_params = params
        self.sql_calls.append((sql_text, dict(params)))
        if sql_text.startswith("SELECT int_code FROM mrf.nucc_taxonomy"):
            return [(taxonomy_id,) for taxonomy_id in self.taxonomy_ids]
        if "SELECT COUNT(DISTINCT" in sql_text:
            return [(5,)]
        return []

    async def first(self, *_args, **_kwargs):
        return None


class CandidateLimitConnection(RecordingConnection):
    async def all(self, sql, **params):
        sql_text = str(sql)
        if "LIMIT :candidate_limit" in sql_text:
            assert "candidate_limit" in params
        self.calls += 1
        self.last_sql = sql_text
        self.last_params = params
        self.sql_calls.append((sql_text, dict(params)))
        if "SELECT COUNT(DISTINCT" in sql_text:
            return [(5,)]
        return []


class FakeAcquire:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


@pytest.mark.asyncio
async def test_get_all_include_total_false_skips_count_query(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "classification": "Pharmacy",
            "limit": "5",
            "start": "10",
            "include_total": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert conn.calls == 1
    assert response_body["total"] == 10
    assert response_body["total_source"] == "estimated_page_floor"


@pytest.mark.asyncio
async def test_get_all_unfiltered_include_total_false_skips_fast_count(monkeypatch):
    conn = RecordingConnection()
    count = AsyncMock(side_effect=AssertionError("count was disabled"))
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_fast_primary_npi_count", count)

    result = await get_all(types.SimpleNamespace(args={"limit": "1", "include_total": "0"}))

    assert result.status == 200 and json.loads(result.body)["total_source"] == "estimated_page_floor"
    count.assert_not_awaited()
    assert conn.calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("count_only", [False, True])
async def test_get_all_unfiltered_legacy_count_is_cancelled_on_deadline(monkeypatch, count_only):
    conn = RecordingConnection()
    cancellations = []

    async def blocked_count(**_kwargs):
        try:
            await asyncio.Event().wait()
        finally:
            cancellations.append(True)

    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_fast_primary_npi_count", blocked_count)
    monkeypatch.setattr(npi_module, "_NPI_ALL_TOTAL_TIMEOUT_SECONDS", 0.1)
    query_by_name = {"limit": "1"}
    if count_only:
        query_by_name["count_only"] = "1"

    result = await get_all(types.SimpleNamespace(args=query_by_name))
    body = json.loads(result.body)

    assert cancellations == [True]
    if count_only:
        assert result.status == 503 and body["error"] == "count_timeout" and "rows" not in body
    else:
        assert result.status == 200 and body["total_source"] == "estimated_timeout_floor"
        assert conn.calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("classification", ["Family Medicine", "Unknown example classification"])
@pytest.mark.parametrize("primary_only", ["true", "false"])
async def test_get_all_zip_taxonomy_bounds_ordering_and_guards_empty_codes(monkeypatch, classification, primary_only):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    await get_all(
        types.SimpleNamespace(
            args={
                "classification": classification,
                "zip_code": "12345",
                "primary_only": primary_only,
                "include_total": "1",
            }
        )
    )
    page = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    guard = "EXISTS (SELECT 1 FROM mrf.nucc_taxonomy WHERE classification = :classification)"
    assert guard in page and guard in count
    assert "SELECT * FROM (" in page and ") AS eligible_npi" in page and "ORDER BY npi + 0" in page
    for statement in (page, count):
        assert "c.taxonomy_array && q.int_codes" not in statement
        assert ("healthcare_provider_primary_taxonomy_switch, '')) = 'Y'" in statement) is (primary_only == "true")


@pytest.mark.asyncio
async def test_get_all_zip_code_only_filters_keep_direct_taxonomy_matching(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    await get_all(types.SimpleNamespace(args={"codes": "207Q00000X", "zip_code": "12345", "include_total": "1"}))
    statements = [sql for sql, _params in conn.sql_calls if "page_npis AS" in sql or "SELECT COUNT(DISTINCT" in sql]
    assert len(statements) == 2
    assert all("FROM mrf.nucc_taxonomy" not in sql for sql in statements)
    assert all("provider_taxonomy.healthcare_provider_taxonomy_code IN (" in sql for sql in statements)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "location, extra_args, scope_kind, selected_count, computed_order",
    [
        ({"zip_code": "12345"}, {"q": "example"}, None, 0, False),
        ({"zip_code": "12345"}, {"q": "example", "order_by": "relevance"}, None, 0, False),
        ({"zip_code": "12345"}, {}, "compact", 2, True),
        ({"state": "TX"}, {}, "compact", 1, True),
        ({"city": "Chicago", "state": "IL"}, {}, "compact", 2, True),
        ({"state": "TX"}, {}, "compact", 50, True),
        ({"state": "TX"}, {}, None, 0, False),
        ({"state": "TX"}, {}, "unselected", 0, False),
        ({"state": "TX"}, {}, "legacy", 2, False),
        ({"state": "TX"}, {}, "heap", 2, False),
        ({}, {}, "compact", 1, False),
        ({}, {}, "compact", 3, False),
        ({}, {}, "compact", 4, True),
        ({}, {}, "compact", 5, True),
        ({}, {}, "compact", 6, False),
        ({}, {}, "compact", 50, False),
    ],
)
async def test_get_all_taxonomy_page_ordering(
    monkeypatch, location, extra_args, scope_kind, selected_count, computed_order
):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    if scope_kind is not None:
        scope = NetworkAddressReadScope(
            manifest=types.SimpleNamespace(
                compact_layout=None if scope_kind == "heap" else object(),
                supports_location_lookup=False,
            ),
            network_ids=None if scope_kind == "unselected" else tuple(range(1, selected_count + 1)),
            address_relation=object(),
            legacy_checksums=(123,) if scope_kind == "legacy" else None,
        )
        monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: scope)
    await get_all(
        types.SimpleNamespace(
            args={"classification": "Family Medicine", "include_total": "0", **location, **extra_args}
        )
    )
    page = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert ("ORDER BY npi + 0" in page) is computed_order
    if scope_kind is not None:
        assert "EXISTS (SELECT 1 FROM mrf.nucc_taxonomy" not in page


@pytest.mark.parametrize(
    ("request_args", "message"),
    [
        ({"order_by": "distance"}, "order_by must be one of"),
        ({"order_by": "relevance"}, "order_by=relevance requires q"),
        ({"view": "full"}, "view must be one of"),
    ],
)
@pytest.mark.asyncio
async def test_get_all_rejects_invalid_doctor_search_controls(
    request_args,
    message,
):
    with pytest.raises(sanic.exceptions.InvalidUsage, match=message):
        await get_all(types.SimpleNamespace(args=request_args))


@pytest.mark.asyncio
async def test_get_all_locator_defaults_to_no_total_query(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "phone": "(312) 555-1212",
            "limit": "5",
            "start": "10",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert conn.calls == 1
    assert response_body["total"] == 10
    assert response_body["total_source"] == "estimated_page_floor"


@pytest.mark.asyncio
async def test_get_all_unified_phone_list_and_count_bind_candidate_limit(monkeypatch):
    async def fake_table_columns(table_name, *, session=None):
        assert session is None
        if table_name == "entity_address_unified":
            return npi_module._public_address_serving_column_keys() | {
                "address_precision",
                "location_key",
                "source_count",
                "updated_at",
                "zip5",
                "phone_number",
            }
        return set()

    conn = CandidateLimitConnection()
    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(npi_module, "_table_columns", fake_table_columns)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    response = await get_all(
        types.SimpleNamespace(
            args={
                "phone": "8106526315",
                "q": "smith",
                "codes": "1223E0200X",
                "limit": "5",
                "start": "0",
                "include_total": "1",
            }
        )
    )

    assert json.loads(response.body)["total"] == 5
    phone_candidate_calls = [params for sql, params in conn.sql_calls if "LIMIT :candidate_limit" in sql]
    assert {params["candidate_limit"] for params in phone_candidate_calls} == {100, 500}
    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "provider_total" not in page_sql


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raw_primary_only", "expected_primary_only"),
    [(None, True), ("false", False)],
)
async def test_get_all_sitemap_mode_allows_20000_limit(
    monkeypatch,
    raw_primary_only,
    expected_primary_only,
):
    class SitemapConnection:
        def __init__(self):
            self.calls = 0
            self.last_params = None
            self.last_sql = None

        async def all(self, sql, **params):
            self.calls += 1
            self.last_params = params
            self.last_sql = str(sql)
            return []

    conn = SitemapConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    primary_only_calls = []

    async def fake_npi_list(*_args, **kwargs):
        primary_only_calls.append(kwargs["primary_only"])
        return list(range(1_000_000_000, 1_000_030_000))

    monkeypatch.setattr(
        npi_module,
        "_get_classification_npi_list",
        fake_npi_list,
    )

    request_args_by_name = {
        "classification": "Pharmacy",
        "view": "sitemap",
        "limit": "20000",
        "start": "0",
        "include_total": "0",
    }
    if raw_primary_only is not None:
        request_args_by_name["primary_only"] = raw_primary_only
    request = types.SimpleNamespace(args=request_args_by_name)
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["limit"] == 20000
    assert primary_only_calls == [expected_primary_only]
    assert conn.calls == 1
    assert len(conn.last_params["page_npis"]) == 20000
    assert "mrf.addr_formatted_address_v2(" in conn.last_sql
    assert "c.formatted_address" not in conn.last_sql


@pytest.mark.asyncio
async def test_get_all_q_filter(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "classification": "Pharmacy",
            "state": "RI",
            "q": "CVS Pharmacy",
            "has_insurance": "1",
            "limit": "0",
            "start": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)
    assert response_body["total"] == 5  # count from first call
    assert response_body["page"] == 1
    assert response_body["limit"] == 50
    assert response_body["offset"] == 0
    data_calls = [(sql, params) for sql, params in conn.sql_calls if "COUNT(DISTINCT c.npi)" not in sql]
    assert len(data_calls) == 1
    data_sql, data_params = data_calls[0]
    assert "b.npi" in data_sql
    assert data_params["q_o0"] == "%cvs%" and data_params["q_o0_w0"] == "cvs"
    assert data_params["q_o1"] == "%pharmacy%" and data_params["q_o1_w0"] == "pharmacy"
    assert data_params["limit"] > 0  # limit expanded from 0


@pytest.mark.asyncio
async def test_get_all_count_only_supports_response_format_alias(monkeypatch):
    class MappingConnection:
        async def all(self, *_args, **_kwargs):
            return [("taxonomy_a", 3), ("taxonomy_b", 7)]

        async def first(self, *_args, **_kwargs):
            return None

    conn = MappingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args={"count_only": "1", "response_format": "full_taxonomy"})
    resp = await get_all(request)
    response_body = json.loads(resp.body)
    assert response_body["rows"]["taxonomy_a"] == 3
    assert response_body["rows"]["taxonomy_b"] == 7


@pytest.mark.asyncio
async def test_get_all_q_alias_matches_provider_name(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "q": "Ryan James Pasiewicz",
            "city": "chicago",
            "limit": "5",
            "start": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)
    assert response_body["total"] == 5
    page_sql, page_params = next((sql, params) for sql, params in conn.sql_calls if "page_npis AS" in sql)
    assert page_params["q_mf"] == "ryan%"
    assert page_params["q_mm"] == "james%"
    assert page_params["q_ml"] == ["pasiewicz%", "% pasiewicz%", "%-pasiewicz%"]
    assert "filtered_npi AS MATERIALIZED" in page_sql


@pytest.mark.asyncio
async def test_get_all_accepts_name_like_legacy_alias(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args={"name_like": "clinic", "limit": "5", "start": "0"})
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert conn.calls == 1
    assert response_body["total"] == 0
    assert response_body["total_source"] == "estimated_timeout_floor"
    assert "name_like_0" in conn.last_params
    assert conn.last_params["name_like_0"] == "%clinic%"


@pytest.mark.asyncio
async def test_get_all_deduplicates_repeated_name_like_values_from_multidict(monkeypatch):
    class FakeArgs:
        def __init__(self):
            self._values = {
                "name_like": ["CVS", "cvs"],
                "limit": ["5"],
                "start": ["0"],
            }

        def get(self, key, default=None):
            values = self._values.get(key)
            if not values:
                return default
            return values[-1]

        def getlist(self, key):
            return list(self._values.get(key, []))

    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args=FakeArgs())
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert conn.calls == 1
    assert response_body["total"] == 0
    assert response_body["total_source"] == "estimated_timeout_floor"
    assert "name_like_0" in conn.last_params
    assert "name_like_1" not in conn.last_params
    assert conn.last_params["name_like_0"] == "%cvs%"
    assert "name_like_1" not in conn.last_sql


@pytest.mark.asyncio
async def test_get_all_deduplicates_q_and_legacy_name_like(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args={"q": "clinic", "name_like": "CLINIC", "limit": "5", "start": "0"})
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert conn.calls == 1
    assert response_body["total"] == 0
    assert response_body["total_source"] == "estimated_timeout_floor"
    assert "name_like_0" in conn.last_params
    assert "name_like_1" not in conn.last_params
    assert conn.last_params["name_like_0"] == "%clinic%"


@pytest.mark.asyncio
async def test_get_all_broad_q_explicit_include_total_still_skips_slow_count(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args={"q": "silver", "limit": "5", "start": "0", "include_total": "true"})
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert not any("COUNT(DISTINCT" in sql for sql, _ in conn.sql_calls)
    page_sql, page_params = next((sql, params) for sql, params in conn.sql_calls if "page_npis AS" in sql)
    assert "b.npi" in page_sql
    assert response_body["total"] == 0
    assert response_body["total_source"] == "estimated_timeout_floor"
    assert page_params["q_f"] == "silver%"
    assert page_params["q_l"] == ["silver%", "% silver%", "%-silver%"]


@pytest.mark.asyncio
@pytest.mark.parametrize("search_args", [{"q": "clinic"}, {"name_like": "clinic"}])
async def test_get_all_broad_name_page_bounds_before_address_hydration(
    monkeypatch,
    search_args,
):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(types.SimpleNamespace(args={**search_args, "limit": "5", "start": "10"}))

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "filtered_npi AS MATERIALIZED" not in page_sql
    assert "SELECT b.npi" in page_sql
    assert "FROM mrf.npi AS b" in page_sql
    assert "AND EXISTS (" in page_sql
    assert "ORDER BY b.npi" in page_sql
    assert "LIMIT :limit OFFSET :start" in page_sql


@pytest.mark.asyncio
async def test_get_all_without_taxonomy_filters_skips_expensive_overlap(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "q": "clinic",
            "city": "chicago",
            "limit": "5",
            "start": "0",
        }
    )
    await get_all(request)

    assert conn.sql_calls
    assert all("taxonomy_array && q.int_codes" not in sql for sql, _ in conn.sql_calls)


@pytest.mark.asyncio
async def test_get_all_zip_taxonomy_uses_location_first_probe(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "zip_code": "60601",
            "codes": "207Q00000X",
            "provider_sex_code": "f",
            "include_total": "false",
            "primary_only": "false",
            "limit": "10",
            "start": "0",
        }
    )
    await get_all(request)

    page_sql = conn.sql_calls[-1][0]
    assert "JOIN LATERAL" in page_sql
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in page_sql
    assert ("provider_taxonomy.healthcare_provider_taxonomy_code IN (:page_provider_taxonomy_code_0)") in page_sql
    assert "c.taxonomy_array && q.int_codes" not in page_sql
    assert "sex_provider.provider_sex_code = :provider_sex_code" in page_sql
    assert conn.sql_calls[-1][1]["page_provider_taxonomy_code_0"] == "207Q00000X"


@pytest.mark.asyncio
async def test_get_all_name_taxonomy_materializes_taxonomy_driven_name_match(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(
        npi_module,
        "ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION",
        True,
    )

    request = types.SimpleNamespace(
        args={
            "q": "clinic",
            "codes": "207Q00000X",
            "include_total": "false",
            "primary_only": "false",
            "limit": "10",
            "start": "0",
        }
    )
    await get_all(request)

    page_sql = conn.sql_calls[-1][0]
    assert "filtered_npi AS MATERIALIZED" not in page_sql
    assert "taxonomy_matched_npi AS MATERIALIZED" in page_sql
    assert "FROM mrf.npi AS b" in page_sql
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" not in page_sql
    assert "FROM mrf.nucc_taxonomy" not in page_sql
    assert ("b.search_taxonomy_codes && ARRAY[:page_name_provider_taxonomy_code_0]::varchar[]") in page_sql
    assert conn.sql_calls[-1][1]["page_name_provider_taxonomy_code_0"] == "207Q00000X"
    assert "LOWER(COALESCE(b.provider_last_name, ''))" in page_sql
    assert "AS provider_taxonomy_match ON TRUE" not in page_sql
    assert "c.taxonomy_array && q.int_codes" not in page_sql
    assert page_sql.rstrip().endswith("ORDER BY sub_s.npi_code ASC;")


@pytest.mark.asyncio
async def test_get_all_name_taxonomy_count_closes_the_cte_list(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(
        npi_module,
        "ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION",
        True,
    )

    response = await get_all(
        types.SimpleNamespace(
            args={
                "q": "clinic",
                "codes": "207Q00000X",
                "include_total": "true",
                "primary_only": "false",
                "limit": "10",
                "start": "10",
            }
        )
    )

    response_body = json.loads(response.body)
    assert response_body["total"] == 5
    assert response_body["total_source"] == "computed"
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    assert "filtered_npi AS MATERIALIZED" not in count_sql
    assert "taxonomy_matched_npi AS MATERIALIZED" in count_sql
    assert "FROM mrf.npi AS b" in count_sql
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" not in count_sql
    assert "FROM mrf.nucc_taxonomy" not in count_sql
    assert ("b.search_taxonomy_codes && ARRAY[:count_name_provider_taxonomy_code_0]::varchar[]") in count_sql
    assert not re.search(r"\)\s*,\s*SELECT\s+COUNT", count_sql, flags=re.IGNORECASE)


def test_name_taxonomy_projection_disabled_emits_legacy_schema_sql(monkeypatch):
    monkeypatch.setattr(
        npi_module,
        "ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION",
        False,
    )

    sql = npi_module._provider_taxonomy_matched_npi_cte(
        "1=1",
        code_placeholders=(":taxonomy_code",),
        npi_where="LOWER(COALESCE(b.provider_last_name, '')) LIKE :q",
        is_projection_enabled=False,
    )

    assert "search_taxonomy_codes" not in sql
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in sql
    assert "provider_taxonomy.healthcare_provider_taxonomy_code IN (:taxonomy_code)" in sql


@pytest.mark.asyncio
@pytest.mark.parametrize("taxonomy_ids", [[], [713]])
@pytest.mark.parametrize(
    ("raw_primary_only", "expects_primary_predicate"),
    [(None, True), ("true", True), ("false", False)],
)
async def test_get_all_applies_primary_taxonomy_to_page_and_count(
    monkeypatch,
    raw_primary_only,
    expects_primary_predicate,
    taxonomy_ids,
):
    conn = RecordingConnection(taxonomy_ids)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    request_args_by_name = {
        "codes": "207Q00000X",
        "include_total": "true",
        "limit": "10",
        "start": "0",
    }
    if raw_primary_only is not None:
        request_args_by_name["primary_only"] = raw_primary_only

    await get_all(types.SimpleNamespace(args=request_args_by_name))

    primary_predicate = "provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'"
    page_sql, page_params = next((sql, params) for sql, params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    resolution_params = next(params for sql, params in conn.sql_calls if sql.startswith("SELECT int_code FROM"))
    assert resolution_params == {"requested_taxonomy_code": "207Q00000X"}
    assert page_sql.count("c.taxonomy_array && ARRAY[__[POSTCOMPILE_taxonomy_id]]::integer[]") == 2
    assert page_params["taxonomy_id"] == next(iter(taxonomy_ids), None)
    assert "c.taxonomy_array && q.int_codes" in count_sql
    assert (primary_predicate in page_sql) is expects_primary_predicate
    assert (primary_predicate in count_sql) is expects_primary_predicate


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raw_primary_only", "expects_primary_predicate"),
    [(None, True), ("false", False)],
)
async def test_get_all_location_first_classification_honors_primary_only(
    monkeypatch,
    raw_primary_only,
    expects_primary_predicate,
):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    request_args_by_name = {
        "classification": "Family Medicine",
        "zip_code": "60601",
        "include_total": "true",
    }
    if raw_primary_only is not None:
        request_args_by_name["primary_only"] = raw_primary_only

    await get_all(types.SimpleNamespace(args=request_args_by_name))

    primary_predicate = "provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'"
    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    for sql in (page_sql, count_sql):
        assert "AS provider_taxonomy_match ON TRUE" in sql
        assert (primary_predicate in sql) is expects_primary_predicate


@pytest.mark.asyncio
async def test_get_all_classification_count_allows_non_primary_taxonomies(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(
        types.SimpleNamespace(
            args={
                "count_only": "1",
                "format": "all",
                "classification": "Family Medicine",
                "primary_only": "false",
            }
        )
    )

    assert "CROSS JOIN LATERAL unnest" in conn.last_sql
    assert "healthcare_provider_primary_taxonomy_switch" not in conn.last_sql


@pytest.mark.asyncio
async def test_get_all_multi_code_taxonomy_page_uses_taxonomy_first_without_location(monkeypatch):
    """Drive unbounded multi-code taxonomy page queries from mrf.npi_taxonomy while keeping count unchanged."""
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(
        types.SimpleNamespace(
            args={
                "codes": "2080P0006X,2080P0008X,2080C0008X",
                "include_total": "true",
                "limit": "25",
                "start": "0",
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in page_sql
    assert "AND EXISTS (" in page_sql
    assert "c.taxonomy_array && q.int_codes" not in page_sql
    assert "c.taxonomy_array && q.int_codes" in count_sql


@pytest.mark.asyncio
async def test_get_all_entity_type_with_zip_and_taxonomy_keeps_location_first(monkeypatch):
    """Avoid nationwide taxonomy_matched_npi materialization when entity_type_code has no name filter."""
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(
        types.SimpleNamespace(
            args={
                "zip_code": "48346",
                "city": "CLARKSTON",
                "state": "MI",
                "codes": "103G00000X,2084N0400X",
                "entity_type_code": "1",
                "primary_only": "true",
                "include_total": "true",
                "limit": "50",
            }
        )
    )

    page_sql, page_params = next((sql, params) for sql, params in conn.sql_calls if "page_npis AS" in sql)
    count_sql, count_params = next((sql, params) for sql, params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    for sql, params in ((page_sql, page_params), (count_sql, count_params)):
        assert "taxonomy_matched_npi AS MATERIALIZED" not in sql
        assert "AS provider_taxonomy_match ON TRUE" in sql
        assert "entity_type_provider.entity_type_code = :entity_type_code" in sql
        assert params["entity_type_code"] == 1

    named_conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(named_conn))
    await get_all(
        types.SimpleNamespace(
            args={
                "zip_code": "48346",
                "codes": "103G00000X,2084N0400X",
                "entity_type_code": "1",
                "q": "Smith",
                "primary_only": "true",
                "limit": "50",
            }
        )
    )
    named_page_sql = next(sql for sql, _params in named_conn.sql_calls if "page_npis AS" in sql)
    assert "taxonomy_matched_npi AS MATERIALIZED" in named_page_sql


@pytest.mark.asyncio
async def test_get_all_rejects_invalid_primary_only():
    with pytest.raises(sanic.exceptions.InvalidUsage, match="primary_only.*boolean"):
        await get_all(types.SimpleNamespace(args={"codes": "207Q00000X", "primary_only": "sometimes"}))


def _assert_plan_scoped_sql(page_sql: str, count_sql: str, zip_code: str | None, name_query: str | None) -> None:
    """Assert expected CTE and membership structure for plan-scoped /api/v1/npi/all SQL."""
    plan_table_sql = "SELECT npi FROM mrf.ptg2_v3_npi_scope"
    scoped_sql = f"IN ({plan_table_sql}"
    assert plan_table_sql in page_sql and plan_table_sql in count_sql
    assert ("location_npis AS MATERIALIZED" in page_sql) is (zip_code is not None)
    assert "location_npis AS MATERIALIZED" not in count_sql
    if name_query:
        assert scoped_sql in page_sql and scoped_sql in count_sql
        assert "filtered_npi AS MATERIALIZED" not in page_sql
        assert "filtered_npi AS MATERIALIZED" in count_sql
        assert "AND EXISTS (" in page_sql
        assert page_sql.index(scoped_sql) < page_sql.index("ORDER BY b.npi") < page_sql.index("LIMIT :limit")
    elif zip_code:
        location_sql, membership_sql = page_sql.split("SELECT npi FROM location_npis", 1)
        assert scoped_sql not in location_sql
        assert "city_name = :city" in location_sql and "state_name = :state" in location_sql
        assert "COALESCE(c.zip5" in location_sql
        assert membership_sql.index(scoped_sql) < membership_sql.index("LIMIT :limit")
        assert membership_sql.count(scoped_sql) == 1
    else:
        assert "plan_members AS MATERIALIZED" in page_sql
        assert "plan_members AS MATERIALIZED" in count_sql
        assert page_sql.count(plan_table_sql) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("zip_code", "name_query"), [(None, None), (None, "clinic"), ("84001", None)])
async def test_get_all_applies_plan_scope_to_page_and_count(monkeypatch, zip_code, name_query):
    """Verify plan release scoping on both bare plan-first and filtered /api/v1/npi/all queries."""
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    snapshot_keys_by_name = {"plan_scope_snapshot_keys_0": [17], "plan_scope_snapshot_keys_1": [23, 29]}
    scope_sql = (
        "SELECT npi FROM mrf.ptg2_v3_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
        " UNION ALL SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_1)"
    )
    monkeypatch.setattr(
        npi_module, "_plan_release_npi_scope", AsyncMock(return_value=(scope_sql, snapshot_keys_by_name))
    )

    await get_all(
        types.SimpleNamespace(
            args={
                "plan_release_id": "hprelease_" + "0" * 26,
                "include_total": "true",
                "limit": "10",
                "start": "0",
                **({"zip_code": zip_code, "city": "Example City", "state": "UT"} if zip_code else {}),
                **({"q": name_query} if name_query else {}),
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(" in sql)
    assert all(
        params[key] == snapshot_keys
        for _sql, params in conn.sql_calls
        for key, snapshot_keys in snapshot_keys_by_name.items()
    )
    _assert_plan_scoped_sql(page_sql, count_sql, zip_code, name_query)


@pytest.mark.asyncio
async def test_plan_release_npi_scope_unions_v3_and_v4(monkeypatch):
    plan_release_id = "hprelease_" + "0" * 26
    bindings = (
        types.SimpleNamespace(snapshot_id="snapshot-v3"),
        types.SimpleNamespace(snapshot_id="snapshot-v4"),
    )
    tables_by_snapshot = {
        "snapshot-v3": types.SimpleNamespace(
            shared_snapshot_key=11,
            uses_v4_graph=False,
        ),
        "snapshot-v4": types.SimpleNamespace(
            shared_snapshot_key=22,
            uses_v4_graph=True,
        ),
    }
    selection = types.SimpleNamespace(
        in_network_bindings=bindings,
        network_tables_by_snapshot=lambda: tables_by_snapshot,
    )
    resolver = AsyncMock(return_value=selection)
    monkeypatch.setattr(provider_search_sql, "resolve_plan_release_serving", resolver)

    sql, params = await npi_module._plan_release_npi_scope(
        object(),
        plan_release_id,
    )

    assert resolver.await_count == 1
    assert resolver.await_args.args[1] == plan_release_id
    assert "mrf.ptg2_v3_npi_scope" in sql
    assert "mrf.ptg2_v4_npi_scope" in sql
    assert sorted(params.values()) == [[11], [22]]


@pytest.mark.asyncio
async def test_plan_release_npi_scope_fails_closed_when_not_serving(monkeypatch):
    monkeypatch.setattr(
        provider_search_sql,
        "resolve_plan_release_serving",
        AsyncMock(return_value=None),
    )

    sql, params = await npi_module._plan_release_npi_scope(
        object(),
        "hprelease_" + "0" * 26,
    )

    assert sql == "SELECT NULL::BIGINT AS npi WHERE FALSE"
    assert params == {}


@pytest.mark.asyncio
async def test_plan_release_npi_scope_rejects_invalid_release_id():
    with pytest.raises(sanic.exceptions.InvalidUsage, match="plan_release_id"):
        await npi_module._plan_release_npi_scope(object(), "not-a-release")


@pytest.mark.asyncio
async def test_plan_release_npi_scope_requires_session():
    with pytest.raises(RuntimeError, match="session not available"):
        await npi_module._plan_release_npi_scope(
            None,
            "hprelease_" + "0" * 26,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("selection", "message"),
    [
        (
            types.SimpleNamespace(network_tables_by_snapshot=lambda: None),
            "incomplete network bindings",
        ),
        (
            types.SimpleNamespace(
                in_network_bindings=(types.SimpleNamespace(snapshot_id="snapshot"),),
                network_tables_by_snapshot=lambda: {"snapshot": types.SimpleNamespace(shared_snapshot_key=None)},
            ),
            "not bound to strict shared-block storage",
        ),
    ],
)
async def test_plan_release_npi_scope_rejects_incomplete_serving_bindings(
    monkeypatch,
    selection,
    message,
):
    monkeypatch.setattr(
        provider_search_sql,
        "resolve_plan_release_serving",
        AsyncMock(return_value=selection),
    )

    with pytest.raises(RuntimeError, match=message):
        await npi_module._plan_release_npi_scope(
            object(),
            "hprelease_" + "0" * 26,
        )


@pytest.mark.asyncio
async def test_plan_release_npi_scope_fails_closed_without_network_bindings(
    monkeypatch,
):
    monkeypatch.setattr(
        provider_search_sql,
        "resolve_plan_release_serving",
        AsyncMock(
            return_value=types.SimpleNamespace(
                in_network_bindings=(),
                network_tables_by_snapshot=lambda: {},
            )
        ),
    )

    sql, params = await npi_module._plan_release_npi_scope(
        object(),
        "hprelease_" + "0" * 26,
    )

    assert sql == "SELECT NULL::BIGINT AS npi WHERE FALSE"
    assert params == {}


def test_taxonomy_cte_uses_scalar_codes_without_name_filter():
    sql = npi_module._provider_taxonomy_matched_npi_cte(
        "1=1",
        code_placeholders=(":taxonomy_code",),
        primary_only=True,
    )

    assert "IN (:taxonomy_code)" in sql
    assert "healthcare_provider_primary_taxonomy_switch" in sql


@pytest.mark.asyncio
async def test_name_taxonomy_projection_disabled_skips_startup_catalog(monkeypatch):
    scalar = AsyncMock()
    monkeypatch.setattr(
        npi_module,
        "ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION",
        False,
    )
    monkeypatch.setattr(npi_module.db, "scalar", scalar)

    await npi_module._assert_npi_search_taxonomy_projection_ready()

    scalar.assert_not_awaited()


@pytest.mark.asyncio
async def test_name_taxonomy_projection_enabled_requires_current_gin(monkeypatch):
    scalar = AsyncMock(return_value=False)
    monkeypatch.setattr(
        npi_module,
        "ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION",
        True,
    )
    monkeypatch.setattr(npi_module.db, "scalar", scalar)

    with pytest.raises(
        RuntimeError,
        match="npi_search_taxonomy_projection_not_ready",
    ):
        await npi_module._assert_npi_search_taxonomy_projection_ready()

    sql = str(scalar.await_args.args[0])
    assert "projection_index.indrelid = 'mrf.npi'::regclass" in sql
    assert "publication_receipt" not in sql
    assert "npi_idx_search_taxonomy_codes" in sql
    assert "projection_index_method.amname = 'gin'" in sql
    assert "projection_index.indisvalid" in sql
    assert "projection_index.indisready" in sql
    assert "projection_index.indkey[0] = projection_column.attnum" in sql

    scalar.return_value = True
    await npi_module._assert_npi_search_taxonomy_projection_ready()


def _name_taxonomy_provider_record(provider_npi):
    provider_record_map = _provider_directory_row_mapping()
    return (
        (provider_npi,)
        + tuple(provider_record_map.get(column.key) for column in npi_module._npi_serving_columns())
        + tuple(provider_record_map.get(column.key) for column in npi_module.NPIAddress.__table__.columns)
        + (1, 52)
    )


@asynccontextmanager
async def _existing_snapshot(_database, session=None, *, reuse=False):
    yield session


@pytest.mark.asyncio
async def test_get_all_name_taxonomy_page_reuses_match_for_exact_total(monkeypatch):
    """Keep taxonomy, status, and enrichment reads concurrent after paging."""
    monkeypatch.setattr(provider_profile_snapshot, "provider_directory_read_snapshot", _existing_snapshot)
    provider_npi = 1000000049
    request_session = object()
    provider_record = _name_taxonomy_provider_record(provider_npi)
    status_started = asyncio.Event()
    enrichment_started = asyncio.Event()
    taxonomy_started = asyncio.Event()

    async def fake_apply_location_statuses(locations, *, session=None, use_request_session=False):
        assert session is request_session
        status_started.set()
        await asyncio.wait_for(asyncio.gather(enrichment_started.wait(), taxonomy_started.wait()), timeout=1)
        for location in locations:
            location["location_status"] = "active"

    async def fake_fetch_enrichment(npis, *, include_chain=False, session=None):
        assert npis == [provider_npi]
        assert include_chain is False
        assert session is None
        enrichment_started.set()
        await asyncio.wait_for(asyncio.gather(status_started.wait(), taxonomy_started.wait()), timeout=1)
        return {provider_npi: {"status": "active"}}

    async def fake_conn_all(sql, **_params):
        if "SELECT taxonomy.*" not in str(sql):
            return [provider_record]
        taxonomy_started.set()
        await asyncio.wait_for(asyncio.gather(status_started.wait(), enrichment_started.wait()), timeout=1)
        return []

    conn = types.SimpleNamespace(all=AsyncMock(side_effect=fake_conn_all))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.npi_address"))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", fake_apply_location_statuses)
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", fake_fetch_enrichment)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_provider_list_connection", lambda *_args, **_kwargs: FakeAcquire(conn))

    response = await get_all(
        types.SimpleNamespace(
            ctx=types.SimpleNamespace(sa_session=request_session),
            args={"q": "smith", "codes": "1223E0200X", "limit": "10"},
        )
    )
    response_body = json.loads(response.body)

    assert response_body["total"] == 52
    assert response_body["total_source"] == "computed"
    assert [provider_result["npi"] for provider_result in response_body["rows"]] == [provider_npi]
    assert response_body["rows"][0]["location_status"] == "active"
    assert response_body["rows"][0]["provider_enrichment_summary"] == {"status": "active"}
    page_sql = str(conn.all.await_args_list[0].args[0])
    assert page_sql.count("taxonomy_matched_npi AS MATERIALIZED") == 1
    assert "COUNT(*) OVER () AS provider_total" in page_sql
    assert "ORDER BY taxonomy.npi, taxonomy.checksum" in str(conn.all.await_args_list[1].args[0])
    assert not any("SELECT COUNT(DISTINCT" in str(call.args[0]) for call in conn.all.await_args_list)
    assert not any("custom_import_provider_relation" in str(call.args[0]) for call in conn.all.await_args_list)


@pytest.mark.asyncio
async def test_get_all_name_taxonomy_cancels_sibling_reads_on_failure(monkeypatch):
    """Finish sibling cancellation before propagating a taxonomy read failure."""
    monkeypatch.setattr(provider_profile_snapshot, "provider_directory_read_snapshot", _existing_snapshot)
    provider_npi = 1000000049
    request_session = object()
    provider_record = _name_taxonomy_provider_record(provider_npi)
    status_started = asyncio.Event()
    enrichment_started = asyncio.Event()
    never_finishes = asyncio.Event()
    cancelled_reads = set()

    async def block_read(name, started):
        started.set()
        try:
            await never_finishes.wait()
        except asyncio.CancelledError:
            cancelled_reads.add(name)
            raise

    async def fake_status(_locations, *, session=None, use_request_session=False):
        assert session is request_session
        await block_read("status", status_started)

    async def fake_enrichment(_npis, *, include_chain=False, session=None):
        assert include_chain is False and session is None
        await block_read("enrichment", enrichment_started)

    async def fake_conn_all(sql, **_params):
        if "SELECT taxonomy.*" not in str(sql):
            return [provider_record]
        await asyncio.gather(status_started.wait(), enrichment_started.wait())
        raise RuntimeError("taxonomy read failed")

    conn = types.SimpleNamespace(all=AsyncMock(side_effect=fake_conn_all))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.npi_address"))
    monkeypatch.setattr(npi_module, "_apply_location_statuses", fake_status)
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", fake_enrichment)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_provider_list_connection", lambda *_args, **_kwargs: FakeAcquire(conn))

    with pytest.raises(RuntimeError, match="taxonomy read failed"):
        await get_all(
            types.SimpleNamespace(
                ctx=types.SimpleNamespace(sa_session=request_session),
                args={"q": "smith", "codes": "1223E0200X", "limit": "10"},
            )
        )
    assert cancelled_reads == {"status", "enrichment"}


@pytest.mark.asyncio
async def test_get_all_name_taxonomy_relevance_keeps_candidate_score(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(
        types.SimpleNamespace(
            args={
                "q": "clinic",
                "codes": "207Q00000X",
                "order_by": "relevance",
                "view": "card",
                "include_total": "false",
                "limit": "10",
            }
        )
    )

    page_sql = conn.sql_calls[-1][0]
    assert "SELECT DISTINCT b.npi," in page_sql
    assert "AS relevance_score" in page_sql
    assert "MAX(fn.relevance_score) AS relevance_score" in page_sql
    assert "ORDER BY relevance_score DESC, npi ASC" in page_sql


@pytest.mark.asyncio
async def test_get_all_name_taxonomy_unified_join_matches_serving_index(monkeypatch):
    async def fake_table_columns(table_name, *, session=None):
        assert session is None
        if table_name == "entity_address_unified":
            return npi_module._public_address_serving_column_keys() | {
                "address_precision",
                "location_key",
                "source_count",
                "updated_at",
                "zip5",
                "phone_number",
            }
        return set()

    conn = RecordingConnection()
    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(npi_module, "_table_columns", fake_table_columns)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(
        types.SimpleNamespace(
            args={
                "q": "clinic",
                "codes": "207Q00000X",
                "include_total": "true",
                "limit": "10",
                "start": "0",
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    expected_join = "join mrf.entity_address_unified as c on coalesce(c.npi, c.inferred_npi) = fn.npi"
    for query_sql in (count_sql, page_sql):
        normalized_sql = " ".join(query_sql.lower().split())
        assert "taxonomy_matched_npi as materialized" in normalized_sql
        assert expected_join in normalized_sql
        assert "as provider_taxonomy_match on true" not in normalized_sql

    assert {
        "index_elements": ("coalesce(npi, inferred_npi)",),
        "name": "coalesced_npi",
    } in npi_module.EntityAddressUnified.__my_additional_indexes__


@pytest.mark.asyncio
async def test_get_all_unified_network_filter_matches_serving_index(monkeypatch):
    """Keep network SQL aligned with the serving partial-index predicate."""
    conn = RecordingConnection()
    monkeypatch.setattr(
        npi_module,
        "_address_serving_table_sql",
        AsyncMock(return_value="mrf.entity_address_unified"),
    )
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(
        types.SimpleNamespace(
            args={
                "plan_network": "424242424",
                "include_total": "false",
                "limit": "1",
            }
        )
    )

    page_sql, params = next(call for call in conn.sql_calls if "plans_network_array &&" in call[0])
    normalized_sql = " ".join(page_sql.lower().split())
    assert "c.type in ('primary', 'secondary', 'practice', 'site')" in normalized_sql
    assert "plans_network_array && :plan_network_array" in normalized_sql
    assert ") as eligible_npi order by npi + 0" in normalized_sql
    assert params["plan_network_array"] == [424242424]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("extra_args", "inline_registry"),
    [
        ({"zip_code": "12345", "city": "Example", "state": "NY"}, True),
        ({"zip_code": "12345", "entity_type_code": "1"}, False),
        ({"city": "Example", "state": "NY"}, False),
        ({"zip_code": "12345", "q": "clinic"}, False),
    ],
)
async def test_organization_zip_page_registry_lookup(monkeypatch, extra_args, inline_registry):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    await get_all(types.SimpleNamespace(args={"entity_type_code": "2", "include_total": "1", **extra_args}))

    page = next(sql for sql, _ in conn.sql_calls if "page_npis AS" in sql)
    assert ("filtered_npi AS NOT MATERIALIZED" in page) is inline_registry
    assert ("filtered_npi AS MATERIALIZED" in page) is not inline_registry
    assert "b.entity_type_code = :entity_type_code" in page
    count = next(sql for sql, _ in conn.sql_calls if "COUNT(DISTINCT" in sql)
    assert "filtered_npi AS NOT MATERIALIZED" not in count


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("changes", "local_lookup"),
    [
        ({}, True),
        ({"view": "card"}, True),
        ({"entity_type_code": "1"}, False),
        ({"state": ""}, False),
        ({"order_by": "relevance"}, False),
        ({"codes": "207Q00000X"}, False),
        ({"min_address_sources": "2"}, False),
    ],
)
async def test_named_organization_zip_page_uses_same_office_filters(monkeypatch, changes, local_lookup):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    query_by_name = {
        "q": "clinic",
        "entity_type_code": "2",
        "zip_code": "12345",
        "city": "Example",
        "state": "NY",
        "include_total": "1",
        "start": "5",
        "limit": "6",
        **changes,
    }
    await get_all(types.SimpleNamespace(args=query_by_name))
    page, params = next(call for call in conn.sql_calls if "page_npis AS" in call[0])
    assert ("zip_npis AS MATERIALIZED" in page) is local_lookup
    assert all("zip_npis AS MATERIALIZED" not in sql for sql, _ in conn.sql_calls if "COUNT(DISTINCT" in sql)
    if local_lookup:
        office_filters = re.findall(r"WHERE (c\.type IN [^\n]+)", page)
        assert len(office_filters) == 3 and len(set(office_filters)) == 1
        assert all(
            fragment in office_filters[0] for fragment in ("city_name = :city", "state_name = :state", ":zip_code")
        )
        assert "COALESCE(c.npi, c.inferred_npi) AS npi" in page
        assert (
            "LIKE ANY(CAST(:q_l AS text[]))" in page
            and "b.entity_type_code = :entity_type_code AND b.npi = z.npi OFFSET 0" in page
        )
        assert (params["q_f"], params["start"], params["limit"]) == ("clinic%", 5, 6)


@pytest.mark.asyncio
async def test_get_all_zip_phone_and_name_filters_are_applied(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "q": "walgreen",
            "zip_code": "60601-1234",
            "phone": "(312) 555-1212",
            "first_name": "john",
            "last_name": "doe",
            "organization_name": "walgreens",
            "address_key": "3A47E595-03BF-597D-8825-04B75D783FC9",
            "entity_type_code": "2",
            "limit": "5",
            "start": "0",
        }
    )
    await get_all(request)

    assert conn.last_params["zip_code"] == "60601"
    assert conn.last_params["phone_digits"] == "3125551212"
    assert conn.last_params["address_key"] == "3a47e595-03bf-597d-8825-04b75d783fc9"
    assert conn.last_params["first_name"] == "%john%"
    assert conn.last_params["last_name"] == "%doe%"
    assert conn.last_params["organization_name"] == "%walgreens%"
    assert conn.last_params["entity_type_code"] == 2
    assert "LEFT(c.postal_code, 5) = :zip_code" in conn.last_sql
    assert "regexp_replace(COALESCE(c.telephone_number, ''), '[^0-9]', '', 'g') = :phone_digits" in conn.last_sql
    assert "c.address_key = CAST(:address_key AS uuid)" in conn.last_sql


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_code,expected_code", [("m", "M"), ("F", "F"), ("u", "U"), ("X", "X")])
async def test_get_all_applies_provider_sex_before_pagination(
    monkeypatch,
    raw_code,
    expected_code,
):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    response = await get_all(
        types.SimpleNamespace(
            args={
                "city": "Chicago",
                "provider_sex_code": raw_code,
                "limit": "5",
                "start": "0",
                "include_total": "0",
            }
        )
    )

    assert json.loads(response.body)["total_source"] == "estimated_page_floor"
    page_sql, page_params = next((sql, params) for sql, params in conn.sql_calls if "page_npis AS" in sql)
    sex_predicate = "sex_provider.provider_sex_code = :provider_sex_code"
    assert sex_predicate in page_sql
    assert page_sql.index(sex_predicate) < page_sql.index("LIMIT :limit")
    assert page_params["provider_sex_code"] == expected_code


@pytest.mark.asyncio
async def test_get_all_provider_sex_filter_is_used_for_count_and_rows(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(
        types.SimpleNamespace(
            args={
                "classification": "Pharmacy",
                "provider_sex_code": "F",
                "limit": "5",
                "include_total": "1",
            }
        )
    )

    sex_predicate = "sex_provider.provider_sex_code = :provider_sex_code"
    assert len(conn.sql_calls) == 2
    assert all(sex_predicate in sql for sql, _params in conn.sql_calls)
    assert all(params["provider_sex_code"] == "F" for _sql, params in conn.sql_calls)


@pytest.mark.asyncio
async def test_get_all_rejects_invalid_provider_sex_code():
    with pytest.raises(
        sanic.exceptions.InvalidUsage,
        match="provider_sex_code must be one of",
    ):
        await get_all(types.SimpleNamespace(args={"city": "Chicago", "provider_sex_code": "female"}))


@pytest.mark.asyncio
async def test_get_all_rejects_provider_sex_for_organizations():
    with pytest.raises(
        sanic.exceptions.InvalidUsage,
        match="cannot be combined with entity_type_code=2",
    ):
        await get_all(
            types.SimpleNamespace(
                args={
                    "city": "Chicago",
                    "entity_type_code": "2",
                    "provider_sex_code": "F",
                }
            )
        )


def test_provider_list_address_type_clause_keeps_normal_lists_primary_only():
    clause = npi_module._provider_list_address_type_clause(
        "c",
        "mrf.entity_address_unified",
        include_service_locations=False,
    )

    assert clause == "c.type = 'primary'"


def test_provider_list_address_type_clause_allows_exact_service_locations():
    clause = npi_module._provider_list_address_type_clause(
        "c",
        "mrf.entity_address_unified",
        include_service_locations=True,
    )

    assert clause == "c.type IN ('primary', 'secondary', 'practice', 'site')"
    assert "mail" not in clause


@pytest.mark.asyncio
async def test_get_all_unified_pages_distinct_npis_and_uses_zip5(monkeypatch):
    conn = RecordingConnection()

    async def fake_table_columns(table_name, *, session=None):
        assert session is None
        if table_name == "entity_address_unified":
            return npi_module._public_address_serving_column_keys() | {
                "address_precision",
                "location_key",
                "source_count",
                "updated_at",
                "zip5",
                "phone_number",
            }
        return set()

    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(npi_module, "_table_columns", fake_table_columns)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "zip_code": "60601-1234",
            "phone": "(312) 555-1212",
            "limit": "5",
            "start": "0",
            "include_total": "0",
        }
    )
    await get_all(request)

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "FROM mrf.entity_address_unified as c" in page_sql
    assert "page_npis AS" in page_sql
    assert "SELECT DISTINCT COALESCE(c.npi, c.inferred_npi) AS npi" in page_sql
    assert "JOIN LATERAL" in page_sql
    assert "AND COALESCE(c.npi, c.inferred_npi) = pn.npi" in page_sql
    assert "c.type IN" in page_sql
    assert all(f"'{location_type}'" in page_sql for location_type in ("primary", "secondary", "practice", "site"))
    assert "COALESCE(c.zip5, LEFT(COALESCE(c.postal_code, ''), 5)) = :zip_code" in page_sql
    assert "AND (c.zip5 = :zip_code OR c.zip5 IS NULL)" in page_sql
    assert "phone_candidates AS MATERIALIZED" in page_sql
    assert "provider_directory_address_overlay AS overlay" in page_sql
    assert "provider_directory_endpoint_dataset AS dataset" in page_sql
    assert "dataset.is_current IS TRUE" in page_sql
    assert "COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)" in page_sql
    assert "current_run.run_id = overlay.last_seen_run_id" in page_sql
    assert "JOIN phone_candidates AS phone_match" in page_sql
    assert "c.type = 'primary'" not in page_sql
    assert "LEFT(c.postal_code, 5) = :zip_code" not in page_sql

    assert "fallback_npis AS" not in page_sql
    assert "SELECT c.checksum" in page_sql


@pytest.mark.asyncio
@pytest.mark.parametrize("count_only", [False, True])
@pytest.mark.parametrize("has_projection", [False, True])
async def test_get_all_compact_zip_exact_count_uses_indexed_office_scope(monkeypatch, count_only, has_projection):
    conn = RecordingConnection()

    @asynccontextmanager
    async def record_sql(*args, **kwargs):
        yield conn

    monkeypatch.setattr(npi_module, "_provider_list_connection", record_sql)
    layout = _layout()
    if has_projection:
        bind_compact_geo_search(layout, CompactAddressRelation(layout.ref_map.schema_name, "network_geo_search"))
    manifest = _lookup_manifest(layout)
    query_by_name = {
        "zip_code": "60601",
        "codes": "TESTCODE",
        "primary_only": "true",
        "include_total": "true",
        "limit": "5",
    }
    if count_only:
        query_by_name["count_only"] = "1"
    with network_address_read_scope(manifest, (7, 42)):
        ordinary = scoped_address_relation_sql("mrf.entity_address_unified")
        sliced = scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        indexed = scoped_address_relation_sql("mrf.entity_address_unified", zip_lookup=True)
        monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value=ordinary))
        reply = await get_all(types.SimpleNamespace(args=query_by_name))

    assert reply.status == 200
    assert (indexed != sliced) is has_projection
    count_sql, params = next((sql, params) for sql, params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    assert indexed != ordinary and indexed in count_sql
    assert "COALESCE(c.zip5, LEFT(COALESCE(c.postal_code, ''), 5)) = :zip_code" in count_sql
    assert "AND (c.zip5 = :zip_code OR c.zip5 IS NULL)" in count_sql
    assert params["_canonical_network_ids"] == [7, 42]
    assert params["zip_code"] == "60601"
    if not count_only:
        page_sql = next(sql for sql, _ in conn.sql_calls if "page_npis AS" in sql)
        assert page_sql.count(indexed) == 2
        assert json.loads(reply.body)["total"] == 5


@pytest.mark.asyncio
async def test_get_all_unified_phone_facet_counts_include_service_locations(monkeypatch):
    class FacetConnection:
        def __init__(self):
            self.sql_calls = []
            self.last_sql = None
            self.last_params = None

        async def all(self, sql, **params):
            self.last_sql = str(sql)
            self.last_params = params
            self.sql_calls.append((str(sql), dict(params)))
            return [("Pharmacy", 1)]

        async def first(self, *_args, **_kwargs):
            return None

    async def fake_table_columns(table_name, *, session=None):
        assert session is None
        if table_name == "entity_address_unified":
            return npi_module._public_address_serving_column_keys() | {
                "address_precision",
                "location_key",
                "source_count",
                "updated_at",
                "zip5",
                "phone_number",
            }
        return set()

    conn = FacetConnection()
    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(npi_module, "_table_columns", fake_table_columns)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "phone": "(312) 555-1212",
            "count_only": "1",
            "response_format": "all",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["rows"] == {"Pharmacy": 1}
    assert conn.last_params["phone_digits"] == "3125551212"
    assert conn.last_params["candidate_limit"] == 500
    assert "FROM mrf.entity_address_unified AS c" in conn.last_sql
    assert "c.type IN ('primary', 'secondary', 'practice', 'site')" in conn.last_sql
    assert "phone_candidates AS MATERIALIZED" in conn.last_sql
    assert "provider_directory_address_overlay AS overlay" in conn.last_sql
    assert "JOIN phone_candidates AS phone_match" in conn.last_sql


def _provider_directory_fallback_record(*, premise_key=None):
    provider_record_map = {
        "npi_code": 1000000049,
        "npi": 1000000049,
        "inferred_npi": None,
        "entity_name": "SYNTHETIC PROVIDER ORGANIZATION",
        "type": "practice",
        "first_line": "115 Example Court",
        "second_line": "Suite 100" if premise_key else None,
        "city_name": "Example City",
        "state_name": "AL",
        "postal_code": "35401",
        "country_code": "US",
        "telephone_number": "+12053663010",
        "phone_number": "2053663010",
        "address_key": "00000000-0000-0000-0000-000000000001"
        if premise_key
        else "e4cd3105-5ce1-efd3-3f31-d48bfa864a13",
        "location_key": "00000000-0000-0000-0000-000000000011",
        "address_sources": ["provider_directory_fhir"],
        "source_record_ids": ["provider_directory_fhir:practitioner_role:synthetic_directory:role-1:loc-1"],
        "source_count": 1,
        "taxonomy_array": [],
        "plans_network_array": [],
        "procedures_array": [],
        "medications_array": [],
    }
    if premise_key:
        provider_record_map["premise_key"] = premise_key
    return provider_record_map


class _ProviderDirectoryFallbackConnection:
    def __init__(self, row):
        self.row = row
        self.sql_calls = []

    async def all(self, sql, **params):
        sql_text = str(sql)
        self.sql_calls.append((sql_text, dict(params)))
        if "page_npis AS" in sql_text:
            return [_MappedProviderDirectoryRow(self.row)]
        return [self.row] if "SELECT c.*" in sql_text else []

    async def first(self, *_args, **_kwargs):
        return None


async def _provider_directory_fallback_columns(table_name, *, session=None):
    assert session is None
    if table_name != "entity_address_unified":
        return set()
    return npi_module._public_address_serving_column_keys() | {
        "address_precision",
        "location_key",
        "premise_key",
        "source_count",
        "updated_at",
        "zip5",
        "phone_number",
        "inferred_npi",
    }


async def _empty_provider_directory_enrichment(*_args, **_kwargs):
    return {}


def _install_provider_directory_fallback(monkeypatch, *, premise_key=None):
    connection = _ProviderDirectoryFallbackConnection(_provider_directory_fallback_record(premise_key=premise_key))
    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(
        npi_module,
        "_table_columns",
        _provider_directory_fallback_columns,
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_enrichment_summary_map",
        _empty_provider_directory_enrichment,
    )
    monkeypatch.setattr(
        npi_module.db,
        "acquire",
        lambda: FakeAcquire(connection),
    )
    return connection


@pytest.mark.asyncio
async def test_get_all_unified_phone_lookup_returns_provider_directory_only_row(monkeypatch):
    """Verify get all unified phone lookup returns provider directory only row."""
    conn = _install_provider_directory_fallback(monkeypatch)

    request = types.SimpleNamespace(
        args={
            "phone": "2053663010",
            "limit": "5",
            "start": "0",
            "include_total": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["total"] == 1
    assert response_body["total_source"] == "estimated_page_floor"
    assert len(response_body["rows"]) == 1
    provider_record_map = response_body["rows"][0]
    assert provider_record_map["npi"] == 1000000049
    assert provider_record_map["provider_organization_name"] == "SYNTHETIC PROVIDER ORGANIZATION"
    assert provider_record_map["entity_type_code"] == 1
    assert provider_record_map["phone_number"] == "2053663010"
    assert provider_record_map["address_key"] == "e4cd3105-5ce1-efd3-3f31-d48bfa864a13"
    assert provider_record_map["address_sources"] == ["provider_directory_fhir"]
    assert provider_record_map["taxonomy_list"] == []
    assert "source_record_ids" not in provider_record_map
    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "c.type IN ('primary', 'secondary', 'practice', 'site')" in page_sql
    assert "provider_directory_address_overlay AS overlay" in page_sql
    assert "dataset.status = 'published'" in page_sql
    assert any(params.get("phone_digits") == "2053663010" for _sql, params in conn.sql_calls)
    page_params = next(params for sql, params in conn.sql_calls if "page_npis AS" in sql)
    assert page_params["candidate_limit"] == 100


def test_provider_list_phone_candidate_limit_covers_page_window_and_stays_bounded():
    assert npi_module._provider_list_phone_candidate_limit(5) == 100
    assert npi_module._provider_list_phone_candidate_limit(20, 20) == 320
    assert npi_module._provider_list_phone_candidate_limit(200, 200) == 500
    assert npi_module._provider_list_phone_candidate_limit(5, count_query=True) == 500


@pytest.mark.asyncio
async def test_get_all_unified_site_key_returns_provider_directory_row(monkeypatch):
    """Verify get all unified address site key lookup returns provider directory only row."""
    address_site_key = "00000000-0000-0000-0000-000000000002"
    conn = _install_provider_directory_fallback(
        monkeypatch,
        premise_key=address_site_key,
    )

    request = types.SimpleNamespace(
        args={
            "address_site_key": address_site_key.upper(),
            "limit": "5",
            "start": "0",
            "include_total": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["total"] == 1
    assert response_body["total_source"] == "estimated_page_floor"
    assert len(response_body["rows"]) == 1
    provider_record_map = response_body["rows"][0]
    assert provider_record_map["npi"] == 1000000049
    assert provider_record_map["address_key"] == "00000000-0000-0000-0000-000000000001"
    assert provider_record_map["address_site_key"] == address_site_key
    assert "premise_key" not in provider_record_map
    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    hydration_sql = next(sql for sql, _params in conn.sql_calls if "SELECT c.*" in sql)
    assert "FROM mrf.entity_address_unified as c" in page_sql
    assert "c.type IN ('primary', 'secondary', 'practice', 'site')" in page_sql
    assert "c.premise_key = CAST(:address_site_key AS uuid)" in page_sql
    assert "c.location_key = ANY(:location_keys)" in hydration_sql
    assert any(params.get("address_site_key") == address_site_key for _sql, params in conn.sql_calls)


@pytest.mark.asyncio
async def test_get_all_unified_exact_npi_lookup_returns_provider_directory_only_row(monkeypatch):
    """Verify get all unified exact npi lookup returns provider directory only row."""
    conn = _install_provider_directory_fallback(monkeypatch)

    request = types.SimpleNamespace(
        args={
            "npi": "1000000049",
            "limit": "5",
            "start": "0",
            "include_total": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["total"] == 1
    assert len(response_body["rows"]) == 1
    provider_record_map = response_body["rows"][0]
    assert provider_record_map["npi"] == 1000000049
    assert provider_record_map["provider_organization_name"] == "SYNTHETIC PROVIDER ORGANIZATION"
    assert provider_record_map["address_sources"] == ["provider_directory_fhir"]
    assert "source_record_ids" not in provider_record_map

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "COALESCE(c.npi, c.inferred_npi) = :npi_filter" in page_sql
    assert "c.type IN ('primary', 'secondary', 'practice', 'site')" in page_sql
    assert any(params.get("npi_filter") == 1000000049 for _sql, params in conn.sql_calls)


@pytest.mark.asyncio
async def test_get_all_rejects_invalid_npi_filter(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args={"npi": "abc"})
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await get_all(request)


@pytest.mark.asyncio
async def test_get_all_unified_exact_lookup_can_include_provider_directory_source_summary(monkeypatch):
    """Verify get all unified exact lookup can include provider directory source summary."""

    async def fake_source_detail_map(source_ids, **_kwargs):
        assert source_ids == ["synthetic_directory"]
        return {
            "synthetic_directory": {
                "source": "provider_directory_fhir",
                "source_id": "synthetic_directory",
                "endpoint_id": "synthetic_endpoint",
                "canonical_api_base": "https://fhir.example.invalid/provider-directory",
                "org_name": "Synthetic Health Plan",
                "plan_name": "Provider Directory",
            }
        }

    conn = _install_provider_directory_fallback(monkeypatch)
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_source_detail_map", fake_source_detail_map)

    request = types.SimpleNamespace(
        args={
            "phone": "2053663010",
            "address_key": "e4cd3105-5ce1-efd3-3f31-d48bfa864a13",
            "include_sources": "true",
            "limit": "5",
            "start": "0",
            "include_total": "0",
        }
    )
    resp = await get_all(request)
    provider_record_map = json.loads(resp.body)["rows"][0]
    assert conn.sql_calls

    assert provider_record_map["provider_directory_sources"] == [
        {
            "source": "provider_directory_fhir",
            "source_ids": ["synthetic_directory"],
            "endpoint_id": "synthetic_endpoint",
            "catalog_aliases_verified": False,
            "catalog_aliases": [
                {
                    "source_id": "synthetic_directory",
                    "org_name": "Synthetic Health Plan",
                    "plan_name": "Provider Directory",
                }
            ],
        }
    ]
    assert "source_record_ids" not in provider_record_map


@pytest.mark.asyncio
async def test_get_all_rejects_invalid_entity_type_code(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(args={"q": "walgreen", "entity_type_code": "7"})
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await get_all(request)


@pytest.mark.asyncio
async def test_get_all_rejects_conflicting_zip_aliases(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "q": "walgreen",
            "zip_code": "60601",
            "postal_code": "60602",
        }
    )
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await get_all(request)


@pytest.mark.asyncio
async def test_get_all_applies_procedure_and_medication_all_match_filters(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(
        npi_module,
        "_resolve_npi_filter_capabilities",
        lambda: asyncio.sleep(
            0,
            result={
                "npi_procedures_array_available": True,
                "npi_medications_array_available": True,
                "pricing_provider_procedure_available": False,
                "pricing_provider_prescription_available": False,
            },
        ),
    )

    request = types.SimpleNamespace(
        args={
            "procedure_codes": "1001,1002",
            "procedure_code_system": "HP_PROCEDURE_CODE",
            "medication_codes": "2001,2002",
            "medication_code_system": "HP_RX_CODE",
            "year": "2023",
            "limit": "5",
            "start": "0",
        }
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["total"] == 5
    assert "c.procedures_array @> ARRAY[:procedure_code_0]::INTEGER[]" in conn.last_sql
    assert "c.procedures_array @> ARRAY[:procedure_code_1]::INTEGER[]" in conn.last_sql
    assert "c.medications_array @> ARRAY[:medication_code_0]::INTEGER[]" in conn.last_sql
    assert "c.medications_array @> ARRAY[:medication_code_1]::INTEGER[]" in conn.last_sql
    assert conn.last_params["procedure_code_0"] == 1001
    assert conn.last_params["procedure_code_1"] == 1002
    assert conn.last_params["medication_code_0"] == 2001
    assert conn.last_params["medication_code_1"] == 2002
    assert conn.last_params["filter_year"] == 2023


@pytest.mark.asyncio
async def test_get_all_rejects_invalid_procedure_code_system(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "procedure_codes": "1001",
            "procedure_code_system": "LOINC",
        }
    )
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await get_all(request)


@pytest.mark.asyncio
async def test_get_all_rejects_non_numeric_internal_medication_codes(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={
            "medication_codes": "ABC123",
            "medication_code_system": "HP_RX_CODE",
        }
    )
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await get_all(request)


@pytest.mark.asyncio
async def test_get_all_falls_back_to_exists_when_arrays_unavailable(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(
        npi_module,
        "_resolve_npi_filter_capabilities",
        lambda: asyncio.sleep(
            0,
            result={
                "npi_procedures_array_available": False,
                "npi_medications_array_available": False,
                "pricing_provider_procedure_available": True,
                "pricing_provider_prescription_available": True,
            },
        ),
    )

    request = types.SimpleNamespace(
        args={
            "procedure_codes": "1001",
            "procedure_code_system": "HP_PROCEDURE_CODE",
            "medication_codes": "2001",
            "medication_code_system": "HP_RX_CODE",
            "limit": "5",
            "start": "0",
        }
    )
    await get_all(request)
    assert "EXISTS (SELECT 1 FROM mrf.pricing_provider_procedure" in conn.last_sql
    assert "EXISTS (SELECT 1 FROM mrf.pricing_provider_prescription" in conn.last_sql
    assert "c.procedures_array @> ARRAY[:procedure_code_0]::INTEGER[]" not in conn.last_sql
    assert "c.medications_array @> ARRAY[:medication_code_0]::INTEGER[]" not in conn.last_sql


def test_names_like_filter_clause_default_like_uses_indexed_name_fields(monkeypatch):
    monkeypatch.setattr(npi_module, "ENABLE_TRGM_FUZZY_NAME_SEARCH", False)
    clause, params = npi_module._names_like_filter_clause("d", ["cvs"])
    assert " % :" not in clause
    assert "name_like_0" in params
    assert "name_like_0_fuzzy" not in params
    assert "d.provider_first_name" in clause
    assert "d.provider_last_name" in clause
    assert "d.provider_organization_name" in clause
    assert " OR " in clause


def test_names_like_filter_clause_tokenizes_punctuation_as_and_terms(monkeypatch):
    monkeypatch.setattr(npi_module, "ENABLE_TRGM_FUZZY_NAME_SEARCH", False)

    clause, params = npi_module._names_like_filter_clause(
        "d",
        ["  Smith,   Adam  "],
    )

    assert params == {
        "name_like_0_0": "%smith%",
        "name_like_0_1": "%adam%",
    }
    assert ") AND (" in clause
    assert ":name_like_0_0" in clause
    assert ":name_like_0_1" in clause


@pytest.mark.asyncio
async def test_get_all_punctuation_only_name_filters_fail_closed(monkeypatch):
    """Legacy punctuation-only name_like fails closed while invalid q is rejected before DB execution."""
    import sanic

    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    await get_all(
        types.SimpleNamespace(
            args={
                "name_like": "---",
                "include_total": "false",
                "limit": "5",
                "start": "0",
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    assert "WHERE FALSE" in page_sql

    conn.sql_calls.clear()
    for bad_q in ("---", "D", "D a", "%%%"):
        with pytest.raises(sanic.exceptions.InvalidUsage):
            await get_all(
                types.SimpleNamespace(
                    args={
                        "q": bad_q,
                        "include_total": "false",
                        "limit": "5",
                        "start": "0",
                    }
                )
            )
    assert conn.sql_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("view", "state", "limit", "start", "is_card"),
    [
        pytest.param("", None, 10, 0, False, id="full-view"),
        pytest.param("card", None, 5, 0, True, id="first-card-page"),
        pytest.param("card", None, 50, 50, True, id="second-card-page"),
        pytest.param("card", "IL", 10, 0, True, id="filtered-card"),
    ],
)
async def test_get_all_relevance_order_is_additive_and_stably_tied_by_npi(
    monkeypatch, view, state, limit, start, is_card
):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(
        types.SimpleNamespace(
            args={
                "q": "Smith, Adam",
                "order_by": "relevance",
                "view": view,
                "include_total": "false",
                "limit": str(limit),
                "start": str(start),
                "state": state,
            }
        )
    )

    page_sql, page_params = next(
        (sql_text, params) for sql_text, params in conn.sql_calls if "page_npis AS" in sql_text
    )
    assert "WITH tiered_pool AS (" in page_sql
    assert "AS relevance_score" in page_sql
    assert re.search(r"ORDER BY relevance_score DESC, npi ASC\s+LIMIT :limit OFFSET :start", page_sql)
    assert "ORDER BY sub_s._search_relevance DESC, sub_s.npi_code ASC" in page_sql
    assert "JOIN LATERAL (" in page_sql
    if is_card:
        assert "1 AS provider_address_total" in page_sql
        assert "LIMIT 1" in page_sql
    else:
        assert "COUNT(*) OVER () AS provider_address_total" in page_sql
    assert page_params["relevance_q"] == "smith adam"
    assert page_params["_tr_2fe"] == "adam"
    assert page_params["_tr_2le"] == "smith"
    assert (page_params["limit"], page_params["start"]) == (limit, start)


def test_names_like_filter_clause_can_enable_trgm_fuzzy(monkeypatch):
    monkeypatch.setattr(npi_module, "ENABLE_TRGM_FUZZY_NAME_SEARCH", True)
    clause, params = npi_module._names_like_filter_clause("d", ["cvs"])
    assert " % :name_like_0_fuzzy" in clause
    assert params["name_like_0"] == "%cvs%"
    assert params["name_like_0_fuzzy"] == "cvs"


@pytest.mark.asyncio
async def test_get_all_handles_sparse_positional_rows_without_crashing(monkeypatch):
    class SparseResultConnection:
        def __init__(self):
            self.calls = 0

        async def all(self, sql, **_kwargs):
            self.calls += 1
            if "COUNT(DISTINCT c.npi)" in str(sql):
                return [(1,)]

            # Simulate legacy/sparse row shape where address payload has fewer
            # columns than model metadata expects (e.g. missing optional arrays).
            # The handler must not crash with tuple index errors.
            row = [None] * 66
            row[1] = 1234567890  # b.npi (after npi_code)
            row[2] = "00-0000000"  # employer_identification_number
            row[3] = 2  # entity_type_code
            row[42] = 1234567890  # address npi
            row[43] = "primary"  # address type
            row[49] = "PROVIDENCE"  # city_name
            row[50] = "RI"  # state_name
            row[51] = "02903"  # postal_code
            row[62] = "333600000X"  # healthcare_provider_taxonomy_code
            row[63] = "LIC-1"
            row[64] = "RI"
            row[65] = "Y"
            return [tuple(row)]

        async def first(self, *_args, **_kwargs):
            return None

    conn = SparseResultConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))

    request = types.SimpleNamespace(
        args={"name_like": "cvs", "classification": "Pharmacy", "state": "RI", "limit": "3"}
    )
    resp = await get_all(request)
    response_body = json.loads(resp.body)

    assert response_body["total"] == 1
    assert isinstance(response_body["rows"], list)
    assert len(response_body["rows"]) == 1
    assert response_body["rows"][0]["npi"] == 1234567890
    assert isinstance(response_body["rows"][0].get("taxonomy_list"), list)
    assert "employer_identification_number" not in response_body["rows"][0]
    assert "00-0000000" not in json.dumps(response_body)


@pytest.mark.asyncio
async def test_get_all_keeps_each_positional_rows_own_address(monkeypatch):
    class PositionalResultConnection:
        async def all(self, _sql, **_kwargs):
            def provider_row(street: str, address_key: str):
                row = [None] * 73
                row[0] = 1234567890  # npi_code
                row[1] = 1234567890  # b.npi
                row[3] = 1  # entity_type_code
                row[7] = "Sample"  # provider_first_name
                row[6] = "Clinician"  # provider_last_name
                row[42] = 1234567890  # address npi
                row[43] = "practice"  # address type
                row[53] = street  # first_line
                row[55] = "Example City"
                row[56] = "UT"
                row[57] = "84001"
                row[58] = "US"
                row[66] = address_key
                row[69] = "207Q00000X"
                row[72] = "Y"
                return tuple(row)

            return [
                provider_row(
                    "100 First Avenue",
                    "00000000-0000-0000-0000-000000000101",
                ),
                provider_row(
                    "200 Second Avenue",
                    "00000000-0000-0000-0000-000000000102",
                ),
            ]

        async def first(self, *_args, **_kwargs):
            return None

    monkeypatch.setattr(
        npi_module.db,
        "acquire",
        lambda: FakeAcquire(PositionalResultConnection()),
    )
    response = await get_all(
        types.SimpleNamespace(
            args={
                "name_like": "sample",
                "limit": "3",
                "include_total": "0",
            }
        )
    )
    provider_match = json.loads(response.body)["rows"][0]

    assert [location["first_line"] for location in provider_match["address_list"]] == [
        "100 First Avenue",
        "200 Second Avenue",
    ]


class _MappedProviderDirectoryRow:
    def __init__(self, mapping):
        self._mapping = mapping


class _ProviderDirectoryMappedConnection:
    async def all(self, sql, **_params):
        if "page_npis AS" not in str(sql):
            return []
        return [_MappedProviderDirectoryRow(_provider_directory_row_mapping())]

    async def first(self, *_args, **_kwargs):
        return None


class _MultiLocationMappedConnection:
    def __init__(self, rows, *, taxonomy_rows=None):
        self.rows = rows
        self.taxonomy_rows = taxonomy_rows or []
        self.sql_calls = []

    async def all(self, sql, **params):
        sql_text = str(sql)
        self.sql_calls.append((sql_text, dict(params)))
        if "FROM mrf.npi_taxonomy AS taxonomy" in sql_text:
            return [_MappedProviderDirectoryRow(row) for row in self.taxonomy_rows]
        if "page_npis AS" not in sql_text:
            return []
        return [_MappedProviderDirectoryRow(row) for row in self.rows]

    async def first(self, *_args, **_kwargs):
        return None


class _HydratingMultiLocationConnection(_MultiLocationMappedConnection):
    def __init__(self, rows, hydrated_rows, *, taxonomy_rows=None):
        super().__init__(rows, taxonomy_rows=taxonomy_rows)
        self.hydrated_rows = hydrated_rows

    async def all(self, sql, **params):
        sql_text = str(sql)
        self.sql_calls.append((sql_text, dict(params)))
        if "FROM mrf.npi_taxonomy AS taxonomy" in sql_text:
            return [_MappedProviderDirectoryRow(row) for row in self.taxonomy_rows]
        if "SELECT c.*" in sql_text:
            selected_keys = {str(value) for value in (params.get("location_keys") or [])}
            return [row for row in self.hydrated_rows if str(row.get("location_key") or "") in selected_keys]
        if "page_npis AS" in sql_text:
            return [_MappedProviderDirectoryRow(row) for row in self.rows]
        return []


class _FallbackMultiLocationConnection(_MultiLocationMappedConnection):
    async def all(self, sql, **params):
        sql_text = str(sql)
        self.sql_calls.append((sql_text, dict(params)))
        if "page_npis AS" in sql_text:
            return [
                _MappedProviderDirectoryRow(
                    {
                        **row,
                        "npi_code": row.get("npi") or row.get("inferred_npi"),
                    }
                )
                for row in self.rows
            ]
        if "SELECT c.*" in sql_text:
            return self.rows
        return []


def _provider_directory_row_mapping():
    return {
        "npi_code": 1000000049,
        "npi": 1000000049,
        "entity_type_code": 2,
        "provider_organization_name": "SYNTHETIC PROVIDER ORGANIZATION",
        "employer_identification_number": "private-ein-sentinel",
        "parent_organization_tin": "private-tin-sentinel",
        "search_taxonomy_codes": ["207Q00000X"],
        "type": "practice",
        "first_line": "115 Example Court",
        "city_name": "Example City",
        "state_name": "AL",
        "postal_code": "35401",
        "country_code": "US",
        "telephone_number": "+12053663010",
        "phone_number": "2053663010",
        "address_key": "e4cd3105-5ce1-efd3-3f31-d48bfa864a13",
        "address_sources": ["provider_directory_fhir"],
        "source_record_ids": ["provider_directory_fhir:practitioner_role:synthetic_directory:role-1:loc-1"],
        "source_count": 1,
    }


async def _provider_directory_test_columns(table_name, *, session=None):
    assert session is None
    if table_name != "entity_address_unified":
        return set()
    return npi_module._public_address_serving_column_keys() | {
        "address_precision",
        "location_key",
        "source_count",
        "updated_at",
        "zip5",
        "phone_number",
        "source_record_ids",
    }


async def _empty_provider_enrichment_summary(*_args, **_kwargs):
    return {}


async def _provider_directory_source_detail_map(source_ids, **_kwargs):
    assert source_ids == ["synthetic_directory"]
    return {
        "synthetic_directory": {
            "source": "provider_directory_fhir",
            "source_id": "synthetic_directory",
            "endpoint_id": "synthetic_endpoint",
            "canonical_api_base": "https://fhir.example.invalid/provider-directory",
            "org_name": "Synthetic Health Plan",
            "plan_name": "Provider Directory",
        }
    }


@pytest.mark.asyncio
async def test_npi_all_includes_fhir_sources(monkeypatch):
    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(npi_module, "_table_columns", _provider_directory_test_columns)
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", _empty_provider_enrichment_summary)
    monkeypatch.setattr(
        npi_module, "_fetch_provider_directory_source_detail_map", _provider_directory_source_detail_map
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_location_status_by_record_id",
        AsyncMock(return_value={}),
    )
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(_ProviderDirectoryMappedConnection()))

    request = types.SimpleNamespace(
        args={
            "name_like": "synthetic",
            "include_sources": "true",
            "limit": "5",
            "start": "0",
            "include_total": "0",
        }
    )
    response = await get_all(request)
    provider_match = json.loads(response.body)["rows"][0]

    assert "employer_identification_number" not in provider_match
    assert "parent_organization_tin" not in provider_match
    assert "search_taxonomy_codes" not in provider_match
    assert "private-ein-sentinel" not in json.dumps(provider_match)
    assert "private-tin-sentinel" not in json.dumps(provider_match)

    assert provider_match["provider_directory_sources"] == [
        {
            "source": "provider_directory_fhir",
            "source_ids": ["synthetic_directory"],
            "endpoint_id": "synthetic_endpoint",
            "catalog_aliases_verified": False,
            "catalog_aliases": [
                {
                    "source_id": "synthetic_directory",
                    "org_name": "Synthetic Health Plan",
                    "plan_name": "Provider Directory",
                }
            ],
        }
    ]
    assert "source_record_ids" not in provider_match


def _ranked_location_maps():
    return [
        {
            "npi_code": 1000000007,
            "npi": 1000000007,
            "entity_type_code": 1,
            "provider_first_name": "Sample",
            "provider_last_name_legal_name": "Clinician",
            "type": "practice",
            "first_line": street,
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": f"8400{index}",
            "country_code": "US",
            "telephone_number": f"+1801555010{index}",
            "address_key": f"00000000-0000-0000-0000-00000000010{index}",
            "premise_key": f"00000000-0000-0000-0000-00000000020{index}",
            "address_sources": ["provider_directory_fhir"],
            "source_record_ids": [f"provider_directory_fhir:practitioner_role:synthetic:role-1:loc-{index}"],
            "source_count": 1,
            "provider_address_total": 4,
        }
        for index, street in enumerate(
            (
                "100 Example Ave",
                "200 Example Ave",
                "300 Example Ave",
                "400 Example Ave",
            ),
            start=1,
        )
    ]


def _install_multi_location_dependencies(
    monkeypatch,
    connection,
    *,
    status_by_record_id=None,
):
    monkeypatch.setenv("HLTHPRT_ADDRESS_SERVING_SOURCE", "entity_address_unified")
    monkeypatch.setattr(
        npi_module,
        "_address_serving_table_sql",
        AsyncMock(return_value="mrf.entity_address_unified"),
    )
    monkeypatch.setattr(npi_module, "_table_columns", _provider_directory_test_columns)
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_enrichment_summary_map",
        _empty_provider_enrichment_summary,
    )
    monkeypatch.setattr(
        npi_module,
        "_fetch_location_status_by_record_id",
        AsyncMock(return_value=status_by_record_id or {}),
    )
    monkeypatch.setattr(
        npi_module.db,
        "acquire",
        lambda: FakeAcquire(connection),
    )


async def _first_provider_match(request_args):
    operation_response = await get_all(types.SimpleNamespace(args=request_args))
    return json.loads(operation_response.body)["rows"][0]


def _provider_page_sql(connection):
    return next(
        (statement_sql, statement_params)
        for statement_sql, statement_params in connection.sql_calls
        if "page_npis AS" in statement_sql
    )


def _assert_ranked_location_query_contract(connection):
    page_sql, page_params = _provider_page_sql(connection)
    assert "COUNT(*) OVER () AS provider_address_total" in page_sql
    assert "json_agg(taxonomy ORDER BY taxonomy.checksum)" not in page_sql
    assert any(
        "FROM mrf.npi_taxonomy AS taxonomy" in statement_sql
        for statement_sql, _statement_params in connection.sql_calls
    )
    assert "select sub_s.*, t.*" not in page_sql.lower()
    assert "c.type IN" in page_sql
    assert all(f"'{location_type}'" in page_sql for location_type in ("primary", "secondary", "practice", "site"))
    assert "LIMIT :locations_per_provider" not in page_sql
    assert "locations_per_provider" not in page_params


@pytest.mark.asyncio
async def test_npi_all_returns_three_ranked_locations_with_honest_total(monkeypatch):
    location_maps = _ranked_location_maps()
    nested_taxonomy_map = {
        "npi": 1000000007,
        "checksum": 1,
        "healthcare_provider_taxonomy_code": "207Q00000X",
        "provider_license_number": None,
    }
    location_maps[0]["taxonomy_rows"] = [nested_taxonomy_map]
    location_maps[1]["taxonomy_rows"] = [nested_taxonomy_map]
    location_maps[2]["healthcare_provider_taxonomy_code"] = "207Q00000X"
    connection = _MultiLocationMappedConnection(
        location_maps,
        taxonomy_rows=[nested_taxonomy_map],
    )
    status_by_record_id = {
        location_maps[index]["source_record_ids"][0]: location_status
        for index, location_status in enumerate(("active", "unknown", "unknown", "active"))
    }
    _install_multi_location_dependencies(
        monkeypatch,
        connection,
        status_by_record_id=status_by_record_id,
    )
    provider_match = await _first_provider_match(
        {"name_like": "sample", "limit": "5", "start": "0", "include_total": "0"}
    )

    assert [location["first_line"] for location in provider_match["address_list"]] == [
        "100 Example Ave",
        "400 Example Ave",
        "200 Example Ave",
    ]
    assert provider_match["address_pagination"] == {
        "limit": 3,
        "offset": 0,
        "returned": 3,
        "total": 4,
        "has_more": True,
    }
    assert provider_match["location_status"] == "active"
    assert provider_match["taxonomy_list"] == [{"healthcare_provider_taxonomy_code": "207Q00000X"}]
    assert all("source_record_ids" not in location for location in provider_match["address_list"])
    _assert_ranked_location_query_contract(connection)


@pytest.mark.asyncio
@pytest.mark.parametrize("order_by", ["npi", "relevance"])
async def test_npi_all_card_view_returns_only_compact_typeahead_fields(monkeypatch, order_by):
    location_maps = _ranked_location_maps()[:1]
    location_maps[0].update(
        {
            "provider_last_name": "Clinician",
            "provider_credential_text": "MD",
        }
    )
    taxonomy_map = {
        "npi": 1000000007,
        "checksum": 1,
        "healthcare_provider_taxonomy_code": "207Q00000X",
        "healthcare_provider_primary_taxonomy_switch": "Y",
        "taxonomy_display": "Family Medicine",
    }
    connection = _MultiLocationMappedConnection(
        location_maps,
        taxonomy_rows=[taxonomy_map],
    )
    _install_multi_location_dependencies(monkeypatch, connection)

    response = await get_all(
        types.SimpleNamespace(
            args={
                "q": "sample",
                "view": "card",
                "order_by": order_by,
                "limit": "10",
                "include_total": "0",
            }
        )
    )
    response_document = json.loads(response.body)

    assert response_document["rows"] == [
        {
            "npi": 1000000007,
            "display_name": "Sample Clinician",
            "entity_type": "individual",
            "credential": "MD",
            "primary_specialty": {
                "taxonomy_code": "207Q00000X",
                "display": "Family Medicine",
            },
            "city": "Example City",
            "state": "UT",
            "zip5": "84001",
        }
    ]
    assert len(response.body) < 15_000


@pytest.mark.parametrize(
    ("postal_code", "expected_zip5"),
    [
        ("60601", "60601"),
        ("60601-1234", "60601"),
        ("606011234", "60601"),
        ("not-a-postal-code", None),
        ("6060A", None),
    ],
)
def test_provider_card_zip5_emits_only_schema_valid_values(
    postal_code,
    expected_zip5,
):
    assert npi_module._provider_card_zip5(postal_code) == expected_zip5


def test_provider_card_fills_compact_optional_fields():
    card = npi_module._provider_card_from_mapping(
        {
            "npi": 1000000007,
            "distance_miles": 1.25,
            "taxonomy_list": [
                {
                    "healthcare_provider_taxonomy_code": "207Q00000X",
                    "healthcare_provider_primary_taxonomy_switch": "Y",
                },
                {
                    "healthcare_provider_taxonomy_code": "207Q00000X",
                    "display": "Family Medicine",
                },
            ],
        }
    )

    assert card["primary_specialty"] == {
        "taxonomy_code": "207Q00000X",
        "display": "Family Medicine",
    }
    assert card["zip5"] is None
    assert card["distance_miles"] == 1.25


def _fallback_location_maps():
    return [
        {
            "npi": None,
            "inferred_npi": 1000000015,
            "entity_name": "Synthetic clinic",
            "type": "practice",
            "first_line": f"{index} Fallback Avenue",
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": f"8410{index}",
            "address_key": f"00000000-0000-0000-0000-00000000030{index}",
            "location_key": f"00000000-0000-0000-0000-00000000035{index}",
            "premise_key": f"00000000-0000-0000-0000-00000000040{index}",
            "source_record_ids": [f"provider_directory_fhir:practitioner_role:synthetic:role-2:loc-{index}"],
            "provider_address_total": 4,
        }
        for index in range(1, 5)
    ]


@pytest.mark.asyncio
async def test_npi_all_profile_only_fallback_groups_three_locations(monkeypatch):
    fallback_locations = _fallback_location_maps()
    connection = _FallbackMultiLocationConnection(fallback_locations)
    status_by_record_id = {location["source_record_ids"][0]: "active" for location in fallback_locations}
    _install_multi_location_dependencies(
        monkeypatch,
        connection,
        status_by_record_id=status_by_record_id,
    )
    provider_match = await _first_provider_match(
        {"npi": "1000000015", "limit": "5", "start": "0", "include_total": "0"}
    )

    assert provider_match["npi"] == 1000000015
    assert all(location["npi"] == 1000000015 for location in provider_match["address_list"])

    assert [location["first_line"] for location in provider_match["address_list"]] == [
        "1 Fallback Avenue",
        "2 Fallback Avenue",
        "3 Fallback Avenue",
    ]
    assert provider_match["address_pagination"] == {
        "limit": 3,
        "offset": 0,
        "returned": 3,
        "total": 4,
        "has_more": True,
    }
    page_sql, page_params = _provider_page_sql(connection)
    assert "ROW_NUMBER() OVER" not in page_sql
    assert "COUNT(*) OVER" in page_sql
    assert "COALESCE(c.npi, c.inferred_npi)" in page_sql
    assert page_params["limit"] == 5


def _exact_provider_location_maps(provider_npi):
    return [
        {
            "npi_code": provider_npi,
            "npi": None,
            "inferred_npi": None if index == 1 else provider_npi,
            "entity_name": "Synthetic provider",
            "type": "practice",
            "first_line": street,
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": f"8410{index}",
            "address_key": f"00000000-0000-0000-0000-0000000005{index:02d}",
            "provider_address_total": 3,
        }
        for index, street in enumerate(
            ("100 Example Ave", "200 Example Ave", "300 Example Ave"),
            start=1,
        )
    ]


@pytest.mark.asyncio
async def test_npi_all_exact_provider_page_collects_direct_and_inferred_locations(
    monkeypatch,
):
    provider_npi = 1000000015
    location_maps = _exact_provider_location_maps(provider_npi)
    connection = _MultiLocationMappedConnection(location_maps)
    _install_multi_location_dependencies(monkeypatch, connection)
    provider_match = await _first_provider_match(
        {"npi": str(provider_npi), "limit": "1", "start": "0", "include_total": "0"}
    )

    assert provider_match["npi"] == provider_npi
    assert [location["first_line"] for location in provider_match["address_list"]] == [
        "100 Example Ave",
        "200 Example Ave",
        "300 Example Ave",
    ]
    assert all(location["npi"] == provider_npi for location in provider_match["address_list"])
    assert provider_match["address_pagination"] == {
        "limit": 3,
        "offset": 0,
        "returned": 3,
        "total": 3,
        "has_more": False,
    }
    page_sql, page_params = _provider_page_sql(connection)
    assert "COALESCE(c.npi, c.inferred_npi) = :npi_filter" in page_sql
    assert page_params["limit"] == 1


def _duplicate_search_location_maps(provider_npi, address_key, site_key):
    return [
        {
            "npi_code": provider_npi,
            "npi": provider_npi,
            "entity_type_code": 1,
            "provider_first_name": "Synthetic",
            "provider_last_name_legal_name": "Clinician",
            "type": "practice",
            "first_line": "100 Example Ave",
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": "84101",
            "telephone_number": "2025550101",
            "address_key": address_key,
            "premise_key": site_key,
            "location_key": "synthetic-location-a",
            "address_sources": ["synthetic_source_a"],
            "source_record_ids": ["synthetic:role:active-a"],
            "provider_address_total": 5,
        },
        {
            "npi_code": provider_npi,
            "npi": None,
            "inferred_npi": provider_npi,
            "type": "practice",
            "first_line": "100 Example Ave",
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": "84101",
            "telephone_number": "2025550199",
            "address_key": address_key,
            "premise_key": site_key,
            "location_key": "synthetic-location-b",
            "address_sources": ["synthetic_source_b"],
            "source_record_ids": ["synthetic:role:unknown-b"],
            "provider_address_total": 5,
        },
    ]


def _search_hydration_location_maps(provider_npi):
    location_maps = _duplicate_search_location_maps(
        provider_npi,
        "00000000-0000-0000-0000-000000000601",
        "00000000-0000-0000-0000-000000000701",
    )
    location_maps.extend(
        {
            "npi_code": provider_npi,
            "npi": provider_npi,
            "type": "practice",
            "first_line": f"{index}00 Example Ave",
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": f"8410{index}",
            "address_key": f"00000000-0000-0000-0000-00000000060{index}",
            "location_key": f"synthetic-location-{index}",
            "source_record_ids": [f"synthetic:role:active-{index}"],
            "provider_address_total": 5,
        }
        for index in range(2, 5)
    )
    return location_maps


def _hydrated_location_maps(location_maps):
    return [
        {
            **location_map,
            "taxonomy_array": [100 + index],
            "plans_network_array": [200 + index],
            "procedures_array": [300 + index],
            "medications_array": [400 + index],
            "aca_plan_array": [f"synthetic-aca-{index}"],
            "ptg_plan_array": [f"synthetic-ptg-{index}"],
            "group_plan_array": [f"synthetic-group-{index}"],
            "fax_number": f"20255502{index:02d}",
        }
        for index, location_map in enumerate(location_maps, start=1)
    ]


def _search_location_status_map():
    return {
        "synthetic:role:active-a": "active",
        "synthetic:role:unknown-b": "unknown",
        **{f"synthetic:role:active-{index}": "active" for index in range(2, 5)},
    }


def _assert_hydrated_primary_location(provider_match):
    primary_location = provider_match["address_list"][0]
    assert primary_location["telephone_number"] == "2025550101"
    assert primary_location["address_sources"] == [
        "synthetic_source_a",
        "synthetic_source_b",
    ]
    assert primary_location["aca_plan_array"] == [
        "synthetic-aca-1",
        "synthetic-aca-2",
    ]
    assert primary_location["ptg_plan_array"] == [
        "synthetic-ptg-1",
        "synthetic-ptg-2",
    ]
    assert primary_location["procedures_array"] == [301, 302]
    assert primary_location["medications_array"] == [401, 402]
    assert primary_location["location_status"] == "active"
    for internal_key in (
        "location_key",
        "inferred_npi",
        "source_record_ids",
        "_base_row_identities",
    ):
        assert internal_key not in primary_location


def _hydration_query_details(connection):
    page_sql = next(
        statement_sql for statement_sql, _statement_params in connection.sql_calls if "page_npis AS" in statement_sql
    )
    hydration_sql, hydration_params = next(
        (statement_sql, statement_params)
        for statement_sql, statement_params in connection.sql_calls
        if "SELECT c.*" in statement_sql
    )
    return page_sql, hydration_sql, hydration_params


@pytest.mark.asyncio
async def test_npi_all_search_hydrates_selected_locations_and_merges_base_evidence(
    monkeypatch,
):
    location_maps = _search_hydration_location_maps(1000000023)
    connection = _HydratingMultiLocationConnection(
        location_maps,
        _hydrated_location_maps(location_maps),
    )
    _install_multi_location_dependencies(
        monkeypatch,
        connection,
        status_by_record_id=_search_location_status_map(),
    )
    provider_match = await _first_provider_match(
        {"name_like": "synthetic", "limit": "5", "start": "0", "include_total": "0"}
    )

    assert len(provider_match["address_list"]) == 3
    assert provider_match["address_pagination"] == {
        "limit": 3,
        "offset": 0,
        "returned": 3,
        "total": 4,
        "has_more": True,
    }
    _assert_hydrated_primary_location(provider_match)
    page_sql, hydration_sql, hydration_params = _hydration_query_details(connection)
    assert "c.aca_plan_array" not in page_sql
    assert "c.procedures_array" not in page_sql
    assert "c.location_key = ANY(:location_keys)" in hydration_sql
    assert {"synthetic-location-a", "synthetic-location-b"}.issubset(set(hydration_params["location_keys"]))
    assert "synthetic-location-4" not in hydration_params["location_keys"]


@pytest.mark.asyncio
async def test_npi_all_search_degrades_when_selected_hydration_fails(monkeypatch):
    class FailingHydrationConnection(_HydratingMultiLocationConnection):
        async def all(self, sql, **params):
            if "SELECT c.*" in str(sql):
                raise RuntimeError("synthetic selected hydration failure")
            return await super().all(sql, **params)

    location_maps = _search_hydration_location_maps(1000000023)
    connection = FailingHydrationConnection(
        location_maps,
        _hydrated_location_maps(location_maps),
    )
    _install_multi_location_dependencies(
        monkeypatch,
        connection,
        status_by_record_id=_search_location_status_map(),
    )

    provider_match = await _first_provider_match(
        {"name_like": "synthetic", "limit": "5", "start": "0", "include_total": "0"}
    )

    assert len(provider_match["address_list"]) == 3
    assert provider_match["address_pagination"]["total"] == 4
    assert provider_match["address_pagination"]["has_more"] is True
    assert all("procedures_array" not in location for location in provider_match["address_list"])


def _large_system_location_maps(provider_npi):
    return [
        {
            "npi_code": provider_npi,
            "npi": provider_npi,
            "entity_type_code": 2,
            "provider_organization_name": "Synthetic medical system",
            "type": "practice",
            "first_line": f"{index:04d} Example Ave",
            "city_name": "Example City",
            "state_name": "UT",
            "postal_code": "84101",
            "address_key": (f"00000000-0000-0000-0001-{index:012d}"),
            "location_key": f"synthetic-large-{index:04d}",
            "provider_address_total": 1000,
        }
        for index in range(1000)
    ]


def _large_system_hydrated_locations(location_maps):
    return [
        {
            **location_map,
            "procedures_array": [index],
            "medications_array": [index + 1000],
        }
        for index, location_map in enumerate(location_maps)
    ]


@pytest.mark.asyncio
async def test_npi_all_large_system_hydrates_only_three_selected_locations(
    monkeypatch,
):
    location_maps = _large_system_location_maps(1000000031)
    connection = _HydratingMultiLocationConnection(
        location_maps,
        _large_system_hydrated_locations(location_maps),
    )
    _install_multi_location_dependencies(monkeypatch, connection)
    provider_match = await _first_provider_match(
        {"name_like": "synthetic", "limit": "5", "start": "0", "include_total": "0"}
    )
    _page_sql, _hydration_sql, hydration_params = _hydration_query_details(connection)

    assert len(provider_match["address_list"]) == 3
    assert provider_match["address_pagination"]["total"] == 1000
    assert provider_match["address_pagination"]["has_more"] is True
    assert len(hydration_params["location_keys"]) == 3


def test_overlay_row_merges_by_key():
    address_key = "350a43ae-8b2b-0145-9d07-8a44ad743dcc"
    merged_addresses = npi_module._dedupe_addresses_by_key(
        [
            {
                "type": "practice",
                "address_key": address_key,
                "first_line": "510 E 8TH ST",
                "address_sources": ["mrf"],
                "source_count": 1,
            },
            {
                "type": "practice",
                "address_key": address_key,
                "first_line": "510 E 8TH ST",
                "address_sources": ["provider_directory_fhir"],
                "source_record_ids": ["provider_directory_fhir:organization_address:pdfhir_source:org-1:1"],
                "source_count": 1,
            },
        ]
    )

    assert merged_addresses[1:] == []
    assert merged_addresses[0]["address_sources"] == ["mrf", "provider_directory_fhir"]
    assert merged_addresses[0]["source_record_ids"] == [
        "provider_directory_fhir:organization_address:pdfhir_source:org-1:1"
    ]
    assert merged_addresses[0]["multi_source_confirmed"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("location_args", "primary_only"),
    [
        ({"city": "Chicago", "state": "IL"}, "true"),
        ({"city": "Chicago", "state": "IL"}, "false"),
        ({"state": "IL"}, "true"),
    ],
)
async def test_get_all_ordinary_city_state_code_uses_taxonomy_first_plan(monkeypatch, location_args, primary_only):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(
        types.SimpleNamespace(
            args={
                **location_args,
                "codes": "207X00000X",
                "primary_only": primary_only,
                "include_total": "true",
                "limit": "20",
                "start": "0",
            }
        )
    )

    page_sql, page_params = next((sql, params) for sql, params in conn.sql_calls if "page_npis AS" in sql)
    count_sql, count_params = next((sql, params) for sql, params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    assert not any(sql.startswith("SELECT int_code FROM") for sql, _params in conn.sql_calls)
    primary_predicate = "provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'"
    for sql, param_key, params in (
        (page_sql, "page_provider_taxonomy_code_0", page_params),
        (count_sql, "count_provider_taxonomy_code_0", count_params),
    ):
        assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in sql
        assert "AND EXISTS (" in sql
        assert f"provider_taxonomy.healthcare_provider_taxonomy_code IN (:{param_key})" in sql
        assert "AS provider_taxonomy_match ON TRUE" not in sql
        assert "c.taxonomy_array &&" not in sql
        assert params[param_key] == "207X00000X"
        assert (primary_predicate in sql) is (primary_only == "true")


@pytest.mark.asyncio
async def test_get_all_ordinary_city_state_classification_keeps_taxonomy_array_filter(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))

    await get_all(
        types.SimpleNamespace(
            args={
                "city": "Chicago",
                "state": "IL",
                "classification": "Orthopaedic Surgery",
                "include_total": "true",
                "limit": "20",
                "start": "0",
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(DISTINCT" in sql)
    assert "c.taxonomy_array && q.int_codes" in page_sql
    assert "c.taxonomy_array && q.int_codes" in count_sql
