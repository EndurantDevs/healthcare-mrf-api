# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Route nearby SQL through the all-address projection only when it can answer exactly."""

from dataclasses import replace

import pytest

from api.endpoint import npi
from api.provider_geo_search import (
    ProviderGeoSearch,
    current_provider_geo_search,
    nearby_search_fields,
    nearest_first_pages,
    provider_geo_search_sql,
    request_geo_search,
)
from api.provider_geo_sql import (
    NearbySqlQuery,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
    build_nearby_page_edge_sql,
)
from process import provider_geo_search

_PROJECTION = ProviderGeoSearch('"mrf".provider_geo_search_g7')


def _nearby(*, extra_clause="", ilike_clause="", primary_only=False, taxonomy=False):
    return NearbySqlQuery(
        taxonomy_conditions="classification = :classification",
        extra_clause=extra_clause,
        ilike_clause=ilike_clause,
        use_taxonomy_filter=taxonomy,
        primary_only=primary_only,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql=_PROJECTION.table_sql,
        search_provider_facts=True,
    )


def test_service_location_switch_matches_the_api_switch():
    assert provider_geo_search.GEO_SERVICE_LOCATIONS_ENV == npi.GEO_SERVICE_LOCATIONS_ENV


def test_projection_is_used_only_for_its_own_columns():
    assert provider_geo_search_sql(_PROJECTION, "AND a.state_name = :state", "") == _PROJECTION.table_sql
    assert provider_geo_search_sql(_PROJECTION, "AND a.npi <> :exclude_npi", "AND d.x ILIKE :q") == (
        _PROJECTION.table_sql
    )
    assert provider_geo_search_sql(_PROJECTION, "AND a.plans_network_array && (:plan_network_array)", "") is None
    zip_clause = "AND COALESCE(a.zip5, LEFT(COALESCE(a.postal_code, ''), 5)) = ANY(:z)"
    assert provider_geo_search_sql(_PROJECTION, zip_clause) == _PROJECTION.table_sql
    legacy = replace(_PROJECTION, layout=provider_geo_search.LEGACY_LAYOUT)
    assert provider_geo_search_sql(legacy, zip_clause) is None
    assert provider_geo_search_sql(legacy, "AND a.state_name = :state") == legacy.table_sql
    assert provider_geo_search_sql(None, "", "") is None


def test_projection_counts_rows_without_the_provider_join():
    sql = build_native_nearby_count_sql(_nearby())
    assert (
        "SELECT COUNT(*) FILTER (WHERE NOT a.shares_identity) "
        "+ COUNT(DISTINCT (a.npi, a.address_key)) FILTER (WHERE a.shares_identity) AS total_count"
    ) in sql
    assert 'FROM "mrf".provider_geo_search_g7 AS a' in sql
    assert "JOIN mrf.npi" not in sql


def test_provider_predicates_keep_the_join():
    sql = build_native_nearby_count_sql(_nearby(extra_clause="\n AND d.entity_type_code = :entity_type_code"))
    assert "JOIN mrf.npi AS d ON d.npi = a.npi" in sql
    assert "FILTER (WHERE a.shares_identity)" in sql


def test_projected_entity_type_filters_count_and_both_page_paths():
    filter_clause = "\n AND d.entity_type_code = :entity_type_code"
    nearby = replace(
        _nearby(extra_clause=filter_clause, taxonomy=True, primary_only=True), search_has_entity_type_code=True
    )
    statements = (
        build_native_nearby_count_sql(nearby),
        build_native_nearby_sql(nearby, use_search_page=True).split("hydrated_geo AS")[0],
        build_native_nearby_sql(nearby, cursor_clause="\n AND a.cursor_distance_meters > :cursor").split("page_geo AS")[
            0
        ],
    )
    for sql in statements:
        assert "a.entity_type_code = :entity_type_code" in sql
        assert "d.entity_type_code" not in sql and "JOIN mrf.npi AS d" not in sql
        assert "a.taxonomy_array &&" in sql and "a.primary_taxonomy_codes &&" in sql
    assert nearby.extra_clause == filter_clause
    named = replace(nearby, ilike_clause="\n AND d.provider_last_name ILIKE :q")
    named_count = build_native_nearby_count_sql(named)
    assert "WITH local_rows AS MATERIALIZED" in named_count
    assert "local_matched AS MATERIALIZED" in named_count and "a.npi IN (SELECT" not in named_count
    assert "d.provider_last_name ILIKE :q" in named_count and "JOIN mrf.npi AS d" not in named_count
    needs_live_provider = build_native_nearby_count_sql(replace(named, search_has_entity_type_code=False))
    assert "JOIN mrf.npi AS d" in needs_live_provider and "matched_npis" not in needs_live_provider


def test_primary_taxonomy_reads_the_projection_column_not_npi_taxonomy():
    nearby = _nearby(taxonomy=True, primary_only=True)
    count_sql = build_native_nearby_count_sql(nearby)
    page_sql = build_native_nearby_sql(nearby, use_search_page=True)
    for sql in (count_sql, page_sql.split("hydrated_geo AS")[0]):
        assert "a.primary_taxonomy_codes && ARRAY(SELECT CAST(code AS text) FROM mrf.nucc_taxonomy" in sql
        assert "provider_taxonomy" not in sql
    assert "SELECT a.npi AS npi_code" in page_sql


def test_cursor_pages_read_the_projection_without_the_provider_join():
    sql = build_native_nearby_sql(
        _nearby(), cursor_clause="\n AND a.cursor_distance_meters > :cursor", use_search_page=True
    )
    eligible = sql.split("page_geo AS")[0]
    assert 'FROM "mrf".provider_geo_search_g7 AS a' in eligible
    assert "SELECT DISTINCT ON (a.npi, a.address_key)" in eligible
    assert "JOIN mrf.npi" not in eligible


def test_live_address_reads_are_unchanged_without_a_projection():
    nearby = _nearby(taxonomy=True, primary_only=True)
    live = NearbySqlQuery(
        **{**{field: getattr(nearby, field) for field in nearby.__dataclass_fields__}, "search_table_sql": None}
    )
    sql = build_native_nearby_count_sql(live)
    assert "WITH nearby_npis AS MATERIALIZED" in sql and "COUNT(DISTINCT a.address_key)" in sql
    assert "EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = nearby_npis.npi)" in sql
    assert "provider_taxonomy.healthcare_provider_taxonomy_code" in sql
    assert "primary_taxonomy_codes" not in sql


def test_native_zip_page_keeps_exact_postal_fallback_with_zip_prefilter():
    address_table = "mrf.entity_address_unified"
    zip_filter = npi._address_zip5_filter("a", address_table, any_array=True)
    nearby = replace(_nearby(extra_clause=f"\n          AND {zip_filter}"), search_table_sql=None)
    prefilter = "AND (cardinality(:zip_codes) <> 1 OR a.zip5 = ANY (:zip_codes) OR a.zip5 IS NULL)"

    page = build_native_nearby_sql(nearby)
    assert f"AND {zip_filter}" in page
    assert prefilter in page
    assert prefilter not in build_native_nearby_count_sql(nearby)
    assert prefilter not in build_native_nearby_sql(nearby, cursor_clause="\n AND a.cursor_distance_meters > :cursor")
    scoped = replace(nearby, address_table_sql=f"(SELECT * FROM {address_table} WHERE FALSE)")
    assert prefilter not in build_native_nearby_sql(scoped)
    assert prefilter not in build_native_nearby_sql(replace(nearby, extra_clause=""))


def test_mail_only_zips_are_excluded_from_every_nearby_read():
    precision = npi._exact_geo_precision_clause("mrf.entity_address_unified")
    nearby = replace(_nearby(taxonomy=True), geo_precision_clause=precision)
    live = replace(nearby, search_table_sql=None)
    cursor_clause = "\n AND a.cursor_distance_meters > :cursor"
    zcta_filter = "a.zip5 IN (SELECT zcta.zcta5ce FROM tiger.zcta5 AS zcta)"
    sql_texts = (
        build_native_nearby_sql(nearby, use_search_page=True),
        build_native_nearby_sql(live),
        build_native_nearby_sql(live, cursor_clause=cursor_clause),
        build_native_nearby_count_sql(nearby),
        build_native_nearby_count_sql(live),
        build_nearby_page_edge_sql(live),
    )
    assert all(zcta_filter in sql for sql in sql_texts)
    assert npi._exact_geo_precision_clause("mrf.npi_address") == ""


def test_nearby_query_prefers_the_network_projection(monkeypatch):
    typed = replace(_PROJECTION, has_entity_type_code=True)
    assert nearby_search_fields("(network projection)", typed) == {"search_table_sql": "(network projection)"}
    assert nearby_search_fields(
        "(network projection)",
        typed,
        network_capabilities={"search_has_zip5_valid": True, "search_has_npi_exists": True},
    ) == {
        "search_table_sql": "(network projection)",
        "search_has_zip5_valid": True,
        "search_has_npi_exists": True,
    }
    assert nearby_search_fields(None, _PROJECTION, "AND a.zip5 = :z") == {
        "search_table_sql": _PROJECTION.table_sql,
        "search_provider_facts": True,
        "search_has_entity_type_code": False,
        "search_has_address_score": False,
        "search_has_npi_index": False,
        "search_has_zip5_valid": False,
        "search_has_office_key": False,
    }
    assert nearby_search_fields(None, _PROJECTION) == {
        "search_table_sql": _PROJECTION.table_sql,
        "search_provider_facts": True,
        "search_has_entity_type_code": False,
        "search_has_address_score": False,
        "search_has_npi_index": False,
        "search_has_zip5_valid": False,
        "search_has_office_key": False,
    }
    assert nearby_search_fields(None, typed, "AND a.entity_type_code = :type") == {
        "search_table_sql": typed.table_sql,
        "search_provider_facts": True,
        "search_has_entity_type_code": True,
        "search_has_address_score": False,
        "search_has_npi_index": False,
        "search_has_zip5_valid": False,
        "search_has_office_key": False,
    }
    assert nearby_search_fields(None, typed, "AND a.procedures_array && :codes") == {"search_table_sql": None}
    monkeypatch.setattr(npi, "scoped_geo_search_relation_sql", lambda *_args: None)
    nearby = npi._nearby_sql_query(
        "1=1",
        "",
        "",
        use_taxonomy_filter=False,
        address_table_sql="mrf.entity_address_unified",
        provider_search=_PROJECTION,
    )
    assert nearby.search_table_sql == _PROJECTION.table_sql and nearby.search_provider_facts is True


class _Rows:
    def __init__(self, *answers):
        self.answers = list(answers)
        self.statements = []

    async def all(self, statement, **parameters):
        self.statements.append((str(statement), parameters))
        return self.answers.pop(0)


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_lookup_serves_only_a_fresh_current_generation(caplog):
    missing = _Rows([(False,)])
    assert await current_provider_geo_search(missing, "mrf", include_service_locations=True) is None

    fresh = _Rows([(True,)], [("provider_geo_search_g3", provider_geo_search.LAYOUT, True, True)])
    assert await current_provider_geo_search(fresh, "mrf", include_service_locations=True) == ProviderGeoSearch(
        '"mrf".provider_geo_search_g3', has_entity_type_code=True
    )
    guard_sql, guard_parameters = fresh.statements[1]
    assert "entity_address_result_generation" in guard_sql and "npi_result_generation" in guard_sql
    assert guard_parameters == {
        "include_service_locations": True,
        "schema": "mrf",
        "layout": provider_geo_search.LAYOUT,
        "require_current_inputs": False,
        "legacy_layout": provider_geo_search.LEGACY_LAYOUT,
    }
    pin_sql, pin_parameters = fresh.statements[0]
    assert pin_sql.startswith("SELECT pg_try_advisory_xact_lock_shared(:retire_lock) AND")
    assert pin_parameters["retire_lock"] == provider_geo_search.RETIRE_LOCK_ID
    assert "s.layout BETWEEN :legacy_layout AND :layout" in guard_sql
    assert "has_table_privilege(" in guard_sql

    prior = _Rows([(True,)], [("provider_geo_search_g5", provider_geo_search.LAYOUT, True, False)])
    assert await current_provider_geo_search(prior, "mrf", include_service_locations=True) == ProviderGeoSearch(
        '"mrf".provider_geo_search_g5'
    )
    legacy = _Rows([(True,)], [("provider_geo_search_g2", provider_geo_search.LEGACY_LAYOUT, True, False)])
    assert await current_provider_geo_search(legacy, "mrf", include_service_locations=True) == ProviderGeoSearch(
        '"mrf".provider_geo_search_g2', provider_geo_search.LEGACY_LAYOUT
    )

    stale = _Rows([(True,)], [("provider_geo_search_g4", provider_geo_search.LAYOUT, False, True)])
    assert await current_provider_geo_search(stale, "mrf", include_service_locations=True) is None
    assert "provider_geo_search_g4 is not readable for the published inputs" in caplog.text

    unreadable = _Rows([(False,)])
    assert await current_provider_geo_search(unreadable, "mrf", include_service_locations=True) is None
    readable_sql, readable_parameters = unreadable.statements[0]
    assert readable_sql.count("has_table_privilege(to_regclass(") == 3
    assert readable_parameters["state"] == '"mrf"."provider_geo_search_state"'

    with pytest.raises(ValueError, match="provider_geo_search_table_invalid"):
        await current_provider_geo_search(
            _Rows([(True,)], [("other_table", provider_geo_search.LAYOUT, True, False)]),
            "mrf",
            include_service_locations=True,
        )


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_lookup_reports_member_indexes():
    row = ("provider_geo_search_g6", provider_geo_search.LAYOUT, True, True, True, True, True, True, True, False)
    lookup = _Rows([(True,)], [row])
    assert await current_provider_geo_search(
        lookup, "mrf", include_service_locations=True, require_current_inputs=True
    ) == ProviderGeoSearch(
        '"mrf".provider_geo_search_g6',
        has_entity_type_code=True,
        has_address_score=True,
        has_npi_index=True,
        has_zip5_valid=True,
        has_source_count=True,
        has_zip_index=True,
    )
    guard_sql, parameters = lookup.statements[1]
    assert "s.address_input = (" in guard_sql and "s.npi_input = (" in guard_sql
    assert "OR (NOT :require_current_inputs" in guard_sql and parameters["require_current_inputs"] is True
    assert "s.table_name || '_zip_npi'" in guard_sql and "s.table_name || '_state_npi'" in guard_sql
    assert "pricing_zip5" in guard_sql and "pricing_state" in guard_sql


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
@pytest.mark.parametrize("layout", [3, 4, 5, 6, 7, 8, 9, 10])
async def test_layout_gates_pricing_and_nearby_capabilities(layout):
    assert provider_geo_search.LAYOUT == 10
    assert provider_geo_search.LAYOUT_WITH_FACILITY_OWNERSHIP == 9
    assert provider_geo_search.LAYOUT_WITH_PRICING_INDEXES == 8
    assert provider_geo_search.LAYOUT_WITH_SOURCE_COUNT == 7
    row = ("provider_geo_search_g8", layout, True, True, True, True, True, True, True, True)
    lookup = _Rows([(True,)], [row])
    search = await current_provider_geo_search(lookup, "mrf", include_service_locations=True)
    assert search is not None
    assert search.has_entity_type_code == (layout >= 4)
    assert search.has_address_score == (layout >= 5)
    assert search.has_zip5_valid == (layout >= 6)
    assert search.has_source_count == (layout >= 7)
    assert search.has_zip_index == search.has_state_index == (layout >= 8)
    assert search.has_facility_ownership == (layout >= 9)
    assert search.has_public_origin == (layout >= 10)
    assert (provider_geo_search_sql(search, "a.zip5 = :zip") is not None) == (layout >= 4)


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_lookup_checks_running_rebuild():
    """A generation behind the published inputs stays servable only while the builder holds its lock."""
    lookup = _Rows([(True,)], [("provider_geo_search_g4", provider_geo_search.LAYOUT, True, True)])
    await current_provider_geo_search(lookup, "mrf", include_service_locations=True)
    guard_sql = lookup.statements[1][0]
    high_half, low_half = divmod(provider_geo_search.BUILD_LOCK_ID, 2**32)
    assert "FROM pg_catalog.pg_locks AS held" in guard_sql and "held.granted" in guard_sql
    assert f"CAST('{high_half}' AS oid)" in guard_sql and f"CAST('{low_half}' AS oid)" in guard_sql


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_refresh_after_publication_never_fails_the_import(monkeypatch, caplog):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    calls = []

    @asynccontextmanager
    async def acquire_driver(**options):
        calls.append(options)
        yield object()

    async def failing_rebuild(_connection, **_options):
        raise RuntimeError("disk full")

    import db.connection

    monkeypatch.setattr(db.connection, "db", SimpleNamespace(acquire_driver=acquire_driver))
    monkeypatch.setattr(provider_geo_search, "rebuild_provider_geo_search", failing_rebuild)
    await provider_geo_search.refresh_after_publication("npi", test_mode=True)
    assert calls == []
    await provider_geo_search.refresh_after_publication("npi")
    assert calls == [{"detached": True}]
    assert "rebuild after npi publication failed" in caplog.text


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_first_pages_turn_off_bitmap_scans_and_restore_the_setting():
    answers = _Rows([("on",)], [("off",)], [("on",)])
    async with nearest_first_pages(answers, _PROJECTION):
        answers.statements.append(("page", {}))
    assert [statement for statement, _ in answers.statements] == [
        "SELECT current_setting('enable_bitmapscan')",
        "SELECT set_config('enable_bitmapscan', 'off', true)",
        "page",
        "SELECT set_config('enable_bitmapscan', :previous, true)",
    ]
    assert answers.statements[-1][1] == {"previous": "on"}
    untouched = _Rows()
    async with nearest_first_pages(untouched, None):
        assert untouched.statements == []
    assert untouched.statements == []


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_first_pages_does_not_issue_restore_query_on_exception():
    class AbortedAfterTimeoutRows(_Rows):
        async def all(self, statement, **parameters):
            if len(self.statements) >= 2:
                raise AssertionError("must not execute restore query on an aborted transaction")
            return await super().all(statement, **parameters)

    answers = AbortedAfterTimeoutRows([("on",)], [("off",)])
    with pytest.raises(TimeoutError, match="statement timeout"):
        async with nearest_first_pages(answers, _PROJECTION):
            raise TimeoutError("statement timeout")
    assert [statement for statement, _ in answers.statements] == [
        "SELECT current_setting('enable_bitmapscan')",
        "SELECT set_config('enable_bitmapscan', 'off', true)",
    ]


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_projection_is_looked_up_only_for_unscoped_unified_reads(monkeypatch):
    from contextlib import asynccontextmanager

    import api.network_address_scope as network_scope

    opened_scopes = []

    @asynccontextmanager
    async def connection_scope():
        opened_scopes.append(True)
        yield _Rows(
            [(True,)],
            [
                (
                    "provider_geo_search_g2",
                    provider_geo_search.LAYOUT,
                    True,
                    False,
                    False,
                    False,
                    False,
                    False,
                    False,
                    False,
                    False,
                    True,
                )
            ],
        )

    @asynccontextmanager
    async def legacy_connection_scope():
        yield _Rows([(True,)], [("provider_geo_search_g2", provider_geo_search.LAYOUT, True, False)])

    lookup_by_name = {"schema": "mrf", "include_service_locations": True}
    assert await request_geo_search(connection_scope(), "mrf.npi_address", **lookup_by_name) is None
    monkeypatch.setattr(network_scope, "current_network_address_scope", lambda: object())
    assert await request_geo_search(connection_scope(), "mrf.entity_address_unified", **lookup_by_name) is None
    assert opened_scopes == []
    monkeypatch.setattr(network_scope, "current_network_address_scope", lambda: None)
    assert await request_geo_search(connection_scope(), "mrf.entity_address_unified", **lookup_by_name) == (
        ProviderGeoSearch('"mrf".provider_geo_search_g2', has_telehealth_only=True)
    )
    assert await request_geo_search(legacy_connection_scope(), "mrf.entity_address_unified", **lookup_by_name) is None


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_request_geo_search_allows_pre_modality_projection(monkeypatch):
    from contextlib import asynccontextmanager

    import api.network_address_scope as network_scope

    monkeypatch.setattr(network_scope, "current_network_address_scope", lambda: None)
    legacy_row = ("provider_geo_search_g111", provider_geo_search.LAYOUT, True, False)

    @asynccontextmanager
    async def scope_with_rows(rows_stub):
        yield rows_stub

    lookup_by_name = {"schema": "mrf", "include_service_locations": True}

    pre_modality_conn = _Rows([(True,)], [legacy_row], [(False,)])
    projection = await request_geo_search(
        scope_with_rows(pre_modality_conn), "mrf.entity_address_unified", **lookup_by_name
    )
    assert projection == ProviderGeoSearch('"mrf".provider_geo_search_g111', has_telehealth_only=False)
    modality_sql, modality_params = pre_modality_conn.statements[2]
    assert "entity_address_unified" in modality_sql
    assert "IS NULL" in modality_sql
    assert "is_telehealth_only" in modality_sql
    assert modality_params == {"schema": "mrf"}

    post_modality_conn = _Rows([(True,)], [legacy_row], [(True,)])
    assert (
        await request_geo_search(scope_with_rows(post_modality_conn), "mrf.entity_address_unified", **lookup_by_name)
        is None
    )

    empty_modality_conn = _Rows([(True,)], [legacy_row], [])
    assert (
        await request_geo_search(scope_with_rows(empty_modality_conn), "mrf.entity_address_unified", **lookup_by_name)
        is None
    )


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_request_geo_search_fails_closed_for_scoped_and_unknown_bases(monkeypatch):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    import api.network_address_scope as network_scope
    import api.provider_geo_search as api_geo_search

    @asynccontextmanager
    async def scope_with_conn(conn):
        yield conn

    legacy_projection = ProviderGeoSearch('"mrf".provider_geo_search_g111', layout=10, has_telehealth_only=False)
    monkeypatch.setattr(api_geo_search, "current_provider_geo_search", AsyncMock(return_value=legacy_projection))
    monkeypatch.setattr(network_scope, "current_network_address_scope", lambda: None)

    lookup_by_name = {"schema": "mrf", "include_service_locations": True}
    assert await request_geo_search(scope_with_conn(object()), "mrf.entity_address_unified", **lookup_by_name) is None

    class FailingConn:
        async def all(self, _statement, **_parameters):
            raise RuntimeError("catalog query failed")

    assert (
        await request_geo_search(scope_with_conn(FailingConn()), "mrf.entity_address_unified", **lookup_by_name) is None
    )
    assert (
        await request_geo_search(
            scope_with_conn(_Rows([(False,)])),
            "mrf.entity_address_unified",
            schema="",
            include_service_locations=True,
        )
        is None
    )

    po_scope = SimpleNamespace(has_provider_only=True, uses_live_base=True)
    scope_with_telehealth = SimpleNamespace(
        provider_only=po_scope,
        manifest=SimpleNamespace(compact_layout=None, address_columns=("npi", "is_telehealth_only")),
    )
    monkeypatch.setattr(network_scope, "current_network_address_scope", lambda: scope_with_telehealth)
    unused_conn = _Rows([(False,)])
    assert (
        await request_geo_search(scope_with_conn(unused_conn), "mrf.entity_address_unified", **lookup_by_name) is None
    )
    assert unused_conn.statements == []

    scope_without_telehealth = SimpleNamespace(
        provider_only=po_scope,
        manifest=SimpleNamespace(compact_layout=None, address_columns=("npi", "address_key")),
    )
    monkeypatch.setattr(network_scope, "current_network_address_scope", lambda: scope_without_telehealth)
    pre_po_conn = _Rows([(False,)])
    assert (
        await request_geo_search(scope_with_conn(pre_po_conn), "mrf.entity_address_unified", **lookup_by_name)
        is legacy_projection
    )


def test_bounded_continuation_reads_only_the_disc_up_to_the_batch_edge():
    nearby = _nearby()
    cursor = "\n AND a.cursor_distance_meters > :cursor"
    page = build_native_nearby_sql(nearby, cursor_clause=cursor)
    bounded = build_native_nearby_sql(nearby, cursor_clause=cursor, cursor_bounded=True)
    radius = ":radius * 1609.34"
    edge = "CAST(:page_edge_meters AS double precision)"

    # The disc is wider than the edge because <-> is spherical and ST_DWithin spheroidal; the page stops at the edge.
    assert bounded == page.replace(f", {radius})", f", LEAST({radius}, {edge} * 1.01))", 1).replace(
        cursor, f"{cursor}\n       AND a.cursor_distance_meters <= {edge}", 1
    )
    assert ":page_edge_meters" not in page

    probe = build_nearby_page_edge_sql(nearby)
    eligible = page.split("page_geo AS")[0]
    filters = eligible[eligible.index("AND a.lat IS NOT NULL") : eligible.index("ORDER BY")].strip()
    assert filters in probe and f"{radius} * :page_edge_share)" in probe
    assert "a.npi, a.address_key) > (" in probe and ":cursor_distance_meters" in probe
    assert probe.rstrip().endswith("OFFSET :limit - 1 LIMIT 1") and "DISTINCT" not in probe


def test_projected_plan_scope_uses_full_join_count_and_hashed_page_probe():
    from api.provider_geo_sql import nearby_extra_clauses

    member_sql = "SELECT npi FROM mrf.fixture_plan_members WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    proc_exists = (
        "EXISTS (SELECT 1 FROM mrf.pricing_provider_procedure AS pp "
        "WHERE pp.npi = a.npi AND pp.procedure_code = :procedure_code_0)"
    )
    source_exists = (
        "EXISTS (SELECT 1 FROM mrf.entity_address_unified source_address "
        "WHERE source_address.location_key = a.location_key AND source_address.source_count >= 2)"
    )
    extra_no_loc, _ = nearby_extra_clauses(["a.state_name = :state", proc_exists], member_sql, 2)
    nearby_no_loc = replace(_nearby(extra_clause=extra_no_loc), plan_member_sql=member_sql)
    count_no_loc_sql = build_native_nearby_count_sql(nearby_no_loc)
    assert "WITH plan_members AS MATERIALIZED (" in count_no_loc_sql
    assert "FULL JOIN plan_members" in count_no_loc_sql and "OFFSET 0" in count_no_loc_sql
    assert "local_a.location_key" not in count_no_loc_sql

    extra_clause, _ = nearby_extra_clauses([source_exists, "a.state_name = :state", proc_exists], member_sql, 2)
    nearby = replace(_nearby(extra_clause=extra_clause), plan_member_sql=member_sql)

    count_sql = build_native_nearby_count_sql(nearby)
    assert "WITH plan_members AS MATERIALIZED (" not in count_sql and "OFFSET 0" not in count_sql
    assert f"SELECT DISTINCT npi FROM ({member_sql}) AS _plan_scope WHERE npi IS NOT NULL" in count_sql
    assert f"WHERE EXISTS (SELECT 1 FROM ({member_sql}) AS _plan_probe WHERE _plan_probe.npi IS NOT NULL)" in count_sql
    assert ") AS plan_members" in count_sql
    # Scalar local filters stay on local_a; NPI and location_key EXISTS evaluate in parallel after the FULL JOIN.
    assert "local_a.location_key" in count_sql
    assert count_sql.index("a.state_name = :state") < count_sql.index("FULL JOIN (")
    assert count_sql.index(") AS plan_members") < count_sql.index(source_exists)
    assert count_sql.index(") AS plan_members") < count_sql.index(proc_exists)

    page_sql = build_native_nearby_sql(nearby, use_search_page=True)
    page_cte = page_sql.split("hydrated_geo AS")[0]
    assert "WITH plan_members AS MATERIALIZED (" in page_cte
    assert "(a.npi IN (SELECT npi FROM plan_members)) IS TRUE" in page_cte
    assert page_cte.index("(a.npi IN (SELECT npi FROM plan_members)) IS TRUE") < page_cte.index(source_exists)
    assert page_cte.index("(a.npi IN (SELECT npi FROM plan_members)) IS TRUE") < page_cte.index(proc_exists)

    edge_sql = build_nearby_page_edge_sql(nearby)
    assert edge_sql.startswith("WITH plan_members AS MATERIALIZED (")
    assert "(a.npi IN (SELECT npi FROM plan_members)) IS TRUE" in edge_sql

    cursor = "\n AND a.cursor_distance_meters > :cursor"
    cursor_full = build_native_nearby_sql(nearby, cursor_clause=cursor)
    assert "FULL JOIN plan_members" in cursor_full and "OFFSET 0" in cursor_full
    cursor_bounded = build_native_nearby_sql(nearby, cursor_clause=cursor, cursor_bounded=True)
    assert "FULL JOIN plan_members" not in cursor_bounded
    assert "(a.npi IN (SELECT npi FROM plan_members)) IS TRUE" in cursor_bounded


def test_ptg2_plan_scope_uses_direct_exists():
    from api.provider_geo_sql import nearby_extra_clauses

    single_member_sql = "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    union_member_sql = (
        "SELECT npi FROM mrf.ptg2_v3_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0) "
        "UNION ALL SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_1)"
    )
    source_exists = "EXISTS (SELECT 1 FROM mrf.npi_source AS ns WHERE ns.npi = a.npi)"
    expected_single = (
        "EXISTS (SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
        " AND npi = a.npi)"
    )
    expected_union = (
        "(EXISTS (SELECT npi FROM mrf.ptg2_v3_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
        " AND npi = a.npi) OR EXISTS (SELECT npi FROM mrf.ptg2_v4_npi_scope"
        " WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_1) AND npi = a.npi))"
    )

    for member_sql, expected in ((single_member_sql, expected_single), (union_member_sql, expected_union)):
        extra_clause, _ = nearby_extra_clauses([source_exists, "a.address_score >= 45"], member_sql, 1)
        nearby = replace(_nearby(extra_clause=extra_clause), plan_member_sql=member_sql)

        page_cte = build_native_nearby_sql(nearby, use_search_page=True).split("hydrated_geo AS")[0]
        assert "plan_members AS MATERIALIZED" not in page_cte
        assert expected in page_cte
        assert page_cte.index(expected) < page_cte.index(source_exists)

        edge_sql = build_nearby_page_edge_sql(nearby)
        assert "plan_members AS MATERIALIZED" not in edge_sql
        assert expected in edge_sql

        cursor_bounded = build_native_nearby_sql(
            nearby, cursor_clause="\n AND a.cursor_distance_meters > :cursor", cursor_bounded=True
        )
        assert "plan_members AS MATERIALIZED" not in cursor_bounded
        assert expected in cursor_bounded

        # Name search still materializes matched_npis rather than probing per address row.
        ilike_nearby = replace(nearby, ilike_clause="\n AND LOWER(COALESCE(d.provider_last_name, '')) LIKE :q")
        ilike_page = build_native_nearby_sql(ilike_nearby, use_search_page=True).split("hydrated_geo AS")[0]
        assert "WITH matched_npis AS MATERIALIZED (" in ilike_page


def test_projected_name_search_materializes_matched_npis_for_page_and_plan_count():
    from api.provider_geo_sql import nearby_extra_clauses

    member_sql = "SELECT npi FROM mrf.fixture_plan_members WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    ilike = "\n AND LOWER(COALESCE(d.provider_last_name, '')) LIKE :q"
    extra_clause, _ = nearby_extra_clauses(["a.address_score >= 45"], member_sql, 0)
    plan_named = replace(_nearby(extra_clause=extra_clause, ilike_clause=ilike), plan_member_sql=member_sql)

    for sql in (
        build_native_nearby_count_sql(plan_named),
        build_native_nearby_sql(plan_named, use_search_page=True).split("hydrated_geo AS")[0],
    ):
        assert "WITH matched_npis AS MATERIALIZED (" in sql
        assert f"FROM ({member_sql}) AS _plan_scope" in sql
        assert "JOIN mrf.npi AS d ON d.npi = _plan_scope.npi" in sql
        assert "WHERE EXISTS (SELECT 1 FROM matched_npis)" in sql
        assert "FULL JOIN matched_npis" in sql and "OFFSET 0" in sql

    unscoped_named = _nearby(ilike_clause=ilike)
    unscoped_page = build_native_nearby_sql(unscoped_named, use_search_page=True).split("hydrated_geo AS")[0]
    assert "WITH local_rows AS MATERIALIZED (" in unscoped_page
    assert "local_matched AS MATERIALIZED (" in unscoped_page
    assert "OFFSET 0" in unscoped_page and "FULL JOIN matched_npis" not in unscoped_page


def test_few_matched_names_use_npi_lookups():
    ilike = "\n AND LOWER(COALESCE(d.provider_last_name, '')) LIKE :q"
    named = replace(
        _nearby(extra_clause="\n AND a.confidence_score >= 45", ilike_clause=ilike),
        search_has_address_score=True,
        search_has_npi_index=True,
    )
    looked_up = "WHERE a.npi = named.npi"

    for sql in (
        build_native_nearby_count_sql(named),
        build_native_nearby_sql(named, use_search_page=True),
        build_native_nearby_sql(named, cursor_clause="\n AND a.cursor_distance_meters > :cursor"),
    ):
        assert looked_up in sql and "AND a.address_score >= 45\n" in sql
        assert "LIMIT CAST(FLOOR(LEAST(GREATEST(:radius * 2000.0, 0.0), 5000.0)) AS integer) + 1" in sql
        assert "(SELECT COUNT(*) FROM matched_npis) > LEAST(:radius * 2000.0, 5000.0)" in sql
        assert "(SELECT COUNT(*) FROM matched_npis) <= LEAST(:radius * 2000.0, 5000.0)" in sql
        assert "FULL JOIN matched_npis" not in sql
    tax_named = replace(named, use_taxonomy_filter=True)
    tax_sql = build_native_nearby_count_sql(tax_named)
    assert looked_up in tax_sql
    assert "LIMIT CAST(FLOOR(LEAST(GREATEST(:radius * 2000.0, 0.0), 2000.0)) AS integer) + 1" in tax_sql
    for other in (
        replace(named, search_has_npi_index=False),
        replace(named, name_has_trigram=False),
        replace(named, extra_clause="\n AND a.confidence_score >= 44"),
        replace(named, extra_clause=""),
        replace(named, ilike_clause=""),
    ):
        assert looked_up not in build_native_nearby_count_sql(other)


def _install_claims_projection_fakes(
    monkeypatch,
    *,
    has_arrays: bool,
    has_tables: bool = True,
    page_rows=(),
    probe_rows=(),
):
    """Stub nearby dependencies to verify claims-code projection eligibility and fallback."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    recorded_statements: list[str] = []
    bitmap_flags: list[bool] = []

    class _Conn:
        async def all(self, statement, **_params):
            sql = str(statement)
            recorded_statements.append(sql)
            if "LIMIT :_name_probe_limit" in sql:
                return list(probe_rows)
            return [(0,)] if "AS total_count" in sql else list(page_rows)

    @asynccontextmanager
    async def _acquire():
        yield _Conn()

    @asynccontextmanager
    async def _track_nearest(_conn, enabled):
        bitmap_flags.append(bool(enabled))
        yield

    @asynccontextmanager
    async def _snapshot(_db, _schema):
        yield None

    monkeypatch.setattr(npi, "db", SimpleNamespace(acquire=_acquire, has_reader_session=lambda: False))
    monkeypatch.setattr(npi, "provider_geo_read_snapshot", _snapshot)
    monkeypatch.setattr(npi, "nearest_first_pages", _track_nearest)
    monkeypatch.setattr(npi, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    monkeypatch.setattr(npi, "_plan_release_npi_scope", AsyncMock(return_value=(None, {})))
    monkeypatch.setattr(npi, "_resolve_filter_year", AsyncMock(return_value=(2024, "default")))
    monkeypatch.setattr(npi, "_resolve_internal_filter_codes", AsyncMock(return_value=([1001], None)))
    capabilities_by_name = {
        "npi_procedures_array_available": has_arrays,
        "npi_medications_array_available": has_arrays,
        "pricing_provider_procedure_available": has_tables,
        "pricing_provider_prescription_available": has_tables,
    }
    monkeypatch.setattr(npi, "_resolve_npi_filter_capabilities", AsyncMock(return_value=capabilities_by_name))
    projection = ProviderGeoSearch(
        '"mrf".provider_geo_search_g7',
        has_entity_type_code=True,
        has_address_score=True,
        has_telehealth_only=True,
    )
    monkeypatch.setattr(npi, "request_geo_search", AsyncMock(return_value=projection))
    return recorded_statements, bitmap_flags


async def _run_empty_claims_page_and_count(
    query_args: dict[str, str], recorded_sql: list[str], page_queries: int
) -> None:
    import json
    from types import SimpleNamespace

    reply = await npi.get_near_npi(SimpleNamespace(args=query_args, app=SimpleNamespace()))
    body = json.loads(reply.body)
    assert body["items"] == [] and body["total_count"] == 0 and len(recorded_sql) == page_queries
    await npi.get_near_npi(SimpleNamespace(args={**query_args, "count_only": "1"}, app=SimpleNamespace()))
    assert len(recorded_sql) == page_queries + 1


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_near_claims_filters_projection_and_array_fallback(monkeypatch):
    """Keep claims geo on provider_geo_search with pricing tables; fall back only when tables are absent."""
    query_args_by_name = {
        "lat": "41.8",
        "long": "-87.6",
        "radius": "10",
        "procedure_codes": "99213",
        "medication_codes": "1001",
        "q": "dental",
        "include_total": "1",
        "limit": "10",
    }
    table_only_sql, table_only_bitmap = _install_claims_projection_fakes(monkeypatch, has_arrays=False, has_tables=True)
    await _run_empty_claims_page_and_count(query_args_by_name, table_only_sql, 1)
    assert table_only_bitmap == [False]
    for sql in table_only_sql:
        assert '"mrf".provider_geo_search_g7' in sql and "claims_members AS MATERIALIZED (" in sql
        assert "a.procedures_array" not in sql and "a.medications_array" not in sql
        assert "pp.procedure_code = :procedure_code_0 AND pp.year = :filter_year" in sql
        assert "pr.rx_code = CAST(CAST(:medication_code_0 AS integer) AS text) AND pr.year = :filter_year" in sql

    with_arrays_sql, with_arrays_bitmap = _install_claims_projection_fakes(
        monkeypatch, has_arrays=True, has_tables=True
    )
    await _run_empty_claims_page_and_count(query_args_by_name, with_arrays_sql, 1)
    assert with_arrays_bitmap == [False]
    for sql in with_arrays_sql:
        assert '"mrf".provider_geo_search_g7' in sql and "claims_members AS MATERIALIZED (" in sql
        assert "_claims_in_filter_year" in sql and "claims_address.location_key = a.location_key" in sql
        assert "claims_address.procedures_array @> ARRAY[:procedure_code_0]::INTEGER[]" in sql
        assert "claims_address.medications_array @> ARRAY[:medication_code_0]::INTEGER[]" in sql

    arrays_only_sql, _ = _install_claims_projection_fakes(
        monkeypatch, has_arrays=True, has_tables=False, probe_rows=[(1234567890,)]
    )
    await _run_empty_claims_page_and_count(query_args_by_name, arrays_only_sql, 2)
    assert "LIMIT :_name_probe_limit" in arrays_only_sql[0]
    for sql in arrays_only_sql[1:]:
        assert '"mrf".provider_geo_search_g7' not in sql
        assert "a.procedures_array @> ARRAY[:procedure_code_0]::INTEGER[]" in sql
        assert "a.medications_array @> ARRAY[:medication_code_0]::INTEGER[]" in sql
    assert "UNNEST(CAST(:_probe_matched_npis AS bigint[]))" in arrays_only_sql[1]
    assert "OFFSET 0" in arrays_only_sql[1]


@pytest.mark.asyncio
async def test_name_page_carries_its_total(monkeypatch):
    """Match the name once: no separate count statement when the page already counted its rows."""
    import json
    from types import SimpleNamespace

    row_by_name = {"npi_code": 8, "address_key": "key-8", "cursor_distance_meters": 1.0, "_geo_total": 3}
    page_rows = [SimpleNamespace(_mapping=row_by_name)]
    statements, _ = _install_claims_projection_fakes(monkeypatch, has_arrays=False, page_rows=page_rows)
    query_args_by_name = {"lat": "41.8", "long": "-87.6", "q": "dental", "include_total": "1", "limit": "10"}
    reply = await npi.get_near_npi(SimpleNamespace(args=query_args_by_name, app=SimpleNamespace()))
    body = json.loads(reply.body)
    assert body["total_count"] == 3 and [item["npi"] for item in body["items"]] == [8]
    assert not [sql for sql in statements if "AS total_count" in sql]


def test_zip5_valid_and_resolved_taxonomy_arrays_rewrite_projected_sql():
    precision = npi._exact_geo_precision_clause("mrf.entity_address_unified")
    nearby = replace(
        _nearby(
            extra_clause="\n AND d.entity_type_code = :entity_type_code",
            taxonomy=True,
            primary_only=True,
        ),
        geo_precision_clause=precision,
        search_has_entity_type_code=True,
        search_has_zip5_valid=True,
        use_resolved_taxonomy_arrays=True,
    )
    for sql in (
        build_native_nearby_count_sql(nearby),
        build_native_nearby_sql(nearby, use_search_page=True).split("hydrated_geo AS")[0],
        build_native_nearby_sql(nearby, cursor_clause="\n AND a.cursor_distance_meters > :cursor").split("page_geo AS")[
            0
        ],
    ):
        assert "AND a.zip5_valid" in sql
        assert "tiger.zcta5" not in sql
        assert "CAST(:_resolved_taxonomy_int_codes AS integer[])" in sql
        assert "CAST(:_resolved_taxonomy_codes AS text[])" in sql
        assert "FROM mrf.nucc_taxonomy" not in sql


def test_network_v3_provider_facts_skip_live_npi_and_taxonomy_probes():
    precision = npi._exact_geo_precision_clause("mrf.entity_address_unified")
    nearby = NearbySqlQuery(
        taxonomy_conditions="code = ANY(:codes)",
        extra_clause="\n AND d.entity_type_code = :entity_type_code",
        ilike_clause="",
        use_taxonomy_filter=True,
        primary_only=True,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=precision,
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql='(SELECT * FROM ONLY "cand"."network_geo_search" WHERE canonical_network_ids && CAST(:_canonical_network_ids AS INTEGER[]))',
        search_provider_facts=False,
        search_has_entity_type_code=True,
        search_has_primary_taxonomy_array=True,
        search_has_npi_exists=True,
        search_has_zip5_valid=True,
        use_resolved_taxonomy_arrays=True,
    )
    count_sql = build_native_nearby_count_sql(nearby)
    page_sql = build_native_nearby_sql(nearby, use_search_page=True).split("hydrated_geo AS")[0]
    cursor_sql = build_native_nearby_sql(nearby, cursor_clause="\n AND a.cursor_distance_meters > :cursor").split(
        "page_geo AS"
    )[0]
    assert "COUNT(DISTINCT (a.npi, a.address_key)) AS total_count" in count_sql
    for sql in (count_sql, page_sql, cursor_sql):
        assert "AND a.npi_exists" in sql
        assert "AND a.zip5_valid" in sql
        assert "a.entity_type_code = :entity_type_code" in sql
        assert "a.taxonomy_array && CAST(:_resolved_taxonomy_int_codes AS integer[])" in sql
        assert "a.primary_taxonomy_array && CAST(:_resolved_taxonomy_int_codes AS integer[])" in sql
        assert "mrf.npi_taxonomy" not in sql
        assert "JOIN mrf.npi" not in sql
        assert "EXISTS (SELECT 1 FROM mrf.npi" not in sql
        assert "tiger.zcta5" not in sql


def _paginate_sample_records():
    from types import SimpleNamespace

    return [
        SimpleNamespace(
            _mapping={
                "npi_code": 1000000001,
                "address_key": "00000000-0000-0000-0000-000000000001",
                "cursor_distance_meters": 100.0,
                "distance": 0.06,
            }
        ),
        SimpleNamespace(
            _mapping={
                "npi_code": 1000000002,
                "address_key": "00000000-0000-0000-0000-000000000002",
                "cursor_distance_meters": 200.0,
                "distance": 0.12,
            }
        ),
    ]


def _install_paginate_geo_stub(monkeypatch):
    """Stub DB and projection lookup for paginate=1 / include_total=0 endpoint tests."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    statements: list[tuple[str, dict]] = []
    sample_records = _paginate_sample_records()

    class _Conn:
        async def all(self, statement, **params):
            sql = str(statement)
            if "current_setting(" in sql or "set_config(" in sql:
                return [("on",)]
            statements.append((sql, dict(params)))
            if "AS total_count" in sql:
                return [(2,)]
            if "page_edge_meters" in sql:
                return []
            if params.get("cursor_npi") == 1000000001:
                return [sample_records[1]]
            if params.get("cursor_npi") == 1000000002:
                return []
            return sample_records

    @asynccontextmanager
    async def _acquire():
        yield _Conn()

    @asynccontextmanager
    async def _noop(*_args, **_kwargs):
        yield None

    monkeypatch.setattr(npi, "db", SimpleNamespace(acquire=_acquire, has_reader_session=lambda: False))
    monkeypatch.setattr(npi, "provider_geo_read_snapshot", _noop)
    monkeypatch.setattr(npi, "nearest_first_pages", _noop)
    monkeypatch.setattr(npi, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    monkeypatch.setattr(npi, "_plan_release_npi_scope", AsyncMock(return_value=(None, {})))
    monkeypatch.setattr(
        npi,
        "request_geo_search",
        AsyncMock(
            return_value=ProviderGeoSearch(
                '"mrf".provider_geo_search_g7',
                has_zip5_valid=True,
                has_telehealth_only=True,
            )
        ),
    )
    return statements


@pytest.mark.asyncio
async def test_paginate_without_total_skips_count_and_preserves_later_totals(monkeypatch):
    """paginate=1 with include_total=0 skips COUNT and keeps total-free cursors uncontaminated."""
    import json
    from types import SimpleNamespace

    from api.provider_geo_cursor import carried_cursor_total

    statements = _install_paginate_geo_stub(monkeypatch)
    page1_reply = await npi.get_near_npi(
        SimpleNamespace(
            args={"lat": "41.8", "long": "-87.6", "limit": "1", "include_total": "0", "paginate": "1"},
            app=SimpleNamespace(),
        )
    )
    page1 = json.loads(page1_reply.body)
    assert page1["total_count"] is None
    assert page1["has_more"] is True
    assert page1["next_cursor"]
    assert [provider["npi"] for provider in page1["items"]] == [1000000001]
    assert not any("AS total_count" in sql for sql, _ in statements)
    assert carried_cursor_total(page1["next_cursor"], ({}, {})) is None
    assert statements[0][1]["limit"] == 6

    statements.clear()
    page2_reply = await npi.get_near_npi(
        SimpleNamespace(
            args={
                "lat": "41.8",
                "long": "-87.6",
                "limit": "1",
                "include_total": "1",
                "cursor": page1["next_cursor"],
            },
            app=SimpleNamespace(),
        )
    )
    page2 = json.loads(page2_reply.body)
    assert page2["total_count"] == 2
    assert page2["has_more"] is False
    assert page2["next_cursor"] is None
    assert [provider["npi"] for provider in page2["items"]] == [1000000002]
    assert any("AS total_count" in sql for sql, _ in statements)


def test_source_count_capability_gates_inline_provider_geo_predicate():
    from api.provider_geo_search import nearby_source_filter_sql

    with_source = ProviderGeoSearch('"mrf".provider_geo_search_g8', has_source_count=True)
    without_source = ProviderGeoSearch(
        '"mrf".provider_geo_search_g7',
        layout=provider_geo_search.LAYOUT_WITH_ZIP_VALID,
        has_zip5_valid=True,
    )
    assert provider_geo_search_sql(with_source, "AND a.source_count >= 2") == with_source.table_sql
    assert provider_geo_search_sql(without_source, "AND a.source_count >= 2") is None
    assert (
        nearby_source_filter_sql(2, "mrf.entity_address_unified", is_unified_geo=True, use_inline_column=True)
        == "a.source_count >= 2"
    )
    fallback_sql = nearby_source_filter_sql(
        2, "mrf.entity_address_unified", is_unified_geo=True, use_inline_column=False
    )
    assert "source_address.location_key = a.location_key" in fallback_sql
    assert "source_address.source_count >= 2" in fallback_sql
    assert nearby_source_filter_sql(2, "mrf.npi_address", is_unified_geo=False, use_inline_column=True) == "FALSE"


@pytest.mark.asyncio
async def test_collect_nearby_page_rows_continues_when_hydration_drops_projected_candidates():
    """Hydration filtering fewer rows than batch_limit must not terminate projected pagination early."""
    from types import SimpleNamespace

    from api.provider_geo_search import collect_nearby_page_rows

    def _make_record(npi_val: int, addr_key: str, dist: float):
        return SimpleNamespace(
            _mapping={
                "npi_code": npi_val,
                "address_key": addr_key,
                "cursor_distance_meters": dist,
            }
        )

    queued_batches = [
        [_make_record(1000000001, "00000000-0000-0000-0000-000000000001", 10.0)],
        [_make_record(1000000002, "00000000-0000-0000-0000-000000000002", 20.0)],
    ]
    observed_calls = []

    async def _fetch(_conn, _query, cursor_clause, params_by_name, _opts, **_kw):
        observed_calls.append((cursor_clause, params_by_name["limit"]))
        return queued_batches.pop(0) if queued_batches else []

    page_records = await collect_nearby_page_rows(
        connection=object(),
        nearby_query=SimpleNamespace(search_table_sql='"mrf".provider_geo_search_g8'),
        query_parameters_by_name={},
        initial_cursor=None,
        target_identities=2,
        options_by_name={"use_search_page": True},
        cursor_filter_fn=lambda cur: ("", {}) if cur is None else ("AND cursor", {"cur": cur}),
        fetch_batch_fn=_fetch,
    )
    assert [provider_record._mapping["npi_code"] for provider_record in page_records] == [1000000001, 1000000002]
    assert len(observed_calls) == 2 and observed_calls[0][1] == 6 and observed_calls[1][1] >= 5


def test_canonical_cursor_extra_clause_matches_inline_and_exists_source_filters():
    """Custom-import cursor fingerprints stay identical across inline and EXISTS source-count filters."""
    from api.provider_geo_search import canonical_cursor_extra_clause
    from api.provider_geo_sql import nearby_extra_clauses

    inline_extra, _ = nearby_extra_clauses(["a.source_count >= 2", "a.state_name = :state"], None, 2)
    legacy_filter = (
        "EXISTS (SELECT 1 FROM mrf.entity_address_unified source_address "
        "WHERE source_address.location_key = a.location_key AND source_address.source_count >= 2)"
    )
    legacy_extra, _ = nearby_extra_clauses([legacy_filter, "a.state_name = :state"], None, 2)
    assert (
        canonical_cursor_extra_clause(inline_extra, 2, "mrf.entity_address_unified", is_unified_geo=True)
        == canonical_cursor_extra_clause(legacy_extra, 2, "mrf.entity_address_unified", is_unified_geo=True)
        == legacy_extra
    )
    other_extra, _ = nearby_extra_clauses(["a.source_count >= 3", "a.state_name = :state"], None, 2)
    assert (
        canonical_cursor_extra_clause(other_extra, 3, "mrf.entity_address_unified", is_unified_geo=True) != legacy_extra
    )


def test_nearby_name_query_validation():
    """Require at least one 2+ alphanumeric term, tokenize safely, and word-start single chars."""
    import sanic

    for bad_query in ("", "   ", "D", "D a", "---", "%%%", "a_b"):
        with pytest.raises(sanic.exceptions.InvalidUsage):
            npi._nearby_name_filter_clause("d", bad_query)

    short_clause, short_params, short_trgm = npi._nearby_name_filter_clause("d", "St ")
    assert short_params == {"q_l": "st%", "q_f": "st%", "q_o": ["st%", "% st%"]} and short_trgm is False
    assert "LIKE :q_l)" in short_clause

    multi_clause, multi_params, multi_trgm = npi._nearby_name_filter_clause("d", "David %a_")
    assert multi_params["q_f0"] == "david%" and multi_params["q_l0"] == "a" and multi_trgm is True
    assert "LIKE :q_f0)" in multi_clause and "LEFT(" in multi_clause and "= :q_l0)" in multi_clause

    list_clause, list_params = npi._names_like_filter_clause("d", ["David a"])
    assert list_params == {"name_like_0_0": "%david%", "name_like_0_1": "% a%"}
    assert "(' ' || LOWER(COALESCE(d.provider_first_name, '')) LIKE :name_like_0_1)" in list_clause


def test_unscoped_name_lookup_projection():
    """Project only npi_def45 covering columns and preserve covered zip5_valid on NPI lookups."""
    precision = npi._exact_geo_precision_clause("mrf.entity_address_unified")
    ilike = "\n AND " + npi._name_like_clause("d", "q")
    named = replace(
        _nearby(extra_clause="\n AND a.confidence_score >= 45", ilike_clause=ilike),
        geo_precision_clause=precision,
        search_has_address_score=True,
        search_has_npi_index=True,
        search_has_zip5_valid=True,
    )
    page_sql = build_native_nearby_sql(named, use_search_page=True).split("hydrated_geo AS")[0]
    lookup_part = page_sql.split("CROSS JOIN LATERAL (")[1].split("UNION ALL")[0]
    assert "SELECT *" not in lookup_part
    assert "a.zip5_valid" in lookup_part and "zcta5" not in lookup_part
    assert "a.zip5_valid" in page_sql.split("local_rows AS MATERIALIZED")[1].split("local_matched")[0]


@pytest.mark.asyncio
async def test_uncounted_unscoped_name_page_routing(monkeypatch):
    """Route include_total=false unscoped name queries across KNN, empty, selective, and broad paths."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from api import provider_geo_scope_sql, provider_geo_sql

    monkeypatch.setattr(provider_geo_scope_sql, "_NPI_LOOKUPS_PER_MILE", 0.2)
    base_named = replace(
        _nearby(
            extra_clause="\n AND a.confidence_score >= 45", ilike_clause="\n AND " + npi._name_like_clause("d", "q")
        ),
        search_has_address_score=True,
        search_has_npi_index=True,
        include_total=False,
    )
    params_by_name = {"in_long": -87.6, "in_lat": 41.8, "radius": 10.0, "q": "%urgent%", "limit": 6}

    async def _run(nearby_obj, probe_rows):
        executed_queries: list[tuple[str, dict]] = []
        knn_toggles: list[bool] = []

        class _FakeConn:
            async def all(self, statement, **kwargs):
                sql = str(statement)
                executed_queries.append((sql, kwargs))
                return probe_rows if "LIMIT :_name_probe_limit" in sql else [SimpleNamespace(_mapping={"npi_code": 8})]

        @asynccontextmanager
        async def _fake_nearest(_conn, enabled):
            knn_toggles.append(bool(enabled))
            yield

        monkeypatch.setattr(provider_geo_sql, "nearest_first_pages", _fake_nearest)
        fetched = await provider_geo_sql.fetch_nearby_batch(
            _FakeConn(), nearby_obj, "", params_by_name, {"use_search_page": True}, is_requested_continuation=False
        )
        return fetched, executed_queries, knn_toggles

    short_fetched, short_sql, short_knn = await _run(replace(base_named, name_has_trigram=False), [])
    assert len(short_fetched) == 1 and len(short_sql) == 1 and short_knn == [True]
    assert "EXISTS (" in short_sql[0][0] and "_geo_total" not in short_sql[0][0]

    empty_fetched, empty_sql, empty_knn = await _run(base_named, [])
    assert empty_fetched == [] and len(empty_sql) == 1 and empty_knn == [] and empty_sql[0][1]["_name_probe_limit"] == 3

    sel_fetched, sel_sql, sel_knn = await _run(base_named, [(101,), (102,)])
    assert len(sel_fetched) == 1 and len(sel_sql) == 2 and sel_knn == []
    assert "UNNEST(CAST(:_probe_matched_npis AS bigint[]))" in sel_sql[1][0]
    assert sel_sql[1][1]["_probe_matched_npis"] == [101, 102]

    broad_fetched, broad_sql, broad_knn = await _run(base_named, [(101,), (102,), (103,)])
    assert len(broad_fetched) == 1 and len(broad_sql) == 2 and broad_knn == []
    assert "local_matched AS MATERIALIZED" in broad_sql[1][0]
    assert "UNNEST" not in broad_sql[1][0] and "_geo_total" not in broad_sql[1][0]


@pytest.mark.asyncio
async def test_near_rejects_short_q_queries(monkeypatch):
    """Reject degenerate q values on /npi/near/ before touching the database."""
    from types import SimpleNamespace

    import sanic

    def _boom():
        raise AssertionError("db.acquire should not be called for invalid q")

    monkeypatch.setattr(npi, "db", SimpleNamespace(acquire=_boom))
    for bad_query in ("D", "D a", "---", "%%%"):
        with pytest.raises(sanic.exceptions.InvalidUsage):
            await npi.get_near_npi(
                SimpleNamespace(
                    args={"lat": "41.89", "long": "-87.63", "radius": "25", "q": bad_query, "limit": "5"},
                    app=SimpleNamespace(),
                )
            )


def test_legacy_geo_search_bypasses_zero_min_score():
    """Ensure Layout 8 projections (which coalesced NULL scores to 0) fall back when min_address_score=0."""
    from pathlib import Path

    npi_src = (Path(__file__).resolve().parents[1] / "api/endpoint/npi.py").read_text(encoding="utf-8")
    assert 'and (not unified_cols or "entity_type" in unified_cols or min_score <= 0)' in npi_src


def test_broad_trigram_name_search_switches_from_pk_probes_to_trigram_join():
    """Guard dense-metro trigram queries against huge PK-probe loops while keeping non-trigram queries PK-only."""
    ilike = "\n AND " + npi._name_like_clause("d", "q")
    trigram_named = replace(
        _nearby(extra_clause="\n AND a.confidence_score >= 45", ilike_clause=ilike),
        search_has_address_score=True,
        search_has_npi_index=True,
        name_has_trigram=True,
    )
    for variant in (trigram_named, replace(trigram_named, use_taxonomy_filter=True)):
        for sql in (
            build_native_nearby_count_sql(variant),
            build_native_nearby_sql(variant, use_search_page=True).split("hydrated_geo AS")[0],
            build_native_nearby_sql(variant, cursor_clause="\n AND a.cursor_distance_meters > :cursor").split(
                "hydrated_geo AS"
            )[0],
        ):
            assert "local_row_count AS MATERIALIZED (" in sql
            assert "(SELECT row_count FROM local_row_count) <= 20000" in sql
            assert "(SELECT row_count FROM local_row_count) > 20000" in sql
            local_matched_part = sql.split("local_matched AS MATERIALIZED (")[1]
            assert "OFFSET 0" in local_matched_part
            assert "FROM local_rows" in local_matched_part
            assert "UNION ALL\n    SELECT d.npi\n      FROM mrf.npi AS d" in local_matched_part

    short_named = replace(trigram_named, name_has_trigram=False)
    for sql in (
        build_native_nearby_count_sql(short_named),
        build_native_nearby_sql(short_named, use_search_page=True).split("hydrated_geo AS")[0],
    ):
        assert "local_row_count AS MATERIALIZED (" not in sql
        assert "UNION ALL\n    SELECT d.npi\n      FROM mrf.npi AS d" not in sql
        assert "local_matched AS MATERIALIZED (" in sql


@pytest.mark.asyncio
async def test_network_and_fallback_geo_name_probes():
    """Probe mrf.npi before scanning network_geo_search or entity_address_unified fallback on q= queries."""
    from types import SimpleNamespace

    from api import provider_geo_sql

    ilike = "\n AND " + npi._name_like_clause("d", "q")
    params_by_name = {"in_long": -73.98, "in_lat": 40.75, "radius": 50.0, "q": "%dentistry%", "limit": 20}

    async def _run(nearby_obj, probe_rows, *, use_search_page):
        executed_sqls: list[tuple[str, dict]] = []

        class _Conn:
            async def all(self, statement, **kwargs):
                sql = str(statement)
                executed_sqls.append((sql, kwargs))
                return probe_rows if "LIMIT :_name_probe_limit" in sql else [SimpleNamespace(_mapping={"npi_code": 7})]

        entries = await provider_geo_sql.fetch_nearby_batch(
            _Conn(),
            nearby_obj,
            "",
            params_by_name,
            {"use_search_page": use_search_page},
            is_requested_continuation=False,
        )
        return entries, executed_sqls

    net_nearby = replace(
        _nearby(
            extra_clause="\n AND a.max_network_score >= 45\n AND d.entity_type_code = :entity_type_code",
            ilike_clause=ilike,
        ),
        search_table_sql="net_schema.network_geo_search",
        search_provider_facts=False,
        search_has_npi_exists=True,
        search_has_network_scores=True,
        search_has_entity_type_code=True,
    )
    empty_net, empty_net_sql = await _run(net_nearby, [], use_search_page=True)
    assert empty_net == [] and len(empty_net_sql) == 1 and empty_net_sql[0][1]["_name_probe_limit"] == 5001
    assert "d.entity_type_code = :entity_type_code" in empty_net_sql[0][0]
    hit_net, hit_net_sql = await _run(net_nearby, [(1001,), (1002,)], use_search_page=True)
    assert len(hit_net) == 1 and "a.npi = ANY(CAST(:_probe_matched_npis AS bigint[]))" in hit_net_sql[1][0]
    assert hit_net_sql[1][1]["_probe_matched_npis"] == [1001, 1002]

    fb_nearby = replace(
        _nearby(extra_clause="\n AND a.confidence_score >= 45", ilike_clause=ilike),
        search_table_sql=None,
        search_provider_facts=False,
    )
    empty_fb, empty_fb_sql = await _run(fb_nearby, [], use_search_page=False)
    assert empty_fb == [] and len(empty_fb_sql) == 1 and empty_fb_sql[0][1]["_name_probe_limit"] == 2001
    hit_fb, hit_fb_sql = await _run(fb_nearby, [(2001,), (2002,)], use_search_page=False)
    assert len(hit_fb) == 1 and "UNNEST(CAST(:_probe_matched_npis AS bigint[])) AS named(npi)" in hit_fb_sql[1][0]
    assert "CROSS JOIN LATERAL (" in hit_fb_sql[1][0] and "OFFSET 0" in hit_fb_sql[1][0]


@pytest.mark.asyncio
async def test_probed_partial_page_keeps_probe_across_continuation_batches():
    """Partial probed pages reuse cached probe NPIs on batch 2 instead of falling through to full-radius scans."""
    from types import SimpleNamespace

    from api import provider_geo_search, provider_geo_sql

    ilike = "\n AND " + npi._name_like_clause("d", "q")
    net_nearby = replace(
        _nearby(extra_clause="\n AND a.max_network_score >= 45", ilike_clause=ilike),
        search_table_sql="net_schema.network_geo_search",
        search_provider_facts=False,
        search_has_npi_exists=True,
        search_has_network_scores=True,
    )
    executed_sqls: list[tuple[str, dict]] = []
    batch_calls: list[int] = []

    class _PagedConn:
        async def all(self, statement, **kwargs):
            sql = str(statement)
            executed_sqls.append((sql, kwargs))
            if "LIMIT :_name_probe_limit" in sql:
                return [(1001,), (1002,)]
            batch_calls.append(1)
            if len(batch_calls) == 1:
                row_by_col = {
                    "npi_code": 1001,
                    "address_key": "ak1",
                    "cursor_distance_meters": 100.0,
                    "cursor_npi": 1001,
                    "cursor_address_key": "ak1",
                }
                return [SimpleNamespace(_mapping=row_by_col)]
            return []

    collected = await provider_geo_search.collect_nearby_page_rows(
        _PagedConn(),
        net_nearby,
        {"in_long": -73.98, "in_lat": 40.75, "radius": 50.0, "q": "%dentistry%"},
        None,
        5,
        {"use_search_page": True},
        lambda cur: (
            ("", {})
            if cur is None
            else ("\n AND a.cursor_distance_meters > :cursor_distance_meters", {"cursor_distance_meters": cur[0]})
        ),
        provider_geo_sql.fetch_nearby_batch,
    )
    assert len(collected) == 1 and len(executed_sqls) == 3
    assert "LIMIT :_name_probe_limit" in executed_sqls[0][0]
    assert "a.npi = ANY(CAST(:_probe_matched_npis AS bigint[]))" in executed_sqls[1][0]
    assert "a.npi = ANY(CAST(:_probe_matched_npis AS bigint[]))" in executed_sqls[2][0]
    assert executed_sqls[2][1]["_probe_matched_npis"] == [1001, 1002]


def test_probed_fallback_cursor_and_bounded_name_counts():
    """Verify fallback cursor pagination uses native_eligible_geo and counts use bounded matched_npis."""
    from api import provider_geo_sql

    ilike = "\n AND " + npi._name_like_clause("d", "q")
    fb_nearby = replace(
        _nearby(extra_clause="\n AND a.confidence_score >= 45", ilike_clause=ilike),
        search_table_sql=None,
        search_provider_facts=False,
    )
    net_nearby = replace(
        _nearby(extra_clause="\n AND a.max_network_score >= 45", ilike_clause=ilike),
        search_table_sql="net_schema.network_geo_search",
        search_provider_facts=False,
        search_has_npi_exists=True,
        search_has_network_scores=True,
    )
    fb_cursor_sql = provider_geo_sql._native_fallback_cursor_page(
        fb_nearby,
        "\n AND a.confidence_score >= 45",
        "\n AND (a.cursor_distance_meters, a.npi_code, a.address_key) > (:c_dist, :c_npi, :c_key)",
    )
    assert "native_eligible_geo AS MATERIALIZED (" in fb_cursor_sql
    assert "UNNEST(CAST(:_probe_matched_npis AS bigint[])) AS named(npi)" in fb_cursor_sql
    assert "FROM native_eligible_geo AS a" in fb_cursor_sql
    fb_count_sql = build_native_nearby_count_sql(fb_nearby)
    assert "matched_npis AS MATERIALIZED (" in fb_count_sql and "LIMIT 2001" in fb_count_sql
    net_count_sql = build_native_nearby_count_sql(net_nearby)
    assert "matched_npis AS MATERIALIZED (" in net_count_sql and "LIMIT 5001" in net_count_sql


@pytest.mark.provider_geo_search
@pytest.mark.asyncio
async def test_refresh_after_publication_does_not_start_on_a_nearly_full_disk(monkeypatch, caplog):
    from types import SimpleNamespace

    import db.connection
    from process import import_free_space

    monkeypatch.setenv(import_free_space.FREE_SPACE_PATH_SETTING, "/synthetic/import-disk")
    monkeypatch.setenv(import_free_space.MIN_FREE_BYTES_SETTING, "100")
    monkeypatch.setattr(import_free_space.shutil, "disk_usage", lambda _path: SimpleNamespace(free=99))
    monkeypatch.setattr(db.connection, "db", SimpleNamespace(acquire_driver=pytest.fail))
    await provider_geo_search.refresh_after_publication("address")
    assert "below the 100-byte floor" in caplog.text and "reads use addresses" in caplog.text
