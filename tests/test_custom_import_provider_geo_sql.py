# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exact imported-field composition checks for nearby-provider pages."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import replace
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sanic.exceptions import InvalidUsage
from sanic.request.parameters import RequestParameters
from sqlalchemy import Boolean, Integer, String, column, literal, select, text, values
from sqlalchemy.exc import DBAPIError

from api import provider_geo_sql as geo_sql
from api import provider_list_sql as provider_list_sql
from api.custom_import_provider_sql import ProviderImportQuery, compile_npi_entity_relation
from api.endpoint import npi as npi_module
from api.provider_geo_search import ProviderGeoSearch
from api.provider_search_sql import plan_scope_query
from db.connection import ConnectionProxy
from process.custom_import.read_core import PreparedNpiEntityRelation, ReadOrderTerm
from tests.custom_import_postgres_support import transaction_session
from tests.network_read_execution_support import with_read_session
from tests.test_custom_import_provider_list import _scoped_import_context
from tests.zcta_fixture_support import create_nearby_references

_FIRST_ADDRESS_KEY = "00000000-0000-0000-0000-000000000001"
_SECOND_ADDRESS_KEY = "00000000-0000-0000-0000-000000000002"
_THIRD_ADDRESS_KEY = "00000000-0000-0000-0000-000000000003"
_FOURTH_ADDRESS_KEY = "00000000-0000-0000-0000-000000000004"
_FIFTH_ADDRESS_KEY = "00000000-0000-0000-0000-000000000005"


def _context(*, direction: str | None = "asc", require_match: bool = False) -> ProviderImportQuery:
    columns = [literal("1000000002").label("entity_value")]
    order_terms: tuple[ReadOrderTerm, ...] = ()
    if direction is not None:
        columns.append(literal(None, type_=Integer()).label("sort_0"))
        order_terms = (ReadOrderTerm("synthetic_rank", direction, "last"),)
    relation = select(*columns)
    if direction is not None:
        relation = relation.union_all(
            select(literal("1000000003").label("entity_value"), literal(7, type_=Integer()).label("sort_0")),
            select(literal("1000000004").label("entity_value"), literal(2, type_=Integer()).label("sort_0")),
        )
    prepared = PreparedNpiEntityRelation(relation, order_terms, "a" * 64, "b" * 64)
    return ProviderImportQuery(prepared, compile_npi_entity_relation(relation), require_match)


def _statements(
    *,
    direction: str | None = "asc",
    require_match: bool = False,
    anchor: tuple[str, str] | None = None,
    native_parameters: dict[str, object] | None = None,
):
    return geo_sql.build_imported_geo_statements(
        _context(direction=direction, require_match=require_match),
        _imported_geo_query(anchor=anchor, native_parameters=native_parameters),
    )


def _imported_geo_query(
    *,
    anchor: tuple[str, str] | None = None,
    native_parameters: dict[str, object] | None = None,
    address_table_sql: str = "mrf.npi_address",
) -> geo_sql.ImportedGeoQuery:
    return geo_sql.ImportedGeoQuery(
        nearby=geo_sql.NearbySqlQuery(
            taxonomy_conditions="1=1",
            extra_clause="",
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql=address_table_sql,
            geo_precision_clause="",
            geo_type_clause="AND (a.type = 'primary' OR a.type = 'secondary')",
            address_has_confidence_score=False,
        ),
        native_parameters=(
            {"in_long": 0.0, "in_lat": 0.0, "radius": 10.0} if native_parameters is None else native_parameters
        ),
        limit=2,
        cursor_anchor=anchor,
    )


@pytest.mark.parametrize("direction", ("asc", "desc"))
def test_imported_geo_builder_dedupes_before_ordering_and_uses_typed_binds(direction):
    native_parameters_by_name = {"in_long": 0.0, "in_lat": 0.0, "radius": 10.0}
    context = _context(direction=direction)
    statements = geo_sql.build_imported_geo_statements(
        context,
        _imported_geo_query(native_parameters=native_parameters_by_name),
    )

    count_sql = str(statements.count)
    page_sql = str(statements.page)
    assert native_parameters_by_name == {"in_long": 0.0, "in_lat": 0.0, "radius": 10.0}
    assert "SELECT DISTINCT ON (d.npi, a.address_key)" in count_sql
    assert count_sql.index("native_eligible_geo AS MATERIALIZED") < count_sql.index(
        "custom_import_provider_relation AS"
    )
    assert "custom_import_provider_relation AS" in count_sql
    assert "LEFT JOIN custom_import_provider_relation AS imported" in page_sql
    assert page_sql.index("LEFT JOIN custom_import_provider_relation AS imported") < page_sql.index("LIMIT")
    assert "ROW_NUMBER() OVER" in page_sql
    assert ") AS page_rows" in page_sql
    assert page_sql.index("ROW_NUMBER() OVER") < page_sql.index("LIMIT :__custom_import_geo_page_limit")
    assert f"selected_geo.sort_0 {direction.upper()} NULLS LAST" in page_sql
    assert f"page_rows.sort_0 {direction.upper()} NULLS LAST" in page_sql
    assert "(selected_geo._custom_import_entity_value IS NULL) ASC" in page_sql
    assert "cursor_distance_meters ASC, selected_geo.npi_code ASC, selected_geo.address_key ASC" in page_sql
    assert "\neligible_geo AS MATERIALIZED" not in page_sql
    assert "candidate_limit" not in page_sql
    assert "LIMIT" not in count_sql
    assert "a.*, d.*" not in count_sql and "ST_Distance(" not in count_sql
    assert page_sql.index("LIMIT") < page_sql.index("hydrated_geo AS MATERIALIZED") < page_sql.index("a.*, d.*")
    assert page_sql.index("hydrated_geo AS MATERIALIZED") < page_sql.index("ST_Distance(")
    hydrated_fragment = page_sql.split("hydrated_geo AS MATERIALIZED", 1)[1]
    assert "JOIN LATERAL (" in hydrated_fragment and "OFFSET 0" in hydrated_fragment
    assert "JOIN LATERAL (" in geo_sql._NATIVE_NEARBY_SQL_TEMPLATE and "OFFSET 0" in geo_sql._NATIVE_NEARBY_SQL_TEMPLATE
    assert set(context.compiled.values) <= set(statements.parameters)
    assert set(context.compiled.values) <= set(statements.page._bindparams)


def test_required_linked_geo_preserves_projected_entity_filter_when_composing_membership():
    predicate = geo_sql.GEO_ENTITY_TYPE_PREDICATE
    query = _imported_geo_query(
        native_parameters={"in_long": 0.0, "in_lat": 0.0, "radius": 10.0, "entity_type_code": 2}
    )
    nearby = replace(
        query.nearby,
        extra_clause=f"\n AND {predicate}",
        search_table_sql="mrf.fixture_geo_projection",
        search_provider_facts=True,
        search_has_entity_type_code=True,
    )
    statements = geo_sql.build_imported_geo_statements(
        _context(require_match=True),
        replace(query, nearby=nearby),
        plan_member_sql="SELECT npi FROM mrf.fixture_plan_members",
        extra_filters=(predicate,),
    )
    for statement in (statements.count, statements.page):
        sql = str(statement)
        native_sql = sql.split("custom_import_provider_relation AS")[0]
        assert "a.entity_type_code = :entity_type_code" in native_sql
        assert predicate not in native_sql and "JOIN mrf.npi AS d" not in native_sql
        assert "FULL JOIN plan_members" in native_sql and "SELECT npi FROM mrf.fixture_plan_members" in native_sql
        assert "EXISTS (SELECT 1 FROM plan_members)" in native_sql


@pytest.mark.parametrize("direction", ("asc", "desc"))
def test_imported_geo_required_order_uses_one_guarded_full_join(direction):
    statements = _statements(direction=direction, require_match=True)
    count_sql = str(statements.count)
    page_sql = str(statements.page)
    guarded_join = "FULL JOIN custom_import_provider_relation AS imported"

    assert count_sql.count(guarded_join) == 1
    assert page_sql.count(guarded_join) == 1
    assert "OFFSET 0" in page_sql and "OFFSET 0" in count_sql
    assert "WHERE joined.npi_code IS NOT NULL\n       AND joined._custom_import_entity_value IS NOT NULL" in page_sql
    assert "EXISTS (SELECT 1 FROM custom_import_provider_relation" not in page_sql
    assert "LEFT JOIN custom_import_provider_relation AS imported" not in page_sql
    assert "\neligible_geo AS MATERIALIZED" not in page_sql
    native_eligibility = page_sql.split("custom_import_provider_relation AS MATERIALIZED (", 1)[0]
    assert "LIMIT" not in native_eligibility


def test_imported_geo_without_order_keeps_membership_as_a_subplan():
    statements = _statements(direction=None, require_match=True)
    membership = (
        "(native_eligible_geo.npi_code::text IN (SELECT entity_value FROM custom_import_provider_relation)) IS TRUE"
    )
    assert str(statements.count).count(membership) == 1
    assert str(statements.page).count(membership) == 1


@pytest.mark.parametrize("scenario", ("required", "optional", "ranked", "linked", "legacy", "all_taxonomies"))
def test_imported_geo_defers_taxonomy_index_for_required_unordered_primary_search(scenario):
    query = _imported_geo_query()
    nearby = replace(
        query.nearby,
        primary_only=scenario != "all_taxonomies",
        use_taxonomy_filter=True,
        search_table_sql="mrf.fixture_geo_projection" if scenario != "legacy" else None,
        search_provider_facts=scenario != "legacy",
    )
    statements = geo_sql.build_imported_geo_statements(
        _context(direction="asc" if scenario in {"optional", "ranked"} else None, require_match=scenario != "optional"),
        replace(query, nearby=nearby, cursor_anchor=("1000000002", _SECOND_ADDRESS_KEY)),
        plan_member_sql="SELECT npi FROM mrf.fixture_plan_members" if scenario == "linked" else None,
    )
    overlap = "a.taxonomy_array && (SELECT ARRAY_AGG(int_code) FROM mrf.nucc_taxonomy WHERE 1=1)"
    expected = f"COALESCE({overlap}, FALSE)" if scenario == "required" else overlap
    for statement in (statements.count, statements.anchor, statements.page):
        assert f"AND {expected}" in str(statement)
        if scenario == "required":
            assert "AND a.primary_taxonomy_codes &&" in str(statement)


def test_geo_score_scope_uses_every_native_provider():
    scope = geo_sql.native_geo_entity_scope()

    assert len(scope.selected_columns) == 1
    assert str(scope) == "SELECT DISTINCT native_eligible_geo.npi_code \nFROM native_eligible_geo"
    assert isinstance(scope.selected_columns[0].type, geo_sql.BigInteger)


@pytest.mark.parametrize("direction", ("asc", "desc"))
@pytest.mark.parametrize("has_native_scope", (False, True))
def test_imported_geo_optional_order_keeps_unmatched_native_providers(direction, has_native_scope):
    context = replace(_context(direction=direction), has_native_scope=has_native_scope)
    page_sql = str(geo_sql.build_imported_geo_statements(context, _imported_geo_query()).page)
    expected_cte = "AS MATERIALIZED (" if has_native_scope else "AS ("
    assert f"custom_import_provider_relation {expected_cte}" in page_sql
    assert "EXISTS (SELECT 1 FROM custom_import_provider_relation AS imported" not in page_sql
    assert "\neligible_geo AS MATERIALIZED" not in page_sql
    if has_native_scope:
        assert "FULL JOIN custom_import_provider_relation AS imported" in page_sql
        assert "OFFSET 0" in page_sql
        assert "WHERE joined.npi_code IS NOT NULL" in page_sql
        assert "joined._custom_import_entity_value IS NOT NULL" not in page_sql
        assert "LEFT JOIN custom_import_provider_relation AS imported" not in page_sql
    else:
        assert "LEFT JOIN custom_import_provider_relation AS imported" in page_sql
        assert "FULL JOIN custom_import_provider_relation AS imported" not in page_sql
    assert "WHERE imported.entity_value IS NOT NULL" not in page_sql


@pytest.mark.parametrize("direction", ("asc", "desc"))
def test_imported_geo_cursor_reconstructs_anchor_with_null_aware_keyset(direction):
    statements = _statements(
        direction=direction,
        anchor=("1000000003", _THIRD_ADDRESS_KEY),
    )
    assert statements.anchor is not None
    anchor_sql = str(statements.anchor)
    page_sql = str(statements.page)

    assert "cursor_anchor_rows AS MATERIALIZED" in anchor_sql
    assert "WHERE npi_code::text = :__custom_import_geo_cursor_npi" in anchor_sql
    assert "address_key = CAST(:__custom_import_geo_cursor_address_key AS uuid)" in anchor_sql
    assert "CROSS JOIN cursor_anchor" in page_sql
    assert "IS NOT DISTINCT FROM" in page_sql
    comparison = ">" if direction == "asc" else "<"
    assert f"selected_geo.sort_0 {comparison} cursor_anchor.sort_0" in page_sql
    assert statements.parameters["__custom_import_geo_cursor_npi"] == "1000000003"
    assert statements.parameters["__custom_import_geo_cursor_address_key"] == _THIRD_ADDRESS_KEY


def test_imported_geo_builder_rejects_bad_anchor_and_parameter_collision_without_mutation():
    native_parameters_by_name = {
        "in_long": 0.0,
        "in_lat": 0.0,
        "radius": 10.0,
        "__custom_import_geo_page_limit": 1,
    }

    with pytest.raises(ValueError, match="parameters collide"):
        _statements(native_parameters=native_parameters_by_name)
    assert native_parameters_by_name["__custom_import_geo_page_limit"] == 1
    with pytest.raises(ValueError, match="cursor anchor is invalid"):
        _statements(anchor=("1000000003", "not-an-address"))


class _RecordingGeoProxy(ConnectionProxy):
    def __init__(self, _database, session, raw_connection) -> None:
        assert raw_connection is None
        super().__init__(_database, session, raw_connection)
        self._session = session
        if not hasattr(session, "execute"):
            session.execute = self._execute
        if not hasattr(session, "connection"):
            with_read_session(session)

    async def _execute(self, statement, parameters=None):
        rows = self._rows(statement, parameters or {})
        return SimpleNamespace(all=lambda: rows)

    def _rows(self, statement, parameters):
        sql = str(statement)
        self._session.calls.append((sql, dict(parameters)))
        if "SELECT COUNT(*) AS anchor_count" in sql:
            return [SimpleNamespace(_mapping={"anchor_count": getattr(self._session, "anchor_count", 1)})]
        if "SELECT COUNT(*) AS total_count" in sql:
            return [SimpleNamespace(_mapping={"total_count": 3})]
        if "page_geo AS MATERIALIZED" in sql:
            rows = [
                _geo_row(1000000004, _FOURTH_ADDRESS_KEY, 10.0),
                _geo_row(1000000003, _THIRD_ADDRESS_KEY, 20.0),
                _geo_row(1000000002, _SECOND_ADDRESS_KEY, 30.0),
            ]
            for row in rows:
                row._mapping.update(_geo_total=3, _geo_anchor_count=getattr(self._session, "anchor_count", 1))
            return rows
        raise AssertionError(f"unexpected query: {sql}")


def _geo_row(npi: int, address_key: str, distance: float):
    return SimpleNamespace(
        _mapping={
            "npi_code": npi,
            "npi": npi,
            "address_key": address_key,
            "type": "primary",
            "distance": round(distance / 1609.34, 2),
            "cursor_distance_meters": distance,
            "entity_type_code": 1,
            "provider_first_name": "Synthetic",
            "provider_last_name": "Provider",
            "city_name": "Example City",
            "state_name": "CA",
            "postal_code": "90001",
        }
    )


async def _legacy_address_table(required_columns, *, session=None, address_table_sql="mrf.npi_address"):
    assert required_columns == npi_module._public_address_serving_column_keys()
    assert session is not None
    return address_table_sql


async def _empty_plan_scope(session, release_id):
    assert session is not None and release_id is None
    return None, {}


def _assert_native_geo_scope(sql):
    native_sql, score_sql = sql.split("custom_import_provider_relation AS", 1)
    assert native_sql.count("native_eligible_geo AS MATERIALIZED") == 1
    assert "ST_DWithin(" in native_sql and "LIMIT" not in native_sql
    assert "native_eligible_geo.npi_code" in score_sql


@pytest.mark.asyncio
@pytest.mark.parametrize("view", ("", "card"))
async def test_imported_geo_handler_uses_one_session_and_keeps_private_next_anchor(monkeypatch, view):
    session = SimpleNamespace(calls=[])
    cursor_calls = []
    scopes = []
    context = _context()

    async def prepare_scope(native_entity_scope):
        scopes.append(native_entity_scope)
        return _scoped_import_context(context, native_entity_scope)

    async def prepare_cursor(**kwargs):
        assert len(scopes) == 1
        cursor_calls.append(kwargs)
        return None

    monkeypatch.setattr(provider_list_sql, "ConnectionProxy", _RecordingGeoProxy)
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", _legacy_address_table)
    monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
    monkeypatch.setattr(
        npi_module.db,
        "acquire",
        lambda: (_ for _ in ()).throw(AssertionError("native pool used")),
    )
    native_args = RequestParameters(
        {
            "lat": ["0"],
            "long": ["0"],
            "include_total": ["true"],
            "limit": ["2"],
            "view": [view],
        }
    )
    reply = await npi_module.get_near_npi(
        SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=session)),
        native_args=native_args,
        import_context=context,
        prepare_cursor=prepare_cursor,
        native_scope_preparer=prepare_scope,
    )
    response_by_key = json.loads(reply.body)

    assert [call["session"] for call in cursor_calls] == [session]
    assert cursor_calls[0]["query_parameters"]["in_lat"] == 0.0
    assert cursor_calls[0]["query_parameters"]["in_long"] == 0.0
    assert cursor_calls[0]["limit"] == 2
    assert len(session.calls) == 1 and "AS _geo_total" in session.calls[0][0]
    _assert_native_geo_scope(session.calls[0][0])
    assert response_by_key["total_count"] == 3
    assert response_by_key["next_cursor"] is None
    assert response_by_key["_custom_import_next_anchor"] == ["1000000003", _THIRD_ADDRESS_KEY]
    assert response_by_key["has_more"] is True
    assert len(response_by_key["items"]) == 2


@pytest.mark.asyncio
async def test_imported_geo_handler_rejects_malformed_page_identity(monkeypatch):
    session = SimpleNamespace(calls=[])
    context = _context()

    class InvalidPageIdentityProxy(_RecordingGeoProxy):
        async def all(self, statement, **parameters):
            provider_records = await super().all(statement, **parameters)
            if "page_geo AS MATERIALIZED" in str(statement):
                provider_records[1]._mapping["address_key"] = "not-an-address"
            return provider_records

    async def prepare_scope(native_entity_scope):
        return _scoped_import_context(context, native_entity_scope)

    async def prepare_cursor(**_kwargs):
        return None

    monkeypatch.setattr(provider_list_sql, "ConnectionProxy", InvalidPageIdentityProxy)
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", _legacy_address_table)
    monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
    monkeypatch.setattr(npi_module.db, "acquire", lambda: (_ for _ in ()).throw(AssertionError("native pool used")))
    request = SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=session))
    native_args = RequestParameters({"lat": ["0"], "long": ["0"], "include_total": ["true"], "limit": ["2"]})
    with pytest.raises(RuntimeError, match="custom-import geo page identity is unavailable"):
        await npi_module.get_near_npi(
            request,
            native_args=native_args,
            import_context=context,
            prepare_cursor=prepare_cursor,
            native_scope_preparer=prepare_scope,
        )
    assert len(session.calls) == 1 and "AS _geo_total" in session.calls[0][0]
    assert request.ctx.sa_session is session


@pytest.mark.asyncio
@pytest.mark.parametrize("anchor_count", (0, 2))
async def test_imported_geo_handler_rejects_missing_or_nonunique_cursor_anchor(
    monkeypatch,
    anchor_count,
):
    session = SimpleNamespace(calls=[], anchor_count=anchor_count)

    async def prepare_cursor(**_kwargs):
        return "1000000009", _FIRST_ADDRESS_KEY

    monkeypatch.setattr(provider_list_sql, "ConnectionProxy", _RecordingGeoProxy)
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", _legacy_address_table)
    monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
    monkeypatch.setattr(
        npi_module.db,
        "acquire",
        lambda: (_ for _ in ()).throw(AssertionError("native pool used")),
    )
    with pytest.raises(InvalidUsage, match="anchor is unavailable"):
        await npi_module.get_near_npi(
            SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=session)),
            native_args=RequestParameters({"lat": ["0"], "long": ["0"], "include_total": ["true"]}),
            import_context=_context(),
            prepare_cursor=prepare_cursor,
        )
    assert len(session.calls) == 1 and "AS _geo_anchor_count" in session.calls[0][0]
    assert "page_geo AS MATERIALIZED" in session.calls[0][0]


@pytest.mark.asyncio
async def test_imported_geo_normalizes_before_cursor_even_when_code_resolution_is_empty(monkeypatch):
    session = SimpleNamespace(calls=[])
    cursor_state_by_key = {"was_prepared": False}

    async def prepare_cursor(**_kwargs):
        cursor_state_by_key["was_prepared"] = True
        raise InvalidUsage("custom-import geo cursor is invalid")

    async def empty_codes(*_args, **_kwargs):
        return [], []

    async def filter_year(*_args, **_kwargs):
        return 2024, "synthetic"

    async def capabilities(*_args, **_kwargs):
        return {
            "npi_procedures_array_available": True,
            "npi_medications_array_available": True,
            "pricing_provider_procedure_available": False,
            "pricing_provider_prescription_available": False,
        }

    monkeypatch.setattr(npi_module, "_address_serving_table_sql", _legacy_address_table)
    monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
    monkeypatch.setattr(npi_module, "_resolve_internal_filter_codes", empty_codes)
    monkeypatch.setattr(npi_module, "_resolve_filter_year", filter_year)
    monkeypatch.setattr(npi_module, "_resolve_npi_filter_capabilities", capabilities)
    with pytest.raises(InvalidUsage, match="cursor is invalid"):
        await npi_module.get_near_npi(
            SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=session)),
            native_args=RequestParameters(
                {
                    "lat": ["0"],
                    "long": ["0"],
                    "include_total": ["true"],
                    "procedure_codes": ["1001"],
                }
            ),
            import_context=_context(),
            prepare_cursor=prepare_cursor,
        )
    assert cursor_state_by_key["was_prepared"] is True


class _PostgresGeoProxy(ConnectionProxy):
    def __init__(self, _database, session, raw_connection) -> None:
        assert raw_connection is None
        super().__init__(_database, session, raw_connection)
        self._session = session

    async def all(self, statement, **parameters):
        self._session.info.setdefault("geo_calls", []).append((str(statement), dict(parameters)))
        return await super().all(statement, **parameters)


async def _seed_geo_tables(session, *, address_table_sql: str = "mrf.npi_address") -> None:
    await session.execute(
        text(
            "SELECT set_config('search_path', quote_ident(n.nspname) || ', public', true) "
            "FROM pg_extension AS e JOIN pg_namespace AS n ON n.oid = e.extnamespace WHERE e.extname = 'postgis'"
        )
    )
    await session.execute(text("CREATE SCHEMA mrf"))
    await create_nearby_references(session)
    await session.execute(
        text("CREATE TABLE mrf.npi (npi bigint PRIMARY KEY, provider_first_name text DEFAULT 'Synthetic')")
    )
    is_unified = address_table_sql.endswith(".entity_address_unified")
    extra_columns = (
        ", location_key text NOT NULL, address_sources text[] NOT NULL, address_precision text DEFAULT 'rooftop', "
        "zip5 text"
        if is_unified
        else ""
    )
    primary_key = "location_key" if is_unified else "checksum, npi, type"
    await session.execute(
        text(
            f"CREATE TABLE {address_table_sql} ("
            "npi bigint NOT NULL, type text NOT NULL, checksum bigint NOT NULL, lat double precision, "
            "long double precision, address_key uuid, first_line text, telephone_number text, "
            f"taxonomy_array integer[] NOT NULL DEFAULT '{{0}}'{extra_columns}, PRIMARY KEY ({primary_key}))"
        )
    )
    await session.execute(text("CREATE TABLE mrf.npi_taxonomy (npi bigint, healthcare_provider_taxonomy_code text)"))
    await session.execute(text("CREATE TABLE mrf.nucc_taxonomy (code text, display_name text, int_code integer)"))
    await session.execute(
        text("INSERT INTO mrf.npi (npi) VALUES (1000000001), (1000000002), (1000000003), (1000000004), (1000000005)")
    )
    await _seed_geo_addresses(session, address_table_sql, is_unified=is_unified)
    await session.execute(text("INSERT INTO mrf.npi_taxonomy VALUES (1000000004, '111'), (1000000004, '222')"))
    await session.execute(text("INSERT INTO mrf.nucc_taxonomy VALUES ('111', 'One', 1), ('222', 'Two', 2)"))


async def _seed_geo_addresses(session, address_table_sql: str, *, is_unified: bool) -> None:
    address_rows = [
        (1000000001, "primary", 1, 0, _FIRST_ADDRESS_KEY),
        (1000000002, "primary", 1, 0, _SECOND_ADDRESS_KEY),
        (1000000003, "primary", 3, 0, _THIRD_ADDRESS_KEY),
        (1000000003, "secondary", 6, 0, _FIFTH_ADDRESS_KEY),
        (1000000004, "primary", 4, 0.02, _FOURTH_ADDRESS_KEY),
        (1000000004, "secondary", 4, 0, _FOURTH_ADDRESS_KEY),
        (1000000005, "primary", 5, 0, _FIFTH_ADDRESS_KEY),
        (1000000005, "secondary", 5, 0, _FIFTH_ADDRESS_KEY),
        (1000000004, "secondary", 444, 0 if is_unified else 0.04, _FOURTH_ADDRESS_KEY),
    ]
    address_parameters = [
        {
            "npi": npi,
            "type": address_type,
            "checksum": checksum,
            "lat": latitude,
            "address_key": address_key,
            "first_line": f"{checksum} {address_type} Example Street",
            "location_key": f"location-{ordinal:02}",
        }
        for ordinal, (npi, address_type, checksum, latitude, address_key) in enumerate(address_rows)
    ]
    extra_columns = ", location_key, address_sources" if is_unified else ""
    extra_values = ", :location_key, ARRAY['synthetic']" if is_unified else ""
    await session.execute(
        text(
            f"INSERT INTO {address_table_sql} "
            f"(npi, type, checksum, lat, long, address_key, first_line, telephone_number{extra_columns}) "
            f"VALUES (:npi, :type, :checksum, :lat, 0, CAST(:address_key AS uuid), :first_line, '555-0100'{extra_values})"
        ),
        address_parameters,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
async def test_postgres_native_geo_cursor_never_repeats_a_farther_address_alias(address_table_sql):
    async with transaction_session() as session:
        await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        nearby = _imported_geo_query(address_table_sql=address_table_sql).nearby
        native_parameters_by_name = {"in_long": 0.0, "in_lat": 0.0, "radius": 10.0, "limit": 1}
        cursor = None
        seen_identities = []
        for _ in range(8):
            cursor_clause, cursor_parameters = npi_module._nearby_cursor_filter(cursor)
            provider_rows = (
                (
                    await session.execute(
                        text(geo_sql.build_native_nearby_sql(nearby, cursor_clause=cursor_clause)),
                        {**native_parameters_by_name, **cursor_parameters},
                    )
                )
                .mappings()
                .all()
            )
            if not provider_rows:
                break
            provider_row = provider_rows[0]
            identity = (provider_row["npi_code"], str(provider_row["address_key"]))
            assert {(entry["npi_code"], str(entry["address_key"])) for entry in provider_rows} == {identity}
            seen_identities.append(identity)
            if identity == (1000000004, _FOURTH_ADDRESS_KEY):
                assert provider_row["type"] == "secondary" and provider_row["lat"] == 0
            cursor = (
                provider_row["cursor_distance_meters"],
                provider_row["npi_code"],
                str(provider_row["address_key"]),
            )

        count = await session.scalar(text(geo_sql.build_native_nearby_count_sql(nearby)), native_parameters_by_name)
        assert count == len(seen_identities) == len(set(seen_identities)) == 6
        assert seen_identities == [
            (1000000001, _FIRST_ADDRESS_KEY),
            (1000000002, _SECOND_ADDRESS_KEY),
            (1000000003, _THIRD_ADDRESS_KEY),
            (1000000003, _FIFTH_ADDRESS_KEY),
            (1000000004, _FOURTH_ADDRESS_KEY),
            (1000000005, _FIFTH_ADDRESS_KEY),
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "anchor_long,office_lat,office_long,expected",
    ((0.0, 0.1454, 0.0, 6), (179.99, 0.0, -179.99, 1)),
    ids=("equatorial-radius-edge", "antimeridian"),
)
async def test_postgres_native_geo_count_keeps_exact_radius_boundaries(
    monkeypatch, anchor_long, office_lat, office_long, expected
):
    async with transaction_session() as session:
        await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        await _seed_geo_tables(session)
        await session.execute(
            text("UPDATE mrf.npi_address SET lat=:lat, long=:long WHERE npi=1000000001"),
            {"lat": office_lat, "long": office_long},
        )

        async def read(statement, **parameters):
            return (await session.execute(statement, parameters)).all()

        monkeypatch.setattr(npi_module, "db", SimpleNamespace(acquire=lambda: nullcontext(SimpleNamespace(all=read))))
        monkeypatch.setattr(npi_module, "provider_geo_read_snapshot", lambda *_args: nullcontext(session))
        monkeypatch.setattr(npi_module, "_address_serving_table_sql", _legacy_address_table)
        monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
        request = SimpleNamespace(
            args={"lat": "0", "long": str(anchor_long), "radius": "10", "count_only": "true"},
            ctx=SimpleNamespace(sa_session=session),
        )
        reply = await npi_module.get_near_npi(request)
        assert json.loads(reply.body) == {"rows": expected}


@pytest.mark.asyncio
async def test_postgres_legacy_plan_geo_count_and_cursor_keep_distinct_provider_addresses():
    address_table_sql = "mrf.entity_address_unified"
    async with transaction_session() as session:
        await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        await session.execute(text("CREATE TABLE mrf.fixture_plan_members (snapshot_key bigint, npi bigint)"))
        await session.execute(
            text(
                "INSERT INTO mrf.fixture_plan_members VALUES (1,1000000003),(1,1000000004),(2,1000000004),"
                "(2,1000000005),(3,1000000001),(2,NULL)"
            )
        )
        member_sql, scope_parameters = plan_scope_query({"mrf.fixture_plan_members": {1, 2}})
        common, legacy_page_clauses = geo_sql.nearby_extra_clauses([], member_sql, 0)
        nearby = replace(_imported_geo_query(address_table_sql=address_table_sql).nearby, extra_clause=common)
        parameters_by_name = {"in_long": 0.0, "in_lat": 0.0, "radius": 10.0, **scope_parameters}
        reference_count = await session.scalar(text(geo_sql.build_native_nearby_count_sql(nearby)), parameters_by_name)
        candidate_count_sql = geo_sql.build_native_nearby_count_sql(nearby, legacy_plan=(member_sql, []))
        assert await session.scalar(text(candidate_count_sql), parameters_by_name) == reference_count == 4

        cursor, cursor_parameters = npi_module._nearby_cursor_filter((0.0, 1000000003, _THIRD_ADDRESS_KEY))
        page_parameters_by_name = {**parameters_by_name, **cursor_parameters, "limit": 50}
        reference_page = geo_sql.build_native_nearby_sql(nearby, cursor_clause=cursor)
        candidate_page = geo_sql.build_native_nearby_sql(
            nearby, cursor_clause=cursor, legacy_page_clauses=legacy_page_clauses
        )
        reference_rows = (await session.execute(text(reference_page), page_parameters_by_name)).all()
        candidate_rows = (await session.execute(text(candidate_page), page_parameters_by_name)).all()
        assert sorted(map(repr, candidate_rows)) == sorted(map(repr, reference_rows))
        assert list(
            dict.fromkeys((provider_row.npi_code, str(provider_row.address_key)) for provider_row in candidate_rows)
        ) == [
            (1000000003, _FIFTH_ADDRESS_KEY),
            (1000000004, _FOURTH_ADDRESS_KEY),
            (1000000005, _FIFTH_ADDRESS_KEY),
        ]


class _SessionReader:
    """Expose a session through the reader call the native batch helper uses."""

    def __init__(self, session):
        self.session = session

    async def all(self, statement, **parameters):
        return (await self.session.execute(statement, parameters)).all()


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
async def test_postgres_bounded_continuation_matches_radius(address_table_sql, monkeypatch):
    """A bounded continuation returns the full-radius batch, even past an edge that only repeats aliases."""
    monkeypatch.setattr(geo_sql, "BOUNDED_CONTINUATION_RADIUS_SHARE", 0.5)
    async with transaction_session() as session:
        await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        nearby = _imported_geo_query(address_table_sql=address_table_sql).nearby
        reader = _SessionReader(session)
        cursor = (0.0, 0, "00000000-0000-0000-0000-000000000000")
        served_identities = []
        for _ in range(8):
            cursor_clause, cursor_parameters_by_name = npi_module._nearby_cursor_filter(cursor)
            parameters_by_name = {"in_long": 0.0, "in_lat": 0.0, "radius": 10.0, "limit": 1}
            parameters_by_name.update(cursor_parameters_by_name)
            batches = [
                await geo_sql.fetch_nearby_batch(
                    reader, nearby, cursor_clause, parameters_by_name, {}, is_requested_continuation=is_bounded
                )
                for is_bounded in (False, True)
            ]
            assert list(map(repr, batches[1])) == list(map(repr, batches[0]))
            if not batches[0]:
                break
            mapping = batches[0][0]._mapping
            cursor = (mapping["cursor_distance_meters"], mapping["npi_code"], str(mapping["address_key"]))
            served_identities.append(cursor[1:])
        assert len(served_identities) == len(set(served_identities)) >= 4


def _postgres_request(session, *, cursor_anchor=None):
    async def prepare_cursor(**_kwargs):
        return cursor_anchor

    return (
        SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=session)),
        prepare_cursor,
    )


async def _read_postgres_geo_page(
    session,
    direction: str,
    cursor_anchor: tuple[str, str] | None = None,
    *,
    require_match: bool = False,
    plan_release_id: str | None = None,
) -> dict[str, Any]:
    request, prepare_cursor = _postgres_request(
        session,
        cursor_anchor=cursor_anchor,
    )
    context = _context(direction=direction, require_match=require_match)

    async def prepare_scope(native_entity_scope):
        return _scoped_import_context(context, native_entity_scope)

    reply = await npi_module.get_near_npi(
        request,
        native_args=RequestParameters(
            {
                "lat": ["0"],
                "long": ["0"],
                "include_total": ["true"],
                "limit": ["2"],
                **({"plan_release_id": [plan_release_id]} if plan_release_id is not None else {}),
            }
        ),
        import_context=context,
        prepare_cursor=prepare_cursor,
        native_scope_preparer=prepare_scope,
    )
    return json.loads(reply.body)


def _provider_identities(page_body: Mapping[str, Any]) -> list[tuple[int, str]]:
    return [(provider["npi"], provider["address_key"]) for provider in page_body["items"]]


@pytest.mark.asyncio
async def test_postgres_imported_geo_drops_mail_only_and_city_zip_rows(monkeypatch):
    """A lockbox ZIP without a ZCTA and a ZIP-centroid point leave the imported page and total."""
    address_table_sql = "mrf.entity_address_unified"
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        await session.execute(text(f"UPDATE {address_table_sql} SET zip5 = '60601'"))
        await session.execute(text(f"UPDATE {address_table_sql} SET zip5 = '60686' WHERE npi = 1000000001"))
        await session.execute(
            text(f"UPDATE {address_table_sql} SET address_precision = 'city_zip' WHERE npi = 1000000002")
        )
        monkeypatch.setattr(provider_list_sql, "ConnectionProxy", _PostgresGeoProxy)
        monkeypatch.setattr(
            npi_module,
            "_address_serving_table_sql",
            partial(_legacy_address_table, address_table_sql=address_table_sql),
        )
        monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
        first_body = await _read_postgres_geo_page(session, "asc")
        second_body = await _read_postgres_geo_page(
            session, "asc", cursor_anchor=tuple(first_body["_custom_import_next_anchor"])
        )

    assert first_body["total_count"] == second_body["total_count"] == 4
    assert {*_provider_identities(first_body), *_provider_identities(second_body)} == {
        (1000000004, _FOURTH_ADDRESS_KEY),
        (1000000003, _THIRD_ADDRESS_KEY),
        (1000000003, _FIFTH_ADDRESS_KEY),
        (1000000005, _FIFTH_ADDRESS_KEY),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
@pytest.mark.parametrize(
    ("direction", "expected_first", "expected_second"),
    (
        (
            "asc",
            [(1000000004, _FOURTH_ADDRESS_KEY), (1000000003, _THIRD_ADDRESS_KEY)],
            [(1000000003, _FIFTH_ADDRESS_KEY), (1000000002, _SECOND_ADDRESS_KEY)],
        ),
        (
            "desc",
            [(1000000003, _THIRD_ADDRESS_KEY), (1000000003, _FIFTH_ADDRESS_KEY)],
            [(1000000004, _FOURTH_ADDRESS_KEY), (1000000002, _SECOND_ADDRESS_KEY)],
        ),
    ),
)
async def test_postgres_imported_geo_handler_executes_count_page_and_cursor(
    monkeypatch,
    direction,
    expected_first,
    expected_second,
    address_table_sql,
):
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        monkeypatch.setattr(provider_list_sql, "ConnectionProxy", _PostgresGeoProxy)
        monkeypatch.setattr(
            npi_module,
            "_address_serving_table_sql",
            partial(_legacy_address_table, address_table_sql=address_table_sql),
        )
        monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
        monkeypatch.setattr(
            npi_module.db,
            "acquire",
            lambda: (_ for _ in ()).throw(AssertionError("native pool used")),
        )
        first_body = await _read_postgres_geo_page(session, direction)
        second_body = await _read_postgres_geo_page(
            session,
            cursor_anchor=tuple(first_body["_custom_import_next_anchor"]),
            direction=direction,
        )
        third_body = await _read_postgres_geo_page(
            session,
            cursor_anchor=tuple(second_body["_custom_import_next_anchor"]),
            direction=direction,
        )
        empty_body = await _read_postgres_geo_page(
            session,
            direction,
            cursor_anchor=(str(_provider_identities(third_body)[-1][0]), _provider_identities(third_body)[-1][1]),
        )
        calls = session.info["geo_calls"]

    assert first_body["total_count"] == 6
    assert _provider_identities(first_body) == expected_first
    assert _provider_identities(second_body) == expected_second
    assert second_body["total_count"] == 6
    assert _provider_identities(third_body) == [
        (1000000001, _FIRST_ADDRESS_KEY),
        (1000000005, _FIFTH_ADDRESS_KEY),
    ]
    combined_providers = [*first_body["items"], *second_body["items"]]
    assert next(provider["type"] for provider in combined_providers if provider["npi"] == 1000000004) == "secondary"
    assert third_body["items"][1]["type"] == "primary"
    assert empty_body["total_count"] == 6 and empty_body["items"] == []
    assert any("page_geo AS MATERIALIZED" in sql for sql, _ in calls)
    assert len(calls) == 4 and all("AS _geo_total" in sql for sql, _ in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
@pytest.mark.parametrize(
    ("direction", "expected_first", "expected_second"),
    (
        (
            "asc",
            [(1000000004, _FOURTH_ADDRESS_KEY), (1000000003, _THIRD_ADDRESS_KEY)],
            [(1000000003, _FIFTH_ADDRESS_KEY), (1000000002, _SECOND_ADDRESS_KEY)],
        ),
        (
            "desc",
            [(1000000003, _THIRD_ADDRESS_KEY), (1000000003, _FIFTH_ADDRESS_KEY)],
            [(1000000004, _FOURTH_ADDRESS_KEY), (1000000002, _SECOND_ADDRESS_KEY)],
        ),
    ),
)
async def test_postgres_required_geo_order_keeps_null_score_and_exact_address_pages(
    monkeypatch, direction, expected_first, expected_second, address_table_sql
):
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        monkeypatch.setattr(provider_list_sql, "ConnectionProxy", _PostgresGeoProxy)
        monkeypatch.setattr(
            npi_module,
            "_address_serving_table_sql",
            partial(_legacy_address_table, address_table_sql=address_table_sql),
        )
        monkeypatch.setattr(npi_module, "_plan_release_npi_scope", _empty_plan_scope)
        monkeypatch.setattr(npi_module.db, "acquire", lambda: (_ for _ in ()).throw(AssertionError("native pool used")))
        first_body = await _read_postgres_geo_page(session, direction, require_match=True)
        second_body = await _read_postgres_geo_page(
            session, direction, tuple(first_body["_custom_import_next_anchor"]), require_match=True
        )
        last_provider = second_body["items"][-1]
        exhausted_body = await _read_postgres_geo_page(
            session, direction, (str(last_provider["npi"]), last_provider["address_key"]), require_match=True
        )
        calls = session.info["geo_calls"]
    assert _provider_identities(first_body) == expected_first
    assert _provider_identities(second_body) == expected_second
    assert first_body["has_more"] is True and second_body["has_more"] is False
    assert exhausted_body["items"] == [] and exhausted_body["has_more"] is False
    assert all(page["total_count"] == 4 for page in (first_body, second_body, exhausted_body))
    providers = [*first_body["items"], *second_body["items"]]
    assert next(provider["type"] for provider in providers if provider["npi"] == 1000000004) == "secondary"
    assert providers[-1]["npi"] == 1000000002
    assert len(calls) == 3 and all("AS _geo_total" in sql for sql, _ in calls)


async def _seed_geo_projection(session):
    """Include an office inside the index bound and outside the exact radius."""
    await session.execute(
        text(
            "INSERT INTO mrf.entity_address_unified "
            "(npi,type,checksum,lat,long,address_key,location_key,address_sources) VALUES "
            "(1000000002,'primary',42,0.13,0.13,'00000000-0000-0000-0000-000000000006',"
            "'outside-radius',ARRAY['synthetic'])"
        )
    )
    await session.execute(
        text(
            "CREATE TABLE mrf.fixture_geo_projection AS "
            "SELECT a.*, Geography(ST_MakePoint(a.long,a.lat)) AS geo FROM mrf.entity_address_unified a"
        )
    )
    matches_only_bound = await session.scalar(
        text(
            "SELECT geo && _ST_Expand(Geography(ST_MakePoint(0,0)), 16093.4) "
            "AND NOT ST_DWithin(geo, Geography(ST_MakePoint(0,0)), 16093.4) "
            "FROM mrf.fixture_geo_projection WHERE location_key='outside-radius'"
        )
    )
    assert matches_only_bound is True


@pytest.mark.asyncio
@pytest.mark.parametrize("projected", (False, True), ids=("legacy", "projection"))
async def test_postgres_required_geo_order_pages_within_the_linked_plan(monkeypatch, projected):
    """Keep linked-plan counts and cursors exact on both address paths."""
    address_table = "mrf.entity_address_unified" if projected else "mrf.npi_address"
    async with transaction_session() as session:
        await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        await _seed_geo_tables(session, address_table_sql=address_table)
        if projected:
            await _seed_geo_projection(session)

            async def projection(*_args, **_kwargs):
                return ProviderGeoSearch("mrf.fixture_geo_projection")

            monkeypatch.setattr(npi_module, "request_geo_search", projection)
        await session.execute(text("CREATE TABLE mrf.fixture_plan_members (snapshot_key bigint, npi bigint)"))
        await session.execute(
            text(
                "INSERT INTO mrf.fixture_plan_members VALUES (1,1000000001),(1,1000000002),"
                "(1,1000000003),(2,1000000003),(3,1000000004),(2,NULL)"
            )
        )

        fixture_release_id = "hprelease_" + "0" * 26

        async def plan_scope(_session, release_id):
            assert release_id == fixture_release_id
            return plan_scope_query({"mrf.fixture_plan_members": {1, 2}})

        monkeypatch.setattr(provider_list_sql, "ConnectionProxy", _PostgresGeoProxy)
        monkeypatch.setattr(
            npi_module, "_address_serving_table_sql", partial(_legacy_address_table, address_table_sql=address_table)
        )
        monkeypatch.setattr(npi_module, "_plan_release_npi_scope", plan_scope)
        options_by_name = {"require_match": True, "plan_release_id": fixture_release_id}
        first = await _read_postgres_geo_page(session, "desc", **options_by_name)
        second = await _read_postgres_geo_page(
            session, "desc", tuple(first["_custom_import_next_anchor"]), **options_by_name
        )
        calls = session.info["geo_calls"]

    assert _provider_identities(first) == [(1000000003, _THIRD_ADDRESS_KEY), (1000000003, _FIFTH_ADDRESS_KEY)]
    assert _provider_identities(second) == [(1000000002, _SECOND_ADDRESS_KEY)]
    assert first["total_count"] == second["total_count"] == 3
    assert first["has_more"] is True and second["has_more"] is False
    assert len(calls) == 2
    if projected:
        assert all("FULL JOIN plan_members" in sql and "OFFSET 0" in sql for sql, _ in calls)
        assert all("EXISTS (SELECT 1 FROM plan_members)" in sql for sql, _ in calls)
    else:
        assert all("(a.npi IN (" in sql and ")) IS TRUE" in sql for sql, _ in calls)


def _wide_geo_page_statement(context, address_table_sql: str, direction: str):
    sql = (Path(__file__).parent / "fixtures" / "custom_import_provider_geo_wide_page.sql").read_text()
    return text(
        sql.format(
            address_table=address_table_sql,
            address_tiebreaker=geo_sql.nearby_row_tiebreaker(address_table_sql),
            direction=direction.upper(),
            membership_clause=(
                "\n       AND EXISTS (SELECT 1 FROM custom_import_provider_relation AS imported "
                "WHERE imported.entity_value = d.npi::text)"
                if context.require_match
                else ""
            ),
            require_match_clause="\n     WHERE imported.entity_value IS NOT NULL" if context.require_match else "",
        )
    ).bindparams(*context.compiled.typed_binds)


def _ordered_geo_payload_rows(result):
    return [
        tuple(row)
        for row in sorted(
            result.all(),
            key=lambda row: (
                row._mapping["_geo_page_position"] or 0,
                row._mapping["healthcare_provider_taxonomy_code"] or "",
            ),
        )
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
@pytest.mark.parametrize("direction", ("asc", "desc"))
@pytest.mark.parametrize("require_match", (False, True))
async def test_postgres_imported_geo_page_preserves_wide_payload(address_table_sql, direction, require_match):
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        context = _context(direction=direction, require_match=require_match)
        query = _imported_geo_query(address_table_sql=address_table_sql)
        for limit in (2, 50):
            statements = geo_sql.build_imported_geo_statements(context, replace(query, limit=limit))
            wide_result = await session.execute(
                _wide_geo_page_statement(context, address_table_sql, direction), statements.parameters
            )
            hydrated_result = await session.execute(statements.page, statements.parameters)
            assert list(hydrated_result.keys()) == list(wide_result.keys())
            assert _ordered_geo_payload_rows(hydrated_result) == _ordered_geo_payload_rows(wide_result)


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
async def test_postgres_imported_geo_without_order_preserves_empty_total_and_hydration(address_table_sql):
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        context = _context(direction=None, require_match=True)
        badge_rows = (
            values(column("entity_value", String), column("selected", Boolean))
            .data([("1000000002", True), ("1000000002", True), ("1000000003", False), (None, True)])
            .alias("badge_rows")
        )
        membership = select(badge_rows.c.entity_value).where(badge_rows.c.selected.is_(True))
        context = replace(
            context,
            prepared=replace(context.prepared, statement=membership),
            compiled=compile_npi_entity_relation(membership),
        )
        query = _imported_geo_query(address_table_sql=address_table_sql)
        statements = geo_sql.build_imported_geo_statements(context, query)
        matching_offices = (await session.execute(statements.page, statements.parameters)).all()
        assert len(matching_offices) == 1 and matching_offices[0]._mapping["npi_code"] == 1000000002
        assert matching_offices[0]._mapping["first_line"] == "1 primary Example Street"
        assert matching_offices[0]._mapping["_geo_total"] == 1
        exhausted = geo_sql.build_imported_geo_statements(
            context, replace(query, cursor_anchor=("1000000002", _SECOND_ADDRESS_KEY))
        )
        empty_rows = (await session.execute(exhausted.page, exhausted.parameters)).all()
        assert len(empty_rows) == 1 and empty_rows[0]._mapping["npi_code"] is None
        assert empty_rows[0]._mapping["_geo_total"] == 1 and empty_rows[0]._mapping["_geo_anchor_count"] == 1
        absent = geo_sql.build_imported_geo_statements(
            context, replace(query, native_parameters={"in_long": 90.0, "in_lat": 0.0, "radius": 1.0})
        )
        absent_rows = (await session.execute(absent.page, absent.parameters)).all()
        assert len(absent_rows) == 1 and absent_rows[0]._mapping["npi_code"] is None
        assert absent_rows[0]._mapping["_geo_total"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("address_table_sql", ("mrf.npi_address", "mrf.entity_address_unified"))
async def test_postgres_imported_geo_hydrates_mixed_sort_fields_across_null_cursor(address_table_sql):
    relation_queries = [
        select(
            literal(npi).label("entity_value"),
            literal(first_rank, type_=Integer()).label("sort_0"),
            literal(second_rank, type_=Integer()).label("sort_1"),
        )
        for npi, first_rank, second_rank in (("1000000002", None, 9), ("1000000003", 7, 2), ("1000000004", 7, 8))
    ]
    relation = relation_queries[0].union_all(*relation_queries[1:])
    order_terms = (
        ReadOrderTerm("synthetic_rank", "asc", "last"),
        ReadOrderTerm("synthetic_secondary_rank", "desc", "last"),
    )
    prepared = PreparedNpiEntityRelation(relation, order_terms, "a" * 64, "b" * 64)
    context = ProviderImportQuery(prepared, compile_npi_entity_relation(relation), True)
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_geo_tables(session, address_table_sql=address_table_sql)
        query = _imported_geo_query(address_table_sql=address_table_sql)
        first = geo_sql.build_imported_geo_statements(context, query)
        first_rows = (await session.execute(first.page, first.parameters)).all()
        assert list(
            dict.fromkeys(
                (geo_row._mapping["npi_code"], str(geo_row._mapping["address_key"])) for geo_row in first_rows
            )
        ) == [
            (1000000004, _FOURTH_ADDRESS_KEY),
            (1000000003, _THIRD_ADDRESS_KEY),
            (1000000003, _FIFTH_ADDRESS_KEY),
        ]
        assert [geo_row._mapping["sort_1"] for geo_row in first_rows] == [8, 8, 2, 2]
        second = geo_sql.build_imported_geo_statements(
            context, replace(query, cursor_anchor=("1000000003", _THIRD_ADDRESS_KEY))
        )
        second_rows = (await session.execute(second.page, second.parameters)).all()
        assert [(geo_row._mapping["npi_code"], str(geo_row._mapping["address_key"])) for geo_row in second_rows] == [
            (1000000003, _FIFTH_ADDRESS_KEY),
            (1000000002, _SECOND_ADDRESS_KEY),
        ]
        assert second_rows[-1]._mapping["sort_0"] is None and second_rows[-1]._mapping["sort_1"] == 9
        assert all(
            geo_row._mapping["_geo_total"] == 4 and geo_row._mapping["_geo_anchor_count"] == 1
            for geo_row in second_rows
        )


def _iter_plan_nodes(node: Mapping[str, Any]):
    yield node
    for child in node.get("Plans") or ():
        yield from _iter_plan_nodes(child)


async def _seed_bulk_boolean_geo_fixture(session) -> None:
    await _seed_geo_tables(session, address_table_sql="mrf.entity_address_unified")
    await session.execute(
        text("INSERT INTO mrf.npi (npi) SELECT 1000001000 + ordinal FROM generate_series(1, 240) AS ordinal")
    )
    await session.execute(
        text(
            "INSERT INTO mrf.entity_address_unified "
            "(npi, type, checksum, lat, long, address_key, first_line, telephone_number, location_key, address_sources) "
            "SELECT 1000001000 + ordinal, 'primary', 1000 + ordinal, "
            "       (ordinal::double precision) * 0.0001, 0, "
            "       CAST('00000000-0000-0000-0000-' || lpad(ordinal::text, 12, '0') AS uuid), "
            "       format('%s primary Example Street', ordinal), '555-0100', "
            "       format('bulk-location-%s', ordinal), ARRAY['synthetic'] "
            "  FROM generate_series(1, 240) AS ordinal"
        )
    )
    await session.execute(text("CREATE TABLE mrf.fixture_import_flags (entity_value text, flag boolean)"))
    await session.execute(
        text(
            "INSERT INTO mrf.fixture_import_flags (entity_value, flag) "
            "SELECT (1000001000 + ordinal)::text, "
            "       CASE WHEN ordinal <= 40 THEN TRUE WHEN ordinal <= 100 THEN FALSE ELSE NULL END "
            "  FROM generate_series(1, 120) AS ordinal "
            "UNION ALL "
            "SELECT (1000009000 + ordinal)::text, TRUE FROM generate_series(1, 20) AS ordinal "
            "UNION ALL SELECT NULL, TRUE"
        )
    )
    await session.execute(text("ANALYZE mrf.npi"))
    await session.execute(text("ANALYZE mrf.entity_address_unified"))
    await session.execute(text("ANALYZE mrf.fixture_import_flags"))


def _boolean_flag_import_context(*, direction: str | None, require_match: bool) -> ProviderImportQuery:
    from sqlalchemy import table

    flags = table("fixture_import_flags", column("entity_value", String), column("flag", Boolean), schema="mrf")
    if direction is None:
        relation = select(flags.c.entity_value.label("entity_value")).where(flags.c.flag.is_(True))
        order_terms: tuple[ReadOrderTerm, ...] = ()
    else:
        relation = select(flags.c.entity_value.label("entity_value"), flags.c.flag.label("sort_0"))
        order_terms = (ReadOrderTerm("synthetic_flag", direction, "last"),)
    prepared = PreparedNpiEntityRelation(relation, order_terms, "a" * 64, "b" * 64)
    return ProviderImportQuery(prepared, compile_npi_entity_relation(relation), require_match, has_native_scope=True)


async def _explain_and_fetch_page(session, statements: geo_sql.ImportedGeoStatements):
    explain_sql = text(f"EXPLAIN (ANALYZE, FORMAT JSON) {statements.page.text}").bindparams(
        *statements.page._bindparams.values()
    )
    plan_json = (await session.execute(explain_sql, statements.parameters)).scalar_one()
    plan_nodes = list(_iter_plan_nodes(plan_json[0]["Plan"]))
    rows = (await session.execute(statements.page, statements.parameters)).all()
    return plan_nodes, rows


def _assert_guarded_join_and_heapsort(plan_nodes: list[Mapping[str, Any]], *, expect_full_join: bool) -> None:
    if expect_full_join:
        full_joins = [
            node
            for node in plan_nodes
            if node.get("Node Type") in {"Hash Join", "Merge Join"} and node.get("Join Type") == "Full"
        ]
        nested_import_loops = [
            node
            for node in plan_nodes
            if node.get("Node Type") == "Nested Loop"
            and any(child.get("CTE Name") == "custom_import_provider_relation" for child in _iter_plan_nodes(node))
        ]
        assert full_joins and not nested_import_loops
    heapsorts = [
        node for node in plan_nodes if node.get("Node Type") == "Sort" and node.get("Sort Method") == "top-N heapsort"
    ]
    assert heapsorts


@pytest.mark.asyncio
async def test_postgres_geo_plan_uses_guarded_full_join_and_top_n_heapsort():
    """Required and scoped optional ordered geo queries avoid Nested Loop joins and full quicksorts."""
    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_bulk_boolean_geo_fixture(session)
        geo_query = replace(_imported_geo_query(address_table_sql="mrf.entity_address_unified"), limit=5)

        req_plan, req_rows = await _explain_and_fetch_page(
            session,
            geo_sql.build_imported_geo_statements(
                _boolean_flag_import_context(direction="desc", require_match=True), geo_query
            ),
        )
        opt_plan, opt_rows = await _explain_and_fetch_page(
            session,
            geo_sql.build_imported_geo_statements(
                _boolean_flag_import_context(direction="desc", require_match=False), geo_query
            ),
        )
        flt_plan, flt_rows = await _explain_and_fetch_page(
            session,
            geo_sql.build_imported_geo_statements(
                _boolean_flag_import_context(direction=None, require_match=True), geo_query
            ),
        )

        _assert_guarded_join_and_heapsort(req_plan, expect_full_join=True)
        _assert_guarded_join_and_heapsort(opt_plan, expect_full_join=True)
        _assert_guarded_join_and_heapsort(flt_plan, expect_full_join=False)

        expected_top_npis = [1000001001, 1000001002, 1000001003, 1000001004, 1000001005]
        assert [geo_row._mapping["npi_code"] for geo_row in req_rows[:5]] == expected_top_npis
        assert [geo_row._mapping["npi_code"] for geo_row in opt_rows[:5]] == expected_top_npis
        assert [geo_row._mapping["npi_code"] for geo_row in flt_rows[:5]] == expected_top_npis
        assert all(geo_row._mapping["sort_0"] is True for geo_row in req_rows[:5])
        assert (
            req_rows[0]._mapping["_geo_total"],
            opt_rows[0]._mapping["_geo_total"],
            flt_rows[0]._mapping["_geo_total"],
        ) == (120, 246, 40)

        page2 = geo_sql.build_imported_geo_statements(
            _boolean_flag_import_context(direction="desc", require_match=True),
            replace(
                geo_query,
                cursor_anchor=(str(req_rows[4]._mapping["npi_code"]), str(req_rows[4]._mapping["address_key"])),
            ),
        )
        page2_rows = (await session.execute(page2.page, page2.parameters)).all()
        assert [geo_row._mapping["npi_code"] for geo_row in page2_rows[:5]] == [
            1000001006,
            1000001007,
            1000001008,
            1000001009,
            1000001010,
        ]
        assert page2_rows[0]._mapping["_geo_total"] == 120 and page2_rows[0]._mapping["_geo_anchor_count"] == 1


def _dual_import_context(*, include_primary_order: bool = False, absent_false_secondary: bool = True):
    """Build a dual-import ProviderImportQuery with disjoint bind parameter prefixes."""
    from api.custom_import_provider_sql import (
        SECONDARY_ORDER_PARAMETER_PREFIX,
        ComposedOrderTerm,
        ProviderImportQuery,
        compile_npi_entity_relation,
    )
    from process.custom_import.read_core import PreparedNpiEntityRelation, ReadOrderTerm

    primary_terms = (ReadOrderTerm("score", "desc", "last"),) if include_primary_order else ()
    primary_cols = [literal("1000000001").label("entity_value")]
    if include_primary_order:
        primary_cols.append(literal(9).label("sort_0"))
    primary_stmt = select(*primary_cols).where(literal("ep-1") == literal("ep-1"))
    primary_prepared = PreparedNpiEntityRelation(primary_stmt, primary_terms, "p" * 64, "a" * 64, True)

    secondary_stmt = select(
        literal("1000000001").label("entity_value"),
        literal(True).label("sort_0"),
    ).where(literal("flag") == literal("flag"))
    secondary_defaults = (False,) if absent_false_secondary else (None,)
    secondary_prepared = PreparedNpiEntityRelation(
        secondary_stmt,
        (ReadOrderTerm("is_featured", "desc", "last"),),
        "s" * 64,
        "b" * 64,
        False,
        order_absent_defaults=secondary_defaults,
    )
    composed_terms = [ComposedOrderTerm("order_import", 0, "desc", secondary_defaults[0])]
    if include_primary_order:
        composed_terms.append(ComposedOrderTerm("primary", 0, "desc", None))
    return ProviderImportQuery(
        primary_prepared,
        compile_npi_entity_relation(primary_stmt),
        True,
        has_native_scope=True,
        secondary_prepared=secondary_prepared,
        secondary_compiled=compile_npi_entity_relation(
            secondary_stmt, parameter_prefix=SECONDARY_ORDER_PARAMETER_PREFIX
        ),
        composed_order_terms=tuple(composed_terms),
    )


def test_dual_import_geo_sql_absent_false_secondary_order_and_keyset():
    """Primary filter + secondary absent-false order composes CTEs, disjoint binds, COALESCE, and keyset."""
    import_context = _dual_import_context(include_primary_order=False, absent_false_secondary=True)
    geo_query = replace(
        _imported_geo_query(address_table_sql="mrf.entity_address_unified"),
        cursor_anchor=("1000000001", _FIRST_ADDRESS_KEY),
    )
    statements = geo_sql.build_imported_geo_statements(import_context, geo_query)
    page_sql = str(statements.page)
    assert "primary_selected_geo AS MATERIALIZED" in page_sql
    assert "custom_import_order_relation AS MATERIALIZED" in page_sql
    assert "FULL JOIN custom_import_order_relation AS order_imported" in page_sql
    assert "COALESCE(selected_geo.sort_0, FALSE) DESC, selected_geo.cursor_distance_meters ASC" in page_sql
    assert "COALESCE(selected_geo.sort_0, FALSE) < COALESCE(cursor_anchor.sort_0, FALSE)" in page_sql
    assert "_custom_import_order_entity_value IS NULL" not in page_sql
    assert "__custom_import_0" in statements.parameters
    assert "__custom_import_ord_0" in statements.parameters
    assert "primary_selected_geo.npi_code" in str(geo_sql.primary_selected_geo_entity_scope())


def test_dual_import_geo_sql_mixed_primary_and_nullable_secondary_order():
    """Mixed primary + secondary order terms alias primary sort slots and guard nullable sources."""
    import_context = _dual_import_context(include_primary_order=True, absent_false_secondary=False)
    statements = geo_sql.build_imported_geo_statements(
        import_context, _imported_geo_query(address_table_sql="mrf.entity_address_unified")
    )
    page_sql = str(statements.page)
    assert "imported.sort_0 AS _primary_sort_0" in page_sql
    assert "primary_selected_geo._primary_sort_0 AS sort_1" in page_sql
    assert "order_imported.sort_0 AS sort_0" in page_sql
    assert (
        "(selected_geo._custom_import_order_entity_value IS NULL) ASC, selected_geo.sort_0 DESC NULLS LAST" in page_sql
    )
    assert "(selected_geo._custom_import_entity_value IS NULL) ASC, selected_geo.sort_1 DESC NULLS LAST" in page_sql


def _synthetic_prefilter_context(*, direction: str | None = None, matched_npis: tuple[int, ...] = (1000001001,)):
    """Build a synthetic ProviderImportQuery carrying compiled prefilter statements."""
    from sqlalchemy import BigInteger, cast, table

    from api.custom_import_provider_sql import compile_npi_entity_prefilter
    from process.custom_import.read_core import NpiEntityPrefilter

    entity_rows = values(
        column("entity_binding_id", BigInteger),
        column("canonical_value", String),
        name="synthetic_bindings",
    ).data([(index + 1, str(npi)) for index, npi in enumerate(matched_npis)])
    binding_rows_stmt = select(entity_rows.c.entity_binding_id.label("entity_binding_id"))
    binding_ref = table("_import_prefilter_bindings", column("entity_binding_id", BigInteger))
    entity_lookup_stmt = select(cast(entity_rows.c.canonical_value, BigInteger).label("npi")).select_from(
        binding_ref.join(entity_rows, entity_rows.c.entity_binding_id == binding_ref.c.entity_binding_id)
    )
    prefilter = NpiEntityPrefilter(binding_rows_stmt, entity_lookup_stmt)
    if direction is None:
        rel_rows = values(column("entity_value", String), name="synthetic_import").data(
            [(str(npi),) for npi in matched_npis]
        )
        relation = select(rel_rows.c.entity_value)
        order_terms: tuple[ReadOrderTerm, ...] = ()
    else:
        rel_rows = values(column("entity_value", String), column("sort_0", Integer), name="synthetic_import").data(
            [(str(npi), len(matched_npis) - idx) for idx, npi in enumerate(matched_npis)]
        )
        relation = select(rel_rows.c.entity_value, rel_rows.c.sort_0)
        order_terms = (ReadOrderTerm("synthetic_score", direction, "last"),)
    prepared = PreparedNpiEntityRelation(relation, order_terms, "p" * 64, "a" * 64, True, prefilter=prefilter)
    return ProviderImportQuery(
        prepared,
        compile_npi_entity_relation(relation),
        True,
        has_native_scope=True,
        prefilter_compiled=compile_npi_entity_prefilter(prefilter),
    )


def _projected_geo_nearby(*, use_office_identity: bool = True, min_score: int = 45, use_taxonomy: bool = False):
    return geo_sql.NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause=f"\n          AND a.address_score >= {min_score}",
        ilike_clause="",
        use_taxonomy_filter=use_taxonomy,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="AND a.type IN ('primary', 'practice', 'site', 'secondary')",
        search_table_sql="mrf.synthetic_geo_projection",
        search_provider_facts=True,
        search_has_entity_type_code=True,
        search_has_address_score=True,
        search_has_npi_index=True,
        search_has_zip5_valid=True,
        search_has_office_key=True,
        use_office_identity=use_office_identity,
    )


def test_imported_geo_prefilter_activates_only_on_covering_def45_projection():
    """Bounded import-first prefilter activates only when covering NPI index can execute index-only."""
    ctx = _synthetic_prefilter_context(matched_npis=(1000001001, 1000001002))
    eligible = geo_sql.build_imported_geo_statements(
        ctx,
        geo_sql.ImportedGeoQuery(
            nearby=_projected_geo_nearby(use_office_identity=True, min_score=45, use_taxonomy=False),
            native_parameters={"in_lat": 40.7128, "in_long": -74.006, "radius": 25.0},
            limit=10,
            cursor_anchor=None,
        ),
    )
    sql = str(eligible.page)
    assert "_import_prefilter_rows AS MATERIALIZED (" in sql
    assert "_import_prefilter_bindings AS MATERIALIZED (" in sql
    assert "_import_prefilter_npis AS MATERIALIZED (" in sql
    assert "CROSS JOIN LATERAL (" in sql and "a.address_score >= 45" in sql
    assert "__custom_import_geo_bbox_min_lat" in eligible.parameters
    assert "__custom_import_pre_0" in eligible.parameters
    # Office collapse is deferred until after custom_import_provider_relation.
    before_import, after_import = sql.split("custom_import_provider_relation AS MATERIALIZED (", 1)
    assert "SELECT DISTINCT ON" not in before_import
    assert "PARTITION BY a.npi_code, a._geo_office_key" in after_import

    # Non-covering taxonomy filter, low address_score, missing npi index, and radius=0 all disable prefilter.
    for variant, radius in (
        (_projected_geo_nearby(min_score=0), 25.0),
        (_projected_geo_nearby(use_taxonomy=True), 25.0),
        (replace(_projected_geo_nearby(), search_has_npi_index=False), 25.0),
        (replace(_projected_geo_nearby(), ilike_clause="\n AND d.provider_last_name ILIKE :q"), 25.0),
        (_projected_geo_nearby(), 0.0),
    ):
        stmts = geo_sql.build_imported_geo_statements(
            ctx,
            geo_sql.ImportedGeoQuery(
                nearby=variant,
                native_parameters={"in_lat": 40.7128, "in_long": -74.006, "radius": radius},
                limit=10,
                cursor_anchor=None,
            ),
        )
        assert "_import_prefilter_rows" not in str(stmts.page)
        assert "__custom_import_geo_bbox_min_lat" not in stmts.parameters
        assert "__custom_import_pre_0" not in stmts.parameters


async def _create_projected_parity_tables(session) -> None:
    """Create minimal synthetic projected geo table and indexes for parity execution."""
    await _seed_geo_tables(session, address_table_sql="mrf.entity_address_unified")
    await session.execute(
        text(
            "CREATE TABLE mrf.synthetic_geo_proj ("
            "npi bigint NOT NULL, address_key uuid NOT NULL, location_key text NOT NULL, type text NOT NULL, "
            "zip5 text, zip5_valid boolean NOT NULL DEFAULT TRUE, state_name text, lat double precision NOT NULL, "
            "long double precision NOT NULL, address_precision text NOT NULL DEFAULT 'rooftop', "
            "shares_identity boolean NOT NULL DEFAULT FALSE, entity_type_code integer NOT NULL DEFAULT 1, "
            "address_score integer NOT NULL DEFAULT 80, office_key uuid NOT NULL, "
            "shares_office boolean NOT NULL DEFAULT FALSE, geo geography(Point, 4326) NOT NULL)"
        )
    )
    await session.execute(
        text("CREATE INDEX synthetic_geo_proj_npi_def45 ON mrf.synthetic_geo_proj (npi) WHERE address_score >= 45")
    )
    await session.execute(
        text(
            "CREATE INDEX synthetic_geo_proj_geo_def45 ON mrf.synthetic_geo_proj USING gist (geo)"
            " WHERE address_score >= 45"
        )
    )


async def _seed_projected_parity_fixture(session) -> None:
    """Seed minimal synthetic projected geo and unified address rows for parity execution."""
    await _create_projected_parity_tables(session)
    office_a, office_b, alt_key = _FIRST_ADDRESS_KEY, _SECOND_ADDRESS_KEY, _THIRD_ADDRESS_KEY
    seed_rows = (
        (1000001001, office_a, "loc-1a", "secondary", 40.7130, -74.0060, 60, office_a, True, 101),
        (1000001001, alt_key, "loc-1b", "primary", 40.7140, -74.0060, 95, office_a, True, 102),
        (1000001001, office_b, "loc-1c", "practice", 40.7200, -74.0060, 85, office_b, False, 103),
        (1000001002, office_a, "loc-2a", "primary", 40.7135, -74.0055, 90, office_a, False, 104),
        (1000001003, office_a, "loc-3a", "primary", 34.0522, -118.2437, 90, office_a, False, 105),
        (1000001099, office_a, "loc-99a", "primary", 40.7129, -74.0060, 95, office_a, False, 106),
        (1000001098, office_b, "loc-98a", "primary", 40.7131, -74.0060, 95, office_b, False, 107),
    )
    for npi_val, ak, lk, rtype, lat, lon, score, okey, shared, checksum in seed_rows:
        row_params_by_name = {
            "npi": npi_val,
            "ak": ak,
            "lk": lk,
            "rtype": rtype,
            "lat": lat,
            "lon": lon,
            "score": score,
            "okey": okey,
            "shared": shared,
            "checksum": checksum,
        }
        await session.execute(
            text("INSERT INTO mrf.npi (npi) VALUES (:npi) ON CONFLICT (npi) DO NOTHING"), {"npi": npi_val}
        )
        await session.execute(
            text(
                "INSERT INTO mrf.synthetic_geo_proj "
                "(npi, address_key, location_key, type, lat, long, address_score, office_key, shares_office, geo) "
                "VALUES (:npi, CAST(:ak AS uuid), :lk, :rtype, :lat, :lon, :score, CAST(:okey AS uuid), :shared, "
                "Geography(ST_MakePoint(:lon, :lat)))"
            ),
            row_params_by_name,
        )
        await session.execute(
            text(
                "INSERT INTO mrf.entity_address_unified "
                "(npi, type, checksum, lat, long, address_key, first_line, telephone_number, location_key, address_sources) "
                "VALUES (:npi, :rtype, :checksum, :lat, :lon, CAST(:ak AS uuid), "
                "'100 Example Ave', '555-0100', :lk, ARRAY['synthetic'])"
            ),
            row_params_by_name,
        )


def _parity_signature(rows: Sequence[Any]) -> list[tuple[Any, ...]]:
    return [
        (
            r._mapping["npi_code"],
            str(r._mapping["address_key"]),
            str(r._mapping["distance"]),
            r._mapping.get("_geo_total"),
            str(r._mapping.get("_geo_office_key")),
            r._mapping.get("_geo_shares_office"),
        )
        for r in rows
    ]


def _parity_geo_query(*, use_office_identity: bool) -> geo_sql.ImportedGeoQuery:
    nearby = replace(
        _projected_geo_nearby(use_office_identity=use_office_identity, min_score=45),
        address_table_sql="mrf.entity_address_unified",
        search_table_sql="mrf.synthetic_geo_proj",
    )
    native_params_by_name = {"in_lat": 40.7128, "in_long": -74.006, "radius": 25.0}
    return geo_sql.ImportedGeoQuery(nearby, native_params_by_name, limit=10, cursor_anchor=None)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_office_identity", (True, False))
@pytest.mark.parametrize("direction", (None, "desc"))
async def test_postgres_precollapse_and_import_prefilter_parity(monkeypatch, use_office_identity, direction):
    """Pre-collapse filtering and adaptive import-first prefilter match full-collapse results bit-for-bit."""
    from api import provider_geo_import_sql as import_sql

    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_projected_parity_fixture(session)
        geo_query = _parity_geo_query(use_office_identity=use_office_identity)
        ctx_prefilter = _synthetic_prefilter_context(
            direction=direction, matched_npis=(1000001001, 1000001002, 1000001003)
        )
        ctx_no_prefilter = replace(ctx_prefilter, prefilter_compiled=None)

        monkeypatch.setattr(geo_sql, "should_defer_geo_collapse", lambda _c, _n: False)
        baseline_stmts = geo_sql.build_imported_geo_statements(ctx_no_prefilter, geo_query)
        expected = _parity_signature((await session.execute(baseline_stmts.page, baseline_stmts.parameters)).all())
        assert len(expected) == (3 if use_office_identity else 4)

        monkeypatch.setattr(geo_sql, "should_defer_geo_collapse", import_sql.should_defer_geo_collapse)
        precollapse_stmts = geo_sql.build_imported_geo_statements(ctx_no_prefilter, geo_query)
        assert (
            _parity_signature((await session.execute(precollapse_stmts.page, precollapse_stmts.parameters)).all())
            == expected
        )

        fast_plan, fast_rows = await _explain_and_fetch_page(
            session, geo_sql.build_imported_geo_statements(ctx_prefilter, geo_query)
        )
        assert _parity_signature(fast_rows) == expected
        assert any(n.get("Actual Loops", 0) > 0 for n in fast_plan if n.get("CTE Name") == "_import_prefilter_npis")

        monkeypatch.setattr(import_sql, "_IMPORT_PREFILTER_MAX_NPIS", 1)
        overcap_plan, overcap_rows = await _explain_and_fetch_page(
            session, geo_sql.build_imported_geo_statements(ctx_prefilter, geo_query)
        )
        assert _parity_signature(overcap_rows) == expected
        assert all(n.get("Actual Loops", 0) == 0 for n in overcap_plan if n.get("CTE Name") == "_import_prefilter_npis")

        monkeypatch.setattr(import_sql, "_IMPORT_PREFILTER_MAX_NPIS", 35_000)
        anchor = (str(fast_rows[0]._mapping["npi_code"]), str(fast_rows[0]._mapping["address_key"]))
        page2_stmts = geo_sql.build_imported_geo_statements(
            ctx_prefilter, replace(geo_query, limit=2, cursor_anchor=anchor)
        )
        page2_rows = (await session.execute(page2_stmts.page, page2_stmts.parameters)).all()
        assert _parity_signature(page2_rows) == expected[1:] and page2_rows[0]._mapping["_geo_anchor_count"] == 1

        empty_stmts = geo_sql.build_imported_geo_statements(
            _synthetic_prefilter_context(direction=direction, matched_npis=(1000009999,)), geo_query
        )
        empty_rows = (await session.execute(empty_stmts.page, empty_stmts.parameters)).all()
        assert (
            len(empty_rows) == 1
            and empty_rows[0]._mapping["npi_code"] is None
            and empty_rows[0]._mapping["_geo_total"] == 0
        )


def _dual_prefilter_parity_context() -> ProviderImportQuery:
    from api.custom_import_provider_sql import SECONDARY_ORDER_PARAMETER_PREFIX, ComposedOrderTerm

    base_primary = _synthetic_prefilter_context(direction=None, matched_npis=(1000001001, 1000001002, 1000001003))
    secondary_stmt = select(literal("1000001002").label("entity_value"), literal(True).label("sort_0"))
    secondary_prepared = PreparedNpiEntityRelation(
        secondary_stmt,
        (ReadOrderTerm("is_featured", "desc", "last"),),
        "s" * 64,
        "b" * 64,
        False,
        order_absent_defaults=(False,),
    )
    return ProviderImportQuery(
        base_primary.prepared,
        base_primary.compiled,
        True,
        has_native_scope=True,
        secondary_prepared=secondary_prepared,
        secondary_compiled=compile_npi_entity_relation(
            secondary_stmt, parameter_prefix=SECONDARY_ORDER_PARAMETER_PREFIX
        ),
        composed_order_terms=(ComposedOrderTerm("order_import", 0, "desc", False),),
        prefilter_compiled=base_primary.prefilter_compiled,
    )


@pytest.mark.asyncio
async def test_postgres_dual_import_precollapse_and_prefilter_parity(monkeypatch):
    """Dual-import primary filter + absent-false secondary sort matches full-collapse parity under prefilter."""
    from api import provider_geo_import_sql as import_sql

    async with transaction_session() as session:
        try:
            await session.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
        except DBAPIError:
            pytest.skip("PostGIS is unavailable for the native geo execution proof")
        await _seed_projected_parity_fixture(session)
        geo_query = _parity_geo_query(use_office_identity=True)
        dual_ctx = _dual_prefilter_parity_context()

        monkeypatch.setattr(geo_sql, "should_defer_geo_collapse", lambda _c, _n: False)
        baseline_stmts = geo_sql.build_imported_geo_statements(replace(dual_ctx, prefilter_compiled=None), geo_query)
        baseline_rows = (await session.execute(baseline_stmts.page, baseline_stmts.parameters)).all()

        monkeypatch.setattr(geo_sql, "should_defer_geo_collapse", import_sql.should_defer_geo_collapse)
        fast_stmts = geo_sql.build_imported_geo_statements(dual_ctx, geo_query)
        fast_rows = (await session.execute(fast_stmts.page, fast_stmts.parameters)).all()

        assert [
            (
                geo_row._mapping["npi_code"],
                str(geo_row._mapping["address_key"]),
                geo_row._mapping.get("sort_0"),
                geo_row._mapping["_geo_total"],
            )
            for geo_row in fast_rows
        ] == [
            (
                geo_row._mapping["npi_code"],
                str(geo_row._mapping["address_key"]),
                geo_row._mapping.get("sort_0"),
                geo_row._mapping["_geo_total"],
            )
            for geo_row in baseline_rows
        ]
        assert fast_rows[0]._mapping["npi_code"] == 1000001002 and fast_rows[0]._mapping["sort_0"] is True
        assert fast_rows[0]._mapping["_geo_total"] == 3
