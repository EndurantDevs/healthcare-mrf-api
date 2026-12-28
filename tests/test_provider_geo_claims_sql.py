# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and SQL contract tests for projected claims-code geo search."""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

from api.endpoint import npi
from api.provider_geo_claims_sql import (
    DEFAULT_CLAIMS_CAPABILITIES,
    attach_claims_scope_to_nearby,
    build_claims_scope_cte,
    build_nearby_claims_geo_scope,
    nearby_claims_code_filters,
    resolve_claims_capabilities,
    rewrite_projected_claims_clause,
    strip_claims_clauses,
)
from api.provider_geo_import_sql import PrefilterSourceSpec, resolve_import_prefilter_plan
from api.provider_geo_search import ProviderGeoSearch, prepare_nearby_projection_filters
from api.provider_geo_sql import (
    NearbySqlQuery,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
    build_nearby_page_edge_sql,
    nearby_extra_clauses,
)

pytestmark = pytest.mark.provider_geo_search

_FULL_CAPS = {
    "npi_procedures_array_available": True,
    "npi_medications_array_available": True,
    "pricing_provider_procedure_available": True,
    "pricing_provider_prescription_available": True,
}


def _claims_nearby(**options) -> NearbySqlQuery:
    procedure_codes = options.get("procedure_codes", (1654637488,))
    medication_codes = options.get("medication_codes", ())
    filter_year = options.get("filter_year", 2024)
    caps = options.get("capabilities_by_name") or _FULL_CAPS
    extra_terms = options.get("extra_terms", ())
    plan_member_sql = options.get("plan_member_sql")
    use_office = bool(options.get("use_office_identity", False))
    claims_clauses, _params = nearby_claims_code_filters(
        procedure_codes=procedure_codes,
        medication_codes=medication_codes,
        filter_year=filter_year,
        capabilities_by_name=caps,
        is_verified_reader=False,
    )
    claims_scope = build_nearby_claims_geo_scope(
        procedure_codes=procedure_codes,
        medication_codes=medication_codes,
        filter_year=filter_year,
        capabilities_by_name=caps,
        is_verified_reader=False,
        address_table_sql="mrf.entity_address_unified",
        is_unified_geo=True,
    )
    filters = [*extra_terms, *claims_clauses, f"a.confidence_score >= {options.get('min_score', 45)}"]
    extra_clause, _legacy = nearby_extra_clauses(filters, plan_member_sql, len(extra_terms))
    return NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause=extra_clause,
        ilike_clause=options.get("ilike_clause", ""),
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql='"mrf".provider_geo_search_g64',
        search_provider_facts=True,
        search_has_entity_type_code=bool(options.get("has_entity_type_code", True)),
        search_has_address_score=True,
        search_has_npi_index=bool(options.get("has_npi_index", True)),
        search_has_zip5_valid=True,
        search_has_office_key=use_office,
        use_office_identity=use_office,
        plan_member_sql=plan_member_sql,
        claims_scope=claims_scope,
        include_total=bool(options.get("include_total", True)),
    )


def test_build_claims_geo_scope_rejects_unsupported_inputs():
    """Return None when unified addresses or required pricing tables are absent."""
    rejected_cases = (
        ((), (), _FULL_CAPS, "mrf.entity_address_unified", True),
        ((1001,), (), _FULL_CAPS, "mrf.npi_address", False),
        (
            (1001,),
            (),
            {**_FULL_CAPS, "pricing_provider_procedure_available": False},
            "mrf.entity_address_unified",
            True,
        ),
        (
            (),
            (2001,),
            {**_FULL_CAPS, "pricing_provider_prescription_available": False},
            "mrf.entity_address_unified",
            True,
        ),
    )
    for proc_codes, med_codes, caps, table_sql, is_unified in rejected_cases:
        assert (
            build_nearby_claims_geo_scope(
                procedure_codes=proc_codes,
                medication_codes=med_codes,
                filter_year=2024,
                capabilities_by_name=caps,
                is_verified_reader=False,
                address_table_sql=table_sql,
                is_unified_geo=is_unified,
            )
            is None
        )


def test_build_claims_geo_scope_verified_relations_and_attach_guards():
    """Qualify verified reader relations and guard attach_claims_scope_to_nearby edge branches."""
    verified_scope = build_nearby_claims_geo_scope(
        procedure_codes=(1001,),
        medication_codes=(2001,),
        filter_year=None,
        capabilities_by_name=_FULL_CAPS,
        is_verified_reader=True,
        address_table_sql="mrf.entity_address_unified",
        is_unified_geo=True,
    )
    assert verified_scope is not None and verified_scope.has_array_fallback is True
    assert '"mrf"."pricing_provider_procedure"' in verified_scope.terms[0].table_relation
    assert '"mrf"."pricing_provider_prescription"' in verified_scope.terms[1].table_relation
    assert "pp.year" not in verified_scope.terms[0].projected_clause
    assert "pr.year" not in verified_scope.terms[1].projected_clause

    base = _claims_nearby()
    net_scoped = replace(base, search_provider_facts=False, claims_scope=None)
    assert attach_claims_scope_to_nearby(net_scoped, None, verified_scope) is net_scoped
    unprojected_bad_col = replace(
        base,
        search_table_sql=None,
        search_provider_facts=False,
        claims_scope=None,
        extra_clause="\n          AND a.unknown_column = 1",
    )
    projection = ProviderGeoSearch('"mrf".provider_geo_search_g64')
    assert attach_claims_scope_to_nearby(unprojected_bad_col, projection, verified_scope) is unprojected_bad_col


@pytest.mark.asyncio
async def test_resolve_claims_capabilities_handles_session_and_defaults():
    """Dispatch session-aware capability lookup or return defaults when no codes are requested."""
    observed_calls: list[object] = []

    async def _fake_resolve(**kwargs):
        observed_calls.append(kwargs)
        return dict(_FULL_CAPS)

    assert await resolve_claims_capabilities(None, has_codes=False, resolve_fn=_fake_resolve) == dict(
        DEFAULT_CLAIMS_CAPABILITIES
    )
    assert observed_calls == []
    assert await resolve_claims_capabilities("fake-session", has_codes=True, resolve_fn=_fake_resolve) == _FULL_CAPS
    assert await resolve_claims_capabilities(None, has_codes=True, resolve_fn=_fake_resolve) == _FULL_CAPS
    assert observed_calls == [{"session": "fake-session"}, {}]


def test_claims_clause_rewrite_and_strip_preserve_cursor_extra_clause():
    """Rewrite claims clauses only on search_extra_clause while keeping raw extra_clause intact."""
    nearby = _claims_nearby(procedure_codes=(1654637488,), medication_codes=(1003287471,))
    assert "a.procedures_array @> ARRAY[:procedure_code_0]::INTEGER[]" in nearby.extra_clause
    assert "a.medications_array @> ARRAY[:medication_code_0]::INTEGER[]" in nearby.extra_clause
    assert "a.procedures_array" not in nearby.search_extra_clause
    assert "claims_address.location_key = a.location_key" in nearby.search_extra_clause
    assert rewrite_projected_claims_clause("AND a.state_name = :state", None) == "AND a.state_name = :state"
    assert strip_claims_clauses("", nearby.claims_scope) == ("", False)

    stripped, was_stripped = strip_claims_clauses(nearby.search_extra_clause, nearby.claims_scope)
    assert was_stripped is True and "claims_address" not in stripped and "a.address_score >= 45" in stripped

    exact_stripped, exact_ok = strip_claims_clauses(nearby.extra_clause, nearby.claims_scope)
    assert exact_ok is True and "procedures_array" not in exact_stripped

    compact_clause = (
        "\n AND "
        + nearby.claims_scope.terms[0].projected_clause
        + "\n AND "
        + nearby.claims_scope.terms[1].projected_clause
    )
    assert strip_claims_clauses(compact_clause, nearby.claims_scope) == ("", True)

    partial_clause = "\n AND " + nearby.claims_scope.terms[0].projected_clause
    assert strip_claims_clauses(partial_clause, nearby.claims_scope) == (partial_clause, False)


def test_prepare_nearby_projection_filters_accepts_claims_scope():
    """Claims scope enables provider_geo_search in prepare_nearby_projection_filters."""
    claims_clauses, _ = nearby_claims_code_filters(
        procedure_codes=(1654637488,),
        medication_codes=(),
        filter_year=2024,
        capabilities_by_name=_FULL_CAPS,
        is_verified_reader=False,
    )
    claims_scope = build_nearby_claims_geo_scope(
        procedure_codes=(1654637488,),
        medication_codes=(),
        filter_year=2024,
        capabilities_by_name=_FULL_CAPS,
        is_verified_reader=False,
        address_table_sql="mrf.entity_address_unified",
        is_unified_geo=True,
    )
    pre_extra, _ = nearby_extra_clauses(claims_clauses, None, 0)
    projection = ProviderGeoSearch('"mrf".provider_geo_search_g64', has_source_count=True)
    extra_filters = list(claims_clauses)
    has_net, has_prov, shift = prepare_nearby_projection_filters(
        extra_filters,
        "mrf.entity_address_unified",
        projection,
        {
            "minimum": 2,
            "pre_extra_clause": pre_extra,
            "ilike_clause": "",
            "is_unified_geo": True,
            "claims_scope": claims_scope,
        },
        {"scoped_relation": lambda *_args: None, "has_network_source_count": lambda: False},
    )
    assert (has_net, has_prov, shift) == (False, True, 1)
    assert extra_filters[0] == "a.source_count >= 2"


def test_claims_sql_shapes_cover_page_count_and_cursor():
    """Verify adaptive NPI lookup, FULL JOIN, deferred year short-circuit, and edge/cursor SQL."""
    nearby = _claims_nearby(
        procedure_codes=(1654637488, 101016253),
        extra_terms=("d.entity_type_code = :entity_type_code",),
    )
    count_sql = build_native_nearby_count_sql(nearby)
    page_sql = build_native_nearby_sql(nearby, use_search_page=True)
    uncounted_sql = build_native_nearby_sql(replace(nearby, include_total=False), use_search_page=True)
    cursor_sql = build_native_nearby_sql(nearby, cursor_clause="\n AND a.cursor_distance_meters > :cursor")
    edge_sql = build_nearby_page_edge_sql(nearby)

    for sql in (count_sql, page_sql, uncounted_sql, cursor_sql):
        assert "_claims_table_0 AS MATERIALIZED (" in sql
        assert "JOIN _claims_term_1 AS _ct1 ON _ct1.npi = _ct0.npi" in sql
        assert "claims_members AS MATERIALIZED (" in sql
        assert "CROSS JOIN LATERAL (" in sql and "WHERE a.npi = named.npi" in sql
        assert "FULL JOIN claims_members" in sql and "a._claims_in_filter_year OR (" in sql
        assert "claims_address.location_key = a.location_key" in sql
        assert "a.entity_type_code = :entity_type_code" in sql

    assert "AS _geo_total" in page_sql and "AS _geo_total" not in uncounted_sql
    assert "JOIN claims_members AS _claims_scope ON _claims_scope.npi = a.npi" in edge_sql
    assert "_claims_scope._claims_in_filter_year" in edge_sql and "a._claims_in_filter_year" not in edge_sql


def test_claims_low_score_and_plan_name_intersections():
    """Disable partial npi_def45 lookups below score 45 and intersect plan + name inside claims_members."""
    low_score_count = build_native_nearby_count_sql(_claims_nearby(min_score=0))
    assert "claims_members AS MATERIALIZED (" in low_score_count
    assert "CROSS JOIN LATERAL (" not in low_score_count
    assert "WHERE EXISTS (SELECT 1 FROM claims_members)" in low_score_count

    plan_and_name = _claims_nearby(
        plan_member_sql="SELECT npi FROM mrf.fixture_plan_members",
        ilike_clause="\n AND LOWER(COALESCE(d.provider_last_name, '')) LIKE :q",
        use_office_identity=True,
    )
    cte_sql, scope_name, deferred = build_claims_scope_cte(
        plan_and_name.claims_scope,
        plan_member_sql=plan_and_name.plan_member_sql,
        ilike_clause=plan_and_name.ilike_clause,
        can_materialize_name=True,
    )
    assert scope_name == "claims_members"
    assert "FROM (SELECT npi FROM mrf.fixture_plan_members) AS _plan_scope" in cte_sql
    assert "JOIN mrf.npi AS d ON d.npi = _ct0.npi" in cte_sql
    assert "a._claims_in_filter_year OR (" in deferred
    office_page_sql = build_native_nearby_sql(plan_and_name, use_search_page=True)
    assert "a.office_key" in office_page_sql and "claims_members AS MATERIALIZED (" in office_page_sql


def test_import_prefilter_skips_when_claims_scope_active():
    """Custom-import prefilter yields cleanly to claims_scope FULL JOIN prefiltering."""
    nearby = _claims_nearby()
    fake_import = SimpleNamespace(prefilter_compiled=object(), require_match=True, exclude_match=False)
    source_spec = PrefilterSourceSpec(
        plan_member_sql=None,
        deferred_provider_sql="",
        npi_column="a.npi",
        geo_source=f"{nearby.search_table_sql} AS a",
        filters="",
        raw_projection="a.npi AS npi_code",
    )
    assert (
        resolve_import_prefilter_plan(
            fake_import, nearby, {"in_lat": 41.8785, "in_long": -87.6298, "radius": 25.0}, source_spec
        )
        is None
    )


@pytest.mark.asyncio
async def test_claims_page_reuses_carried_geo_total_without_second_count_query(monkeypatch):
    """When claims geo page 1 returns rows with _geo_total, skip fetch_exact_total."""
    from tests.test_provider_geo_search import _install_claims_projection_fakes

    carried_row = SimpleNamespace(
        _mapping={"npi_code": 1000000001, "address_key": "ak-1", "cursor_distance_meters": 10.0, "_geo_total": 7}
    )
    statements, bitmap_flags = _install_claims_projection_fakes(
        monkeypatch, has_arrays=True, has_tables=True, page_rows=[carried_row]
    )
    reply = await npi.get_near_npi(
        SimpleNamespace(
            args={
                "lat": "41.8785",
                "long": "-87.6298",
                "radius": "25",
                "procedure_codes": "1654637488",
                "year": "2024",
                "entity_type_code": "1",
                "include_total": "1",
                "limit": "10",
            },
            app=SimpleNamespace(),
        )
    )
    body = json.loads(reply.body)
    assert body["total_count"] == 7 and [entry["npi"] for entry in body["items"]] == [1000000001]
    assert bitmap_flags == [False]
    assert not [sql for sql in statements if "AS total_count" in sql]
    assert "claims_members AS MATERIALIZED (" in statements[0]
