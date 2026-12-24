# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused SQL and caching invariants for geo, list, provider-only, site, and catalog reads."""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.endpoint import network_catalog, site_intelligence
from api.provider_geo_sql import (
    NearbySqlQuery,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
    build_nearby_page_edge_sql,
)
from api.provider_list_sql import _provider_plan_network_prefix_page
from process import network_provider_only_projection as projection
from process import network_published_api_pin as published_pin
from process import registry_effective_network_catalog as effective_catalog
from tests.test_network_published_api_pin import published_entry as published_entry


def _network_geo_query(*, extra_clause: str = "", ilike_clause: str = "", primary_only: bool = True) -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions="code = ANY(:codes)",
        extra_clause=extra_clause,
        ilike_clause=ilike_clause,
        use_taxonomy_filter=True,
        primary_only=primary_only,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql='(SELECT * FROM ONLY "network_candidate_1".network_geo_search WHERE canonical_network_ids && CAST(:_canonical_network_ids AS INTEGER[]))',
        search_provider_facts=False,
    )


def test_network_geo_count_defers_entity_type_and_primary_taxonomy_per_npi():
    nearby = _network_geo_query(
        extra_clause="\n          AND a.state_name = :state\n          AND d.entity_type_code = :entity_type_code",
        ilike_clause="\n            AND d.provider_last_name ILIKE :q",
    )
    trigram_sql = build_native_nearby_count_sql(nearby)
    assert "WITH matched_npis AS MATERIALIZED" in trigram_sql
    assert "d.entity_type_code = :entity_type_code" in trigram_sql
    assert "d.provider_last_name ILIKE :q" in trigram_sql
    assert "LIMIT 5001" in trigram_sql
    assert "over_nearby_npis" in trigram_sql and "over_verified" in trigram_sql

    sql = build_native_nearby_count_sql(replace(nearby, name_has_trigram=False))
    inner, outer = sql.split("\nSELECT COALESCE(sum(nearby_npis.office_count), 0)::bigint AS total_count")
    assert "WITH nearby_npis AS MATERIALIZED" in inner
    assert "COUNT(DISTINCT a.address_key) AS office_count" in inner
    assert "GROUP BY a.npi" in inner
    assert "JOIN mrf.npi" not in inner
    assert "d.entity_type_code" not in inner
    assert "d.provider_last_name" not in inner
    assert "provider_taxonomy" not in inner
    assert "EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = nearby_npis.npi" in outer
    assert "d.entity_type_code = :entity_type_code" in outer
    assert "d.provider_last_name ILIKE :q" in outer
    assert "provider_taxonomy.npi = nearby_npis.npi" in outer


def test_network_geo_cursor_page_defers_provider_probes():
    nearby = _network_geo_query(
        extra_clause="\n          AND d.entity_type_code = :entity_type_code",
        primary_only=True,
    )
    cursor_clause = "\n       AND (a.cursor_distance_meters, a.npi_code, a.address_key) > (:cursor_distance_meters, :cursor_npi, :cursor_address_key)"
    sql = build_native_nearby_sql(nearby, cursor_clause=cursor_clause)
    eligible, page_part = sql.split("page_geo AS MATERIALIZED (")
    assert "JOIN mrf.npi" not in eligible
    assert "provider_taxonomy" not in eligible
    assert "d.entity_type_code" not in eligible
    assert "OFFSET 0" in page_part
    assert page_part.index("OFFSET 0") < page_part.index(
        "EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = ordered.npi_code"
    )
    assert page_part.index("d.entity_type_code = :entity_type_code") < page_part.index("LIMIT :limit")
    assert page_part.index("provider_taxonomy.npi = ordered.npi_code") < page_part.index("LIMIT :limit")


def test_fallback_first_page_narrows_before_hydration():
    nearby = replace(
        _network_geo_query(extra_clause="\n          AND d.entity_type_code = :entity_type_code"),
        search_table_sql=None,
    )
    sql = build_native_nearby_sql(nearby)
    page_cte, hydrate_cte = sql.split("sub_s AS MATERIALIZED (")
    assert "WITH page_geo AS MATERIALIZED" in page_cte
    assert "ST_Distance(" not in page_cte
    assert "a.*," not in page_cte
    assert "JOIN mrf.npi" not in page_cte
    assert (
        "EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = a.npi AND d.entity_type_code = :entity_type_code)" in page_cte
    )
    assert "LIMIT :limit" in page_cte
    assert "ST_Distance(" in hydrate_cte
    assert "JOIN mrf.npi AS d ON d.npi = page_geo.npi_code" in hydrate_cte


def test_page_edge_sql_uses_provider_exists_on_network_geo():
    nearby = _network_geo_query(extra_clause="\n          AND d.entity_type_code = :entity_type_code")
    sql = build_nearby_page_edge_sql(nearby)
    assert "JOIN mrf.npi" not in sql
    assert "EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = a.npi AND d.entity_type_code = :entity_type_code)" in sql


def test_plan_network_prefix_page_bounds_nationwide_pages():
    clauses = [
        "c.type IN ('primary', 'secondary', 'practice', 'site')",
        "plans_network_array && :plan_network_array",
    ]
    wrap = _provider_plan_network_prefix_page(
        "mrf.entity_address_unified",
        {"plan_network": "123"},
        clauses,
        20,
        is_plain=True,
    )
    assert wrap is not None
    wrapped_sql = wrap(
        "SELECT npi FROM (SELECT DISTINCT COALESCE(c.npi, c.inferred_npi) AS npi FROM mrf.entity_address_unified AS c) AS eligible_npi ORDER BY npi + 0 LIMIT :limit OFFSET :start"
    )
    assert "WITH prefix_scan AS MATERIALIZED" in wrapped_sql
    assert "ORDER BY COALESCE(c.npi, c.inferred_npi)" in wrapped_sql
    assert "LIMIT 32768" in wrapped_sql
    assert "ps.effective_npi < pb.max_npi" in wrapped_sql
    assert "UNION ALL" in wrapped_sql

    assert (
        _provider_plan_network_prefix_page(
            "mrf.entity_address_unified", {"plan_network": "123"}, clauses, 65, is_plain=True
        )
        is None
    )
    assert (
        _provider_plan_network_prefix_page(
            "mrf.entity_address_unified", {"plan_network": "123", "state": "NY"}, clauses, 20, is_plain=True
        )
        is None
    )
    assert _provider_plan_network_prefix_page("mrf.entity_address_unified", {}, clauses, 20, is_plain=True) is None
    assert (
        _provider_plan_network_prefix_page(
            "mrf.entity_address_unified", {"plan_network": "123"}, clauses, 20, is_plain=False
        )
        is None
    )


@pytest.mark.asyncio
async def test_effective_catalog_bindings_sql_omits_company_and_group_projections():
    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchrow=AsyncMock(return_value={"schema_name": "fhir_catalog_" + "a" * 32, "metadata_approved_revision": 1}),
        fetchval=AsyncMock(return_value=False),
    )
    manifest = SimpleNamespace(source_generations={"fhir_catalog": "b" * 64}, approved_custom_revision=2)
    bindings_sql = await effective_catalog.effective_catalog_bindings_sql(
        connection, manifest, "controls", selected_networks="$2::integer[]"
    )
    assert bindings_sql is not None
    assert "record_kind IN ('network','network_binding')" in bindings_sql
    assert "native_company_networks" not in bindings_sql
    assert "aca_metadata_sources" not in bindings_sql
    assert "organization_records" not in bindings_sql
    assert "company_links" not in bindings_sql

    page_sql = projection.provider_only_page_sql("candidate", control_schema="controls", catalog_records=bindings_sql)
    assert page_sql.count("effective_binding_records") == 2  # CTE definition + SELECT inside single materialized CTE
    assert "WITH effective_catalog_records AS MATERIALIZED (" in page_sql
    assert "FROM effective_catalog_records binding" in page_sql
    assert "JOIN effective_catalog_records network" in page_sql
    assert "selected AS MATERIALIZED" not in page_sql
    assert "page_evidence AS MATERIALIZED" in page_sql


@pytest.mark.asyncio
async def test_state_economics_cache_reuses_top_rows_for_bound_sessions():
    site_intelligence._ECONOMICS_STATE_CACHE.clear()

    class _BoundSession:
        def __init__(self):
            self.calls = 0

        def get_bind(self):
            return object()

        async def execute(self, _stmt):
            self.calls += 1
            return SimpleNamespace(
                all=lambda: [SimpleNamespace(drug_name="Metformin", sdud_volume=1000, estimated_gross_margin=12.5)]
            )

    session = _BoundSession()
    first = await site_intelligence._load_state_economics(session, "IL", economics_available=True)
    second = await site_intelligence._load_state_economics(session, "IL", economics_available=True)
    assert session.calls == 1
    assert len(first) == 1 and len(second) == 1
    assert first[0].drug_name == second[0].drug_name == "Metformin"


@pytest.mark.asyncio
async def test_catalog_metadata_pin_caches_validated_manifest_after_pointer_lookup(published_entry):
    published_pin._PUBLISHED_METADATA_MANIFEST_CACHE.clear()
    candidate = json.loads(published_entry["candidate_json"])
    manifest_doc = json.loads(published_entry["manifest_json"])
    pointer_by_field = {
        "generation_id": manifest_doc["generation_id"],
        "candidate_id": manifest_doc["candidate_id"],
        "manifest_sha256": manifest_doc["manifest_sha256"],
        "approved_custom_revision": manifest_doc["approved_custom_revision"],
        "schema_name": candidate["schema_name"],
    }
    queries = []

    async def fetchrow(sql, *args):
        queries.append((sql, args))
        if "candidate_json" in sql:
            return published_entry
        return pointer_by_field

    connection = SimpleNamespace(fetchrow=AsyncMock(side_effect=fetchrow), fetchval=AsyncMock())
    first = await published_pin.read_published_catalog_metadata_pin(connection, None, "example_control")
    second = await published_pin.read_published_catalog_metadata_pin(connection, None, "example_control")
    assert first is second
    assert first.generation_id == manifest_doc["generation_id"]
    assert len(queries) == 3  # first pointer + first full validation + second pointer-only hit
    assert "validation_json" not in queries[2][0]
    assert "query_to_xml" not in queries[2][0]
    assert "registry_approved_record" not in queries[2][0]
    assert network_catalog._DEFAULT_API_CATALOG_READ_SNAPSHOT is network_catalog.api_catalog_read_snapshot


@pytest.mark.asyncio
async def test_parallel_site_trade_area_queries_release_request_session_first(monkeypatch):
    from api import site_intelligence_queries

    recorded_calls: list[str] = []

    class _RequestSession:
        async def rollback(self):
            recorded_calls.append("rollback")

    monkeypatch.setattr(site_intelligence_queries, "can_parallelize_site_queries", lambda _session: True)

    async def fake_run_site_query(_session, _semaphore, runner):
        recorded_calls.append(f"child:{runner.__name__}")
        return []

    monkeypatch.setattr(site_intelligence_queries, "run_site_query", fake_run_site_query)
    site_module = SimpleNamespace(
        ADDRESS_SERVING_SOURCE_UNIFIED="unified",
        CHRONIC_MEASURE_IDS=frozenset({"DIABETES"}),
        _address_serving_source=lambda: "unified",
        _should_use_pharmacy_geo_index=AsyncMock(return_value=False),
        _is_zcta_overlap_available=AsyncMock(return_value=False),
        _radius_zip_weights=AsyncMock(return_value=({}, "zip_centroid")),
        _load_anchor_candidates=AsyncMock(return_value=[]),
        _load_state_economics=AsyncMock(return_value=[]),
    )
    trade_area_query = site_intelligence_queries.SiteTradeAreaQuery(
        all_zip_codes=["10001"],
        table_availability_by_name={
            "medicare": False,
            "lodes": False,
            "places": False,
            "doc_clinician": False,
            "partd_pharmacy": False,
            "npi_taxonomy": False,
            "entity_address": False,
            "npi_address": False,
            "facility_anchor": False,
            "economics": False,
        },
        lat=40.75,
        lng=-73.99,
        lat_delta=0.1,
        lng_delta=0.1,
        max_radius=10.0,
        pharmacy_radius_value=5.0,
        nearest_state="NY",
    )
    datasets = await site_intelligence_queries.fetch_site_trade_area_datasets(
        _RequestSession(), trade_area_query, site_module
    )
    assert len(datasets) == 9
    assert recorded_calls[0] == "rollback"
    assert len(recorded_calls) == 10
