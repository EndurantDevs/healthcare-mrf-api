# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for plan-first search, batch fast-path, detail scope, and custom-import score fields."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import Forbidden, InvalidUsage, NotFound

from api import custom_import_provider_batch as import_batch
from api import custom_import_provider_geo as import_geo
from api import custom_import_provider_http as import_http
from api import provider_batch
from api import provider_collection_network_contract as collection_contract
from api.endpoint import npi as npi_module
from tests import test_custom_import_read_http as import_fixtures
from tests.test_npi_all_names_like import FakeAcquire, RecordingConnection

_RELEASE_ID = "hprelease_" + "2" * 26


@pytest.mark.asyncio
async def test_get_all_state_taxonomy_plan_release_stages_plan_first(monkeypatch):
    conn = RecordingConnection()
    monkeypatch.setattr(npi_module.db, "acquire", lambda: FakeAcquire(conn))
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    plan_sql = "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(return_value=(plan_sql, {"plan_scope_snapshot_keys_0": [802, 803]})),
    )

    await npi_module.get_all(
        SimpleNamespace(
            args={
                "plan_release_id": _RELEASE_ID,
                "state": "FL",
                "codes": "207Q00000X",
                "primary_only": "true",
                "include_total": "true",
                "limit": "25",
                "start": "0",
            }
        )
    )

    page_sql = next(sql for sql, _params in conn.sql_calls if "page_npis AS" in sql)
    count_sql = next(sql for sql, _params in conn.sql_calls if "SELECT COUNT(" in sql)
    assert "plan_members AS MATERIALIZED" in page_sql
    assert "FROM (SELECT npi FROM plan_members ORDER BY npi OFFSET 0) AS pm" in page_sql
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in page_sql
    assert "provider_taxonomy.healthcare_provider_taxonomy_code IN (:page_provider_taxonomy_code_0)" in page_sql
    assert page_sql.count(plan_sql) == 1
    assert "SELECT COUNT(DISTINCT provider_taxonomy.npi)" in count_sql
    assert "AS MATERIALIZED" not in count_sql
    assert "provider_taxonomy.healthcare_provider_taxonomy_code IN (:count_provider_taxonomy_code_0)" in count_sql
    assert "provider_taxonomy.healthcare_provider_primary_taxonomy_switch IN ('Y', 'y')" in count_sql
    assert "WHERE _plan_scope.npi = provider_taxonomy.npi" in count_sql
    assert count_sql.count(plan_sql) == 1


@pytest.mark.asyncio
async def test_batch_eligible_npis_plan_only_uses_direct_membership_query(monkeypatch):
    list_mock = AsyncMock(side_effect=AssertionError("plan-only batch must not invoke full list_providers"))
    monkeypatch.setattr(npi_module, "list_providers", list_mock)
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: None)
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(
            return_value=(
                "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)",
                {"plan_scope_snapshot_keys_0": [800]},
            )
        ),
    )
    executed_queries = []

    class _Session:
        async def execute(self, statement, params=None):
            executed_queries.append((str(statement), dict(params or {})))
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [1000000004, 1000000012]))

    args = provider_batch.parse_native_batch_query({"plan_release_id": _RELEASE_ID, "min_address_score": "0"})
    selected = await provider_batch._batch_eligible_npis(
        SimpleNamespace(),
        args,
        None,
        [1000000004, 1000000012, 1000000020],
        [1000000004, 1000000012, 1000000020],
        _Session(),
    )

    assert selected == [1000000004, 1000000012]
    assert list_mock.await_count == 0
    assert len(executed_queries) == 1
    assert "WHERE npi = ANY(:batch_plan_npis)" in executed_queries[0][0]
    assert executed_queries[0][1]["plan_scope_snapshot_keys_0"] == [800]


@pytest.mark.asyncio
async def test_read_npi_detail_enforces_plan_release_membership_and_private_cache(monkeypatch):
    @asynccontextmanager
    async def snapshot(_database, _schema, *, include_detail=False):
        assert include_detail is True
        yield SimpleNamespace(info={})

    monkeypatch.setattr(npi_module, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: None)
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(
            return_value=(
                "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)",
                {"plan_scope_snapshot_keys_0": [800]},
            )
        ),
    )

    # Out-of-network NPI raises 404.
    monkeypatch.setattr(npi_module, "_execute_stmt", AsyncMock(return_value=SimpleNamespace(scalar=lambda: False)))
    with pytest.raises(NotFound):
        await npi_module.read_npi_detail(
            SimpleNamespace(args={"plan_release_id": _RELEASE_ID, "include_profile": "false"}),
            "1000000020",
        )

    # Combining plan_release_id with canonical network scope raises 400.
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: SimpleNamespace(network_ids=(1,)))
    with pytest.raises(InvalidUsage, match="cannot be combined"):
        await npi_module.read_npi_detail(
            SimpleNamespace(args={"plan_release_id": _RELEASE_ID}),
            "1000000004",
        )


def test_custom_import_parsers_accept_min_and_strict_address_score():
    geo_args = import_geo._parse_geo_native_query(
        {"lat": "25.76", "long": "-80.19", "radius": "10", "limit": "5", "min_address_score": "0"}
    )
    assert geo_args.get("min_address_score") == "0"

    list_args = import_http._parse_native_query(
        {"state": "FL", "min_address_score": "0", "strict_address_score": "false"}
    )
    assert list_args.get("min_address_score") == "0"
    assert list_args.get("strict_address_score") == "false"

    batch_query = collection_contract.parse_managed_collection_query(
        {
            "kind": "batch",
            "native_query": {"min_address_score": "0", "strict_address_score": "false"},
            "native_batch": {
                "npis": ["1000000004"],
                "address_limit": 5,
                "address_offset": 0,
                "include_sources": False,
                "include_evidence": False,
                "min_address_score": 0,
                "strict_address_score": False,
            },
        }
    )
    assert batch_query.native_batch is not None
    assert batch_query.native_batch.document()["min_address_score"] == 0
    assert batch_query.native_batch.document()["strict_address_score"] is False

    raw_batch = import_batch.transport._canonical_json_bytes(
        {
            "target": import_fixtures._TARGET,
            "native_query": {"min_address_score": "0", "strict_address_score": "false"},
            "context": [],
            "filters": [],
            "order": None,
            "require_match": True,
            "include_filter": False,
            "native_batch": {
                "npis": ["1000000004"],
                "address_limit": 5,
                "address_offset": 0,
                "include_sources": False,
                "include_evidence": False,
                "min_address_score": 0,
                "strict_address_score": False,
            },
        }
    )
    parsed = import_batch._parse_batch_request(raw_batch)
    assert parsed.native_batch["min_address_score"] == 0
    assert parsed.native_batch["strict_address_score"] is False


@pytest.mark.asyncio
async def test_plan_release_npi_scope_reuses_within_session_and_rechecks_across_sessions(monkeypatch):
    """Reuse plan_release_npi_scope inside one snapshot session while revalidating each new session."""
    from api import provider_search_sql

    revisions = iter([801, 809])

    async def resolve(_session, _release_id):
        key = next(revisions)
        serving = SimpleNamespace(shared_snapshot_key=key, npi_scope_table="mrf.ptg2_v4_npi_scope")
        return SimpleNamespace(
            in_network_bindings=[SimpleNamespace(snapshot_id=f"snap-{key}")],
            network_tables_by_snapshot=lambda: {f"snap-{key}": serving},
        )

    resolver = AsyncMock(side_effect=resolve)
    monkeypatch.setattr(provider_search_sql, "resolve_plan_release_serving", resolver)
    monkeypatch.setattr(provider_search_sql, "_ptg2_npi_scope_table", lambda _t: "mrf.ptg2_v4_npi_scope")

    session_a = SimpleNamespace(info={})
    sql1, params1 = await provider_search_sql.plan_release_npi_scope(session_a, _RELEASE_ID)
    params1["plan_scope_snapshot_keys_0"].append(999)
    sql2, params2 = await provider_search_sql.plan_release_npi_scope(session_a, _RELEASE_ID)

    assert resolver.await_count == 1
    assert sql1 == sql2 and params2 == {"plan_scope_snapshot_keys_0": [801]}

    # A new request session revalidates the current serving revision live.
    _sql3, params3 = await provider_search_sql.plan_release_npi_scope(SimpleNamespace(info={}), _RELEASE_ID)
    assert resolver.await_count == 2 and params3 == {"plan_scope_snapshot_keys_0": [809]}


def test_plan_first_count_and_unordered_set_omit_offset_fence():
    """Omit ORDER BY and OFFSET 0 on plan_first_count_sql and unordered set queries."""
    from api import provider_search_sql

    plan_sql = "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    count_sql = provider_search_sql.build_plan_first_count_sql(
        plan_sql, "mrf.entity_address_unified", "COALESCE(c.npi, c.inferred_npi)", ["c.state_name = :state"]
    )
    unordered_sql = provider_search_sql.build_plan_first_page_sql(
        plan_sql,
        "mrf.entity_address_unified",
        "COALESCE(c.npi, c.inferred_npi)",
        ["c.state_name = :state"],
        ordered=False,
    )
    ordered_sql = provider_search_sql.build_plan_first_page_sql(
        plan_sql,
        "mrf.entity_address_unified",
        "COALESCE(c.npi, c.inferred_npi)",
        ["c.state_name = :state"],
        ordered=True,
    )
    assert "OFFSET 0" not in count_sql and "FROM plan_members AS pm" in count_sql
    assert "OFFSET 0" not in unordered_sql and "FROM plan_members AS pm" in unordered_sql
    assert "FROM (SELECT npi FROM plan_members ORDER BY npi OFFSET 0) AS pm" in ordered_sql


@pytest.mark.asyncio
async def test_read_npi_detail_uses_response_cache_after_live_plan_membership_check(monkeypatch):
    """Serve cached provider detail after live plan membership passes while still rejecting OON."""

    @asynccontextmanager
    async def snapshot(_database, _schema, *, include_detail=False):
        yield SimpleNamespace(info={})

    @asynccontextmanager
    async def savepoint(_session):
        yield

    monkeypatch.setattr(npi_module, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(npi_module, "provider_read_savepoint", savepoint)
    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: None)
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(npi_module, "_npi_canonical_publication_identity", AsyncMock(return_value="pub:1"))
    monkeypatch.setattr(
        npi_module, "_provider_directory_address_overlay_serving_identity", AsyncMock(return_value="ov:1")
    )
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS", 300.0)
    monkeypatch.setattr(npi_module, "_NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS", 16)
    monkeypatch.setattr(
        npi_module,
        "_plan_release_npi_scope",
        AsyncMock(
            return_value=(
                "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)",
                {"plan_scope_snapshot_keys_0": [800]},
            )
        ),
    )
    monkeypatch.setattr(npi_module, "_execute_stmt", AsyncMock(return_value=SimpleNamespace(scalar=lambda: True)))
    monkeypatch.setattr(npi_module, "_npi_detail_response_cache_get", lambda _k: b'{"npi":1000000004}')
    monkeypatch.setattr(
        npi_module,
        "_build_npi_details",
        AsyncMock(side_effect=AssertionError("cached detail must not rebuild provider")),
    )

    reply = await npi_module.read_npi_detail(
        SimpleNamespace(args={"plan_release_id": _RELEASE_ID, "include_profile": "false"}),
        "1000000004",
    )
    assert reply.status == 200 and reply.body == b'{"npi":1000000004}'
    assert reply.headers["cache-control"] == "private, no-store"


def test_taxonomy_plan_count_and_unordered_set_use_parallel_code_index():
    """Drive unordered plan-scoped taxonomy counts/sets from npi_taxonomy without the (npi, code) partial index trap."""
    from api import provider_search_sql

    plan_sql = "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    spec = ("", [":code_0"], True)
    count_sql = provider_search_sql.build_plan_first_count_sql(
        plan_sql,
        "mrf.entity_address_unified",
        "COALESCE(c.npi, c.inferred_npi)",
        ["c.state_name = :state"],
        taxonomy_spec=spec,
    )
    unordered_sql = provider_search_sql.build_plan_first_page_sql(
        plan_sql,
        "mrf.entity_address_unified",
        "COALESCE(c.npi, c.inferred_npi)",
        ["c.state_name = :state"],
        taxonomy_spec=spec,
        ordered=False,
    )
    ordered_sql = provider_search_sql.build_plan_first_page_sql(
        plan_sql,
        "mrf.entity_address_unified",
        "COALESCE(c.npi, c.inferred_npi)",
        ["c.state_name = :state"],
        taxonomy_spec=spec,
        ordered=True,
    )
    assert "WITH plan_members AS MATERIALIZED" not in count_sql
    assert "SELECT COUNT(DISTINCT provider_taxonomy.npi)" in count_sql
    assert "provider_taxonomy.healthcare_provider_primary_taxonomy_switch IN ('Y', 'y')" in count_sql
    assert "WITH plan_members AS MATERIALIZED" not in unordered_sql
    assert "SELECT DISTINCT provider_taxonomy.npi AS npi" in unordered_sql
    assert "WITH plan_members AS MATERIALIZED" in ordered_sql


@pytest.mark.asyncio
async def test_prune_editions_for_overlay_and_record_ids():
    """Prune multi-edition UNION ALL inputs to present source_ids and skip overlay SQL when empty."""
    from api.provider_directory_dataset_sql import (
        prune_editions_for_overlay_npis,
        prune_editions_for_record_ids,
    )

    ed_a = SimpleNamespace(endpoint_id="ep_a", source_ids=("src_a", "src_a2"))
    ed_b = SimpleNamespace(endpoint_id="ep_b", source_ids=("src_b",))
    ed_c = SimpleNamespace(endpoint_id="ep_c", source_ids=("src_c",))
    all_editions = (ed_a, ed_b, ed_c)

    # Single edition never executes a pre-probe query.
    no_exec = AsyncMock(side_effect=AssertionError("single edition must not probe overlay"))
    assert await prune_editions_for_overlay_npis(no_exec, "mrf.overlay", (ed_a,), [1000000004], session=object()) == (
        ed_a,
    )

    # Empty overlay returns None so callers skip planning a 100+ branch UNION ALL.
    empty_exec = AsyncMock(return_value=SimpleNamespace(all=list))
    assert (
        await prune_editions_for_overlay_npis(empty_exec, "mrf.overlay", all_editions, [1000000004], session=object())
        is None
    )

    # Matching source_ids prune down to only intersecting editions.
    hit_exec = AsyncMock(return_value=SimpleNamespace(all=lambda: [{"source_id": "src_b"}]))
    pruned = await prune_editions_for_overlay_npis(
        hit_exec,
        "mrf.overlay",
        all_editions,
        [1000000004],
        session=object(),
        address_keys=["00000000-0000-0000-0000-000000000001"],
    )
    assert pruned == (ed_b,)

    # PractitionerRole record IDs prune in pure Python.
    rec_pruned = prune_editions_for_record_ids(
        all_editions,
        ["provider_directory_fhir:practitioner_role:src_c:role-1"],
    )
    assert rec_pruned == (ed_c,)


def test_geo_envelope_bounds_handles_midlat_polar_and_antimeridian():
    """Compute outer WGS84 envelopes safely across equator, poles, and +-180 longitude."""
    from api.ptg2_address_assurance_sql import geo_envelope_bounds

    mid_bounds = geo_envelope_bounds(41.9, -87.65, 10.0)
    assert mid_bounds["geo_min_lat"] < 41.9 < mid_bounds["geo_max_lat"]
    assert mid_bounds["geo_min_long"] < -87.65 < mid_bounds["geo_max_long"]
    assert (41.9 - mid_bounds["geo_min_lat"]) < (-87.65 - mid_bounds["geo_min_long"])

    polar_bounds = geo_envelope_bounds(88.8, 10.0, 25.0)
    assert polar_bounds["geo_min_long"] == -180.0 and polar_bounds["geo_max_long"] == 180.0

    antimeridian_bounds = geo_envelope_bounds(20.0, 179.95, 25.0)
    assert antimeridian_bounds["geo_min_long"] == -180.0 and antimeridian_bounds["geo_max_long"] == 180.0


def _build_combined_zip_radius_context(serving):
    """Build a combined ZIP + radius + taxonomy location query context."""
    parameter_map: dict[str, object] = {}
    filter_parts = serving._membership_filter_sql(
        {
            "zip5": "60601",
            "lat": "41.88",
            "long": "-87.62",
            "radius_miles": "10",
            "taxonomy_codes": "207Q00000X",
        },
        candidate_npis=None,
        uses_unified_addresses=True,
        address_zip5_sql=serving._ptg2_address_zip5_sql("addr", unified=True),
        parameter_map=parameter_map,
        literal_service_address_types=True,
        include_taxonomy_filters=True,
    )
    assert filter_parts is not None
    address_filter_sql, distance_sql = filter_parts
    parameter_map["shared_snapshot_key"] = 1
    taxonomy_index_sql = serving._membership_taxonomy_index_sql({"taxonomy_codes": ["207Q00000X"]}, parameter_map)
    provider_sql = " AND ".join(serving._membership_taxonomy_filters({"taxonomy_codes": "207Q00000X"}, parameter_map))
    return serving._MembershipLocationQuery(
        address_table="mrf.entity_address_unified",
        npi_scope_table="mrf.ptg2_v4_npi_scope",
        filter_sql=f"npi_scope.snapshot_key = :shared_snapshot_key AND ({address_filter_sql})",
        parameter_map=parameter_map,
        distance_sql=distance_sql,
        knn_order_sql=None,
        address_assurance_sql="assured",
        address_filter_sql=address_filter_sql,
        taxonomy_index_sql=taxonomy_index_sql,
        provider_filter_sql=provider_sql,
        zcta_relation_sql="tiger.zcta5",
    )


def test_unified_located_scan_uses_zcta_zip5_and_wide_bbox():
    """Use ZCTA + plain (zip5, npi) Index-Only Scan for <=50mi radius and short-circuited bbox over 50mi."""
    from dataclasses import replace

    from api import ptg2_serving as serving
    from api.ptg2_address_assurance_sql import _split_combined_zip_radius_filter

    context = _build_combined_zip_radius_context(serving)
    scan_sql = serving._membership_unified_located_scan_sql(context)
    assert "WITH eligible_npis AS MATERIALIZED" in scan_sql
    assert "SELECT DISTINCT addr.npi" in scan_sql
    assert "eligible_zips AS MATERIALIZED" in scan_sql
    assert "zip_npi_hits AS MATERIALIZED" in scan_sql
    assert "OFFSET 0" in scan_sql
    assert "null_zip_npi_hits AS MATERIALIZED" in scan_sql
    assert "ON addr.zip5 = ez.zip5" in scan_sql
    assert "ON addr.zip5 IS NULL" in scan_sql
    assert "UNION\n            SELECT CAST(:zip5 AS varchar) AS zip5" in scan_sql
    assert "(SELECT (ST_DWithin(" in scan_sql
    assert "CASE WHEN (addr.lat IS NULL AND addr.long IS NULL) THEN NULL::double precision" in scan_sql

    unpaged_sql = serving._unpaged_membership_location_sql(context)
    assert "jsonb_build_object" not in unpaged_sql
    assert "jsonb_object_agg(" in unpaged_sql
    assert "nppes_map.keys ?" in unpaged_sql
    assert "mrf_map.keys ?" in unpaged_sql
    assert "cms_map.keys ?" in unpaged_sql
    assert "CONCAT('entity_address_unified:', ranked.location_key) AS location_hash" in unpaged_sql

    unpinned_context = replace(context, zcta_relation_sql=None)
    unpinned_sql = serving._membership_unified_located_scan_sql(unpinned_context)
    assert "eligible_zips AS MATERIALIZED" not in unpinned_sql
    assert "WITH fast_located AS MATERIALIZED" in unpinned_sql

    wide_context = replace(
        context,
        parameter_map=dict(context.parameter_map, geo_radius_miles=75.0),
    )
    wide_sql = serving._membership_unified_located_scan_sql(wide_context)
    assert "WITH fast_located AS MATERIALIZED" in wide_sql
    assert "bbox_counts AS MATERIALIZED" in wide_sql
    assert "WHEN (" in wide_sql and ") IS NOT TRUE THEN (" in wide_sql

    sparse_parameter_map = dict(context.parameter_map, candidate_npis=[1000000001, 1000000002])
    sparse_ctx = serving._MembershipLocationQuery(
        address_table="mrf.entity_address_unified",
        npi_scope_table="mrf.ptg2_v4_npi_scope",
        filter_sql=context.filter_sql,
        parameter_map=sparse_parameter_map,
        distance_sql=context.distance_sql,
        knn_order_sql=None,
        address_assurance_sql="assured",
        taxonomy_index_sql=None,
    )
    sparse_sql = serving._membership_unified_located_scan_sql(sparse_ctx)
    assert "(SELECT (ST_DWithin(" in sparse_sql
    assert "NULL::double precision AS distance_miles" in sparse_sql

    unbalanced = "((addr.zip5 = :zip5 AND (addr.lat IS NULL AND addr.long IS NULL)) OR (unclosed"
    assert _split_combined_zip_radius_filter(unbalanced, {"zip5": "60601", "geo_lat": 41.0}) == (unbalanced, None)


def _synthetic_imported_location_scope(imported, serving):
    """Construct a synthetic _NativeScope backed by a real _MembershipLocationQuery."""
    from tests.test_custom_import_plan_pricing import _selection

    real_location = serving._MembershipLocationQuery(
        address_table="mrf.entity_address_unified",
        npi_scope_table="synthetic.npi_scope",
        filter_sql="npi_scope.snapshot_key = :shared_snapshot_key",
        parameter_map={"shared_snapshot_key": 1},
        distance_sql="NULL::double precision",
        knn_order_sql=None,
    )
    return imported._NativeScope(
        _selection().in_network_bindings[0],
        SimpleNamespace(shared_snapshot_key=1, uses_shared_blocks=True),
        {"npi": "1000000001"},
        real_location,
    )


@pytest.mark.asyncio
async def test_imported_plan_pricing_short_circuits_empty_and_narrows_bounded(monkeypatch):
    """Short-circuit empty required-match intersections and bound non-empty location contexts."""
    from api import custom_import_plan_pricing as imported
    from api import custom_import_plan_staging as plan_staging
    from api import ptg2_serving as serving
    from tests.test_custom_import_plan_pricing import _import_context

    monkeypatch.setattr(serving, "_manifest_provider_predicates", lambda *_a, **_k: [])
    monkeypatch.setattr(serving, "_ptg2_npi_scope_table", lambda _t: "synthetic.npi_scope")
    scope = _synthetic_imported_location_scope(imported, serving)

    empty_session = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(scalars=lambda: ())))
    stage_members = AsyncMock()
    monkeypatch.setattr(plan_staging, "stage_native_memberships", stage_members)
    await imported._stage_scope(
        empty_session, scope, [{"code_key": 1}], _import_context(require_match=True), serving, False
    )
    assert empty_session.execute.await_count == 1
    stage_members.assert_not_awaited()

    bounded_ctx = serving._MembershipLocationQuery(
        address_table="mrf.entity_address_unified",
        npi_scope_table="synthetic.npi_scope",
        filter_sql=(
            "npi_scope.snapshot_key = :shared_snapshot_key AND addr.npi = ANY(CAST(:candidate_npis AS bigint[]))"
        ),
        parameter_map={"shared_snapshot_key": 1, "candidate_npis": [1000000001]},
        distance_sql="NULL::double precision",
        knn_order_sql=None,
    )
    loc_builder = AsyncMock(return_value=bounded_ctx)
    monkeypatch.setattr(serving, "_membership_location_query", loc_builder)
    hit_session = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(scalars=lambda: (1000000001,))))
    narrowed = await imported._narrow_scope_to_imported_npis(
        hit_session, scope, _import_context(require_match=True), serving
    )
    assert narrowed is not None and narrowed.location_context is bounded_ctx
    assert loc_builder.await_args.kwargs["candidate_npis"] == (1000000001,)
    assert loc_builder.await_args.kwargs["offset"] == 1


@pytest.mark.asyncio
async def test_imported_plan_pricing_narrow_handles_missing_relation_and_cap(monkeypatch):
    """Fail closed when location context vanishes and preserve full scope over the cap."""
    from api import custom_import_plan_pricing as imported
    from api import ptg2_serving as serving
    from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable
    from tests.test_custom_import_plan_pricing import _import_context

    monkeypatch.setattr(serving, "_manifest_provider_predicates", lambda *_a, **_k: [])
    monkeypatch.setattr(serving, "_ptg2_npi_scope_table", lambda _t: "synthetic.npi_scope")
    scope = _synthetic_imported_location_scope(imported, serving)
    hit_session = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(scalars=lambda: (1000000001,))))

    monkeypatch.setattr(serving, "_membership_location_query", AsyncMock(return_value=None))
    with pytest.raises(PlanPricingProjectionUnavailable, match="exact address relation"):
        await imported._narrow_scope_to_imported_npis(hit_session, scope, _import_context(require_match=True), serving)

    monkeypatch.setattr(imported, "_IMPORTED_LOCATION_NPI_CAP", 1)
    cap_session = SimpleNamespace(
        execute=AsyncMock(return_value=SimpleNamespace(scalars=lambda: (1000000001, 1000000002)))
    )
    assert (
        await imported._narrow_scope_to_imported_npis(cap_session, scope, _import_context(require_match=True), serving)
        is scope
    )
    assert (
        await imported._narrow_scope_to_imported_npis(cap_session, scope, _import_context(require_match=False), serving)
        is scope
    )


@pytest.mark.asyncio
async def test_required_match_location_prestages_candidates_and_prunes_misses(monkeypatch):
    """Required-match location requests pre-stage bounded local NPIs once and delete non-matching candidates."""
    from dataclasses import replace

    from sqlalchemy.dialects.postgresql import dialect

    from api import custom_import_plan_pricing as imported
    from api import ptg2_serving as serving
    from tests.test_custom_import_plan_pricing import _import_context, _selection

    scope = _synthetic_imported_location_scope(imported, serving)
    monkeypatch.setattr(imported, "_native_scopes", AsyncMock(return_value=[scope]))
    monkeypatch.setattr(imported, "load_sealed_code_rows", AsyncMock(return_value=[{"code_key": 1}]))
    monkeypatch.setattr(serving, "_manifest_provider_predicates", lambda *_a, **_k: ["native.npi > 0"])
    monkeypatch.setattr(serving, "_ptg2_npi_scope_table", lambda _t: "synthetic.npi_scope")
    location_calls = []

    def fake_unpaged(_ctx):
        location_calls.append(1)
        return (
            "SELECT 1000000001::bigint AS npi, 1.0::double precision AS distance_miles, 'loc-1' AS location_hash "
            "WHERE 1 = :shared_snapshot_key"
        )

    monkeypatch.setattr(serving, "_unpaged_membership_location_sql", fake_unpaged)
    monkeypatch.setattr(imported, "_stage_imported_scores", AsyncMock())
    monkeypatch.setattr(imported, "_stage_scope_occurrences_and_prices", AsyncMock())
    monkeypatch.setattr(imported, "_stage_scope", AsyncMock())
    monkeypatch.setattr(imported, "_select_native_entries", AsyncMock(return_value=(0, [])))
    monkeypatch.setattr(imported, "_hydrate_selected_entries", AsyncMock(return_value=[]))

    captured_scopes = []
    base_query = _import_context(require_match=True)

    async def prepare_scope(native_scope):
        captured_scopes.append(str(native_scope.compile(dialect=dialect())))
        return base_query.prepared

    executed_statements: list[str] = []

    async def fake_execute(stmt, _params=None):
        executed_statements.append(str(stmt))
        return SimpleNamespace()

    session = SimpleNamespace(execute=AsyncMock(side_effect=fake_execute))
    await imported.search_imported_plan_providers(
        session,
        {"code": "99213", "code_system": "CPT"},
        SimpleNamespace(offset=0, limit=5, page=1),
        _selection(),
        replace(base_query, native_scope_preparer=prepare_scope),
    )
    assert len(location_calls) == 1
    assert len(captured_scopes) == 1
    assert "pg_temp.custom_import_plan_candidates" in captured_scopes[0]
    assert any("UPDATE pg_temp.custom_import_plan_candidates" in sql for sql in executed_statements)
    assert any("DELETE FROM pg_temp.custom_import_plan_candidates" in sql for sql in executed_statements)
    imported._stage_scope_occurrences_and_prices.assert_awaited_once()
    imported._stage_scope.assert_not_awaited()


@pytest.mark.asyncio
async def test_multi_binding_location_stages_shared_zcta_pass_once(monkeypatch):
    """Multi-snapshot shared-V3 location scopes share one partition-pruned location evaluation."""
    from dataclasses import replace

    from api import custom_import_plan_pricing as imported
    from api import ptg2_serving as serving
    from tests.test_custom_import_plan_pricing import _selection

    scope0 = _synthetic_imported_location_scope(imported, serving)
    binding1 = replace(scope0.binding, binding_ordinal=1, snapshot_id=803)
    scope1 = imported._NativeScope(
        binding1,
        SimpleNamespace(shared_snapshot_key=2, uses_shared_blocks=True),
        dict(scope0.args),
        replace(scope0.location_context, parameter_map={"shared_snapshot_key": 2}),
    )
    monkeypatch.setattr(serving, "_manifest_provider_predicates", lambda *_a, **_k: ["native.npi > 0"])
    monkeypatch.setattr(serving, "_ptg2_npi_scope_table", lambda _t: "synthetic.npi_scope")
    monkeypatch.setattr(
        serving,
        "_unpaged_membership_location_sql",
        lambda _ctx: (
            "SELECT addr.npi, 1.0::double precision AS distance_miles, 'loc' AS location_hash "
            "FROM synthetic.npi_scope addr WHERE addr.snapshot_key = :shared_snapshot_key"
        ),
    )

    executed_queries: list[tuple[str, dict]] = []

    async def fake_execute(stmt, params=None):
        executed_queries.append((str(stmt), dict(params or {})))
        return SimpleNamespace()

    session = SimpleNamespace(execute=AsyncMock(side_effect=fake_execute))
    await imported._stage_unmatched_native_candidates(
        session,
        [(scope0, [{"code_key": 1}]), (scope1, [{"code_key": 1}])],
        serving,
    )
    assert len(executed_queries) == 1
    sql, params_by_name = executed_queries[0]
    assert "WITH shared_locations AS MATERIALIZED" in sql
    assert "IN (:multi_snap_key_0, :multi_snap_key_1)" in sql
    assert "UNION ALL" in sql
    assert params_by_name["multi_snap_key_0"] == 1 and params_by_name["multi_snap_key_1"] == 2
    assert params_by_name["multi_binding_ord_0"] == scope0.binding.binding_ordinal
    assert params_by_name["multi_binding_ord_1"] == 1


@pytest.mark.asyncio
async def test_broad_state_required_match_preserves_import_first_staging(monkeypatch):
    """State-wide required-match queries keep import-first narrowing instead of ranking the whole state."""
    from dataclasses import replace

    from sqlalchemy.dialects.postgresql import dialect

    from api import custom_import_plan_pricing as imported
    from api import ptg2_serving as serving
    from tests.test_custom_import_plan_pricing import _import_context, _selection

    base_scope = _synthetic_imported_location_scope(imported, serving)
    state_location = replace(base_scope.location_context, parameter_map={"shared_snapshot_key": 1, "state": "CA"})
    state_scope = replace(base_scope, args={"state": "CA"}, location_context=state_location)
    monkeypatch.setattr(imported, "_native_scopes", AsyncMock(return_value=[state_scope]))
    monkeypatch.setattr(imported, "load_sealed_code_rows", AsyncMock(return_value=[{"code_key": 1}]))
    monkeypatch.setattr(serving, "_manifest_provider_predicates", lambda *_a, **_k: ["native.npi > 0"])
    monkeypatch.setattr(serving, "_ptg2_npi_scope_table", lambda _t: "synthetic.npi_scope")
    monkeypatch.setattr(
        serving,
        "_unpaged_membership_location_sql",
        AsyncMock(side_effect=AssertionError("broad state score scope must stay import-first")),
    )
    monkeypatch.setattr(imported, "_stage_imported_scores", AsyncMock())
    monkeypatch.setattr(imported, "_stage_scope", AsyncMock())
    monkeypatch.setattr(imported, "_select_native_entries", AsyncMock(return_value=(0, [])))
    monkeypatch.setattr(imported, "_hydrate_selected_entries", AsyncMock(return_value=[]))

    captured_scopes: list[str] = []
    base_query = _import_context(require_match=True)

    async def prepare_scope(native_scope):
        captured_scopes.append(str(native_scope.compile(dialect=dialect())))
        return base_query.prepared

    session = SimpleNamespace(execute=AsyncMock())
    await imported.search_imported_plan_providers(
        session,
        {"code": "99213", "code_system": "CPT", "state": "CA"},
        SimpleNamespace(offset=0, limit=5, page=1),
        _selection(),
        replace(base_query, native_scope_preparer=prepare_scope),
    )
    assert len(captured_scopes) == 1
    assert "native.npi > 0" in captured_scopes[0]
    assert "JOIN (" not in captured_scopes[0]
    imported._stage_scope.assert_awaited_once()


@pytest.mark.asyncio
async def test_optional_match_location_prestages_candidates_once(monkeypatch):
    """Optional-match location requests run unpaged location SQL once and scope scores from staged candidates."""
    from dataclasses import replace

    from sqlalchemy.dialects.postgresql import dialect

    from api import custom_import_plan_pricing as imported
    from api import ptg2_serving as serving
    from tests.test_custom_import_plan_pricing import _import_context, _selection

    scope = _synthetic_imported_location_scope(imported, serving)
    monkeypatch.setattr(imported, "_native_scopes", AsyncMock(return_value=[scope]))
    monkeypatch.setattr(imported, "load_sealed_code_rows", AsyncMock(return_value=[{"code_key": 1}]))
    monkeypatch.setattr(serving, "_manifest_provider_predicates", lambda *_a, **_k: [])
    monkeypatch.setattr(serving, "_ptg2_npi_scope_table", lambda _t: "synthetic.npi_scope")
    location_calls = []

    def fake_unpaged(_ctx):
        location_calls.append(1)
        return "SELECT 1000000001::bigint AS npi, 1.0::double precision AS distance_miles, 'loc-1' AS location_hash"

    monkeypatch.setattr(serving, "_unpaged_membership_location_sql", fake_unpaged)
    monkeypatch.setattr(imported, "_stage_imported_scores", AsyncMock())
    monkeypatch.setattr(imported, "_stage_scope_occurrences_and_prices", AsyncMock())
    monkeypatch.setattr(imported, "_stage_scope", AsyncMock())
    monkeypatch.setattr(imported, "_select_native_entries", AsyncMock(return_value=(0, [])))
    monkeypatch.setattr(imported, "_hydrate_selected_entries", AsyncMock(return_value=[]))

    captured_scopes = []
    base_query = _import_context(require_match=False)

    async def prepare_scope(native_scope):
        captured_scopes.append(str(native_scope.compile(dialect=dialect())))
        return base_query.prepared

    executed_statements: list[str] = []

    async def fake_execute(stmt, _params=None):
        executed_statements.append(str(stmt))
        return SimpleNamespace()

    session = SimpleNamespace(execute=AsyncMock(side_effect=fake_execute))
    await imported.search_imported_plan_providers(
        session,
        {"code": "99213", "code_system": "CPT"},
        SimpleNamespace(offset=0, limit=5, page=1),
        _selection(),
        replace(base_query, native_scope_preparer=prepare_scope),
    )
    assert len(location_calls) == 1
    assert len(captured_scopes) == 1
    assert "pg_temp.custom_import_plan_candidates" in captured_scopes[0]
    assert any("UPDATE pg_temp.custom_import_plan_candidates" in sql for sql in executed_statements)
    imported._stage_scope_occurrences_and_prices.assert_awaited_once()
    imported._stage_scope.assert_not_awaited()


@pytest.mark.asyncio
async def test_multi_plan_scope_snapshot_union_and_batch_arrays(monkeypatch):
    """Multi-plan selectors union snapshot keys, bind geo cursors, and extract batch JSON arrays."""
    from sanic.request.parameters import RequestParameters

    from api import plan_scope_selection, provider_search_sql

    plan_a = "hpplan_" + "A" * 26
    plan_b = "hpplan_" + "B" * 26
    release_a = "hprelease_" + "1" * 26
    release_b = "hprelease_" + "2" * 26
    key_by_release = {release_a: 801, release_b: 809}

    async def fake_resolve(_session, release_id):
        key = key_by_release[release_id]
        serving = SimpleNamespace(shared_snapshot_key=key, npi_scope_table="mrf.ptg2_v4_npi_scope")
        return SimpleNamespace(
            in_network_bindings=[SimpleNamespace(snapshot_id=f"snap-{key}")],
            network_tables_by_snapshot=lambda: {f"snap-{key}": serving},
        )

    monkeypatch.setattr(provider_search_sql, "resolve_plan_release_serving", fake_resolve)
    monkeypatch.setattr(provider_search_sql, "_ptg2_npi_scope_table", lambda _t: "mrf.ptg2_v4_npi_scope")
    monkeypatch.setattr(
        provider_search_sql,
        "resolve_current_plan_release_ids",
        AsyncMock(return_value=(release_a, release_b)),
    )

    scope_sql, scope_params = await provider_search_sql.plan_release_npi_scope(
        SimpleNamespace(info={}), f"{plan_b},{plan_a}"
    )
    assert scope_sql == "SELECT npi FROM mrf.ptg2_v4_npi_scope WHERE snapshot_key = ANY(:plan_scope_snapshot_keys_0)"
    assert scope_params == {"plan_scope_snapshot_keys_0": [801, 809]}

    monkeypatch.setattr(npi_module, "current_network_address_scope", lambda: None)
    cursor_one = npi_module._nearby_cursor_scope(RequestParameters({"healthporta_plan_ids": [plan_a]}))
    cursor_two = npi_module._nearby_cursor_scope(RequestParameters({"healthporta_plan_ids": [plan_a, plan_b]}))
    assert cursor_one != cursor_two

    extracted_scope = plan_scope_selection.extract_batch_plan_scope(
        RequestParameters(),
        {"npis": ["1000000004"], "healthporta_plan_ids": [plan_b, plan_a]},
        None,
    )
    assert extracted_scope == f"{plan_a},{plan_b}"
    with pytest.raises(InvalidUsage, match="conflicting"):
        plan_scope_selection.extract_batch_plan_scope(
            RequestParameters({"healthporta_plan_id": [plan_a]}),
            {"npis": ["1000000004"], "healthporta_plan_ids": [plan_b]},
            None,
        )


@pytest.mark.asyncio
async def test_batch_logical_plan_handoff_and_strict_release_validation(monkeypatch):
    """Preserve hpplan_ kind across batch eligibility, enforce internal release boundary, and reject malformed IDs."""
    from multidict import CIMultiDict
    from sanic.request.parameters import RequestParameters

    from api import plan_scope_selection

    plan_a, plan_b = "hpplan_" + "A" * 26, "hpplan_" + "B" * 26
    batch_args = provider_batch.parse_native_batch_query({"healthporta_plan_ids": [plan_b, plan_a], "state": "NY"})
    assert batch_args.get("healthporta_plan_id") == f"{plan_a},{plan_b}" and "plan_release_id" not in batch_args

    list_calls: list[str | None] = []

    async def fake_list_providers(_req, *, native_args=None, **_kwargs):
        list_calls.append(native_args.get("healthporta_plan_id"))
        payload = {"rows": [{"npi": 1000000004}], "total": 1, "total_source": "computed"}
        return SimpleNamespace(status=200, body=json.dumps(payload).encode())

    monkeypatch.setattr(npi_module, "list_providers", fake_list_providers)
    eligible = await provider_batch._batch_eligible_npis(
        SimpleNamespace(), batch_args, None, [1000000004, 1000000012], [1000000004, 1000000012], SimpleNamespace()
    )
    assert eligible == [1000000004] and list_calls == [f"{plan_a},{plan_b}"]

    ext_req = SimpleNamespace(headers=CIMultiDict())
    with pytest.raises(Forbidden):
        provider_batch._require_internal_batch_release_boundary(ext_req, {"plan_release_ids": [_RELEASE_ID]}, None)
    provider_batch._require_internal_batch_release_boundary(ext_req, {"healthporta_plan_ids": [plan_a]}, None)

    monkeypatch.setattr(npi_module, "_plan_release_npi_scope", AsyncMock(return_value=(None, {})))
    with pytest.raises(InvalidUsage):
        plan_scope_selection.canonical_plan_scope_arg(RequestParameters({"plan_release_id": ["fixture-release"]}))


def _setup_scoped_plans_by_npi_mocks(monkeypatch, plan_a: str, plan_b: str, release_a: str, release_b: str) -> None:
    from api import plan_scope_selection

    key_by_release = {release_a: 801, release_b: 809}

    async def fake_resolve(_session, release_id):
        key = key_by_release[release_id]
        serving = SimpleNamespace(shared_snapshot_key=key, npi_scope_table="mrf.ptg2_v4_npi_scope")
        return SimpleNamespace(
            plan_release_id=release_id,
            healthporta_plan_id=plan_a if release_id == release_a else plan_b,
            plan_version_id="hpplanv_" + ("1" if release_id == release_a else "2") * 26,
            release_month="2026-07" if release_id == release_a else "2025-12",
            release_status="published",
            in_network_bindings=[SimpleNamespace(snapshot_id=f"snap-{key}")],
            network_tables_by_snapshot=lambda: {f"snap-{key}": serving},
        )

    class _PlansSession:
        async def execute(self, statement, params=None):
            sql = str(statement)
            if "FROM mrf.npi" in sql:
                return SimpleNamespace(scalar=lambda: params["npi"] == 1000000004)
            if "FROM mrf.plan_release_serving_revision" in sql:
                revisions = [
                    {"healthporta_plan_id": plan_a, "plan_release_id": release_a},
                    {"healthporta_plan_id": plan_b, "plan_release_id": release_b},
                ]
                return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: revisions))
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [801, 809]))

    @asynccontextmanager
    async def fake_dir_snapshot(_db, _schema):
        yield _PlansSession()

    monkeypatch.setattr(plan_scope_selection, "resolve_plan_release_serving", fake_resolve)
    monkeypatch.setattr(plan_scope_selection, "_ptg2_npi_scope_table", lambda _t: "mrf.ptg2_v4_npi_scope")
    monkeypatch.setattr("api.provider_profile_snapshot.provider_directory_read_snapshot", fake_dir_snapshot)
    monkeypatch.setattr("db.connection.has_reader_session", lambda _req: False)


@pytest.mark.asyncio
async def test_scoped_plans_by_npi_returns_matched_releases(monkeypatch):
    """Scoped /npi/plans_by_npi/<npi> returns matched published hpplan_... entries and filters by year."""
    import json

    from sanic.request.parameters import RequestParameters

    plan_a, plan_b = "hpplan_" + "A" * 26, "hpplan_" + "B" * 26
    _setup_scoped_plans_by_npi_mocks(monkeypatch, plan_a, plan_b, "hprelease_" + "1" * 26, "hprelease_" + "2" * 26)

    plans_reply = await npi_module.get_plans_by_npi(
        SimpleNamespace(args=RequestParameters({"healthporta_plan_ids": [plan_a, plan_b]})),
        "1000000004",
    )
    assert plans_reply.status == 200 and plans_reply.headers["cache-control"] == "private, no-store"
    assert [entry["healthporta_plan_id"] for entry in json.loads(plans_reply.body)["plan_data"]] == [plan_a, plan_b]

    year_reply = await npi_module.get_plans_by_npi(
        SimpleNamespace(args=RequestParameters({"healthporta_plan_ids": [plan_a, plan_b], "year": ["2026"]})),
        "1000000004",
    )
    assert [entry["healthporta_plan_id"] for entry in json.loads(year_reply.body)["plan_data"]] == [plan_a]

    with pytest.raises(NotFound):
        await npi_module.get_plans_by_npi(
            SimpleNamespace(args=RequestParameters({"healthporta_plan_ids": [plan_a]})),
            "1000000099",
        )
