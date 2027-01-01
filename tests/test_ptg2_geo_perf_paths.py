# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for geo projection fast paths, ZCTA/candidate SQL, forward-first V4 selection, and reader caches."""

from __future__ import annotations

from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import OperationalError

from api import plan_release_readiness as readiness
from api import ptg2_geo_policy as geo_policy
from api import ptg2_geo_projection as geo_projection
from api import ptg2_serving as serving
from api import ptg_membership_reader as membership_reader
from api.endpoint import pricing as pricing_endpoint
from api.plan_release_serving import PlanReleaseSnapshotBinding
from api.ptg2_db_sidecars import ForwardReadBudget
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.provenance import (
    _can_use_zcta_reverse_npi_scan,
    _membership_candidate_npi_sql,
    _membership_zcta_npi_sql,
)
from api.ptg_serving.expansion import geo_rates
from api.ptg_serving.expansion.budgets import (
    _GeoRateSelectionBudget,
    _V4GeoRateForwardLimits,
    _V4ProviderExpansionRequestCaps,
)
from api.ptg_serving.hydration import membership_sql
from api.ptg_serving.hydration.membership_templates import _MembershipLocationQuery
from process.ptg_parts import ptg2_candidate_audit_cache as audit_cache


def _v4_tables(
    snapshot_id: str,
    snapshot_key: int,
    *,
    source_key: str = "src",
    plan_id: str = "plan_a",
    plan_market_type: str = "group",
) -> PTG2ServingTables:
    return PTG2ServingTables(
        snapshot_id=snapshot_id,
        arch_version="postgres_binary_v3",
        storage="ptg2_shared_blocks_v4",
        shared_snapshot_key=snapshot_key,
        storage_generation="shared_blocks_v4",
        cold_lookup_contract="ptg_v3_cold_v2",
        shared_block_layout="packed_snapshot_maps_v4",
        source_count=1,
        source_key=source_key,
        plan_id=plan_id,
        plan_market_type=plan_market_type,
    )


def _archive_bindings(schema: str = "mrf", tiger_schema: str = "reference_family_archive_" + "a" * 32):
    return {
        f"{schema}.npi_address": {"schema_name": schema, "table_name": "npi_address"},
        f"{schema}.mrf_address": {"schema_name": schema, "table_name": "mrf_address"},
        f"{schema}.doctor_clinician_address": {"schema_name": schema, "table_name": "doctor_clinician_address"},
        f"{schema}.geo_zip_lookup": {"schema_name": schema, "table_name": "geo_zip_lookup"},
        "tiger.zip_state": {"schema_name": tiger_schema, "table_name": "zip_state"},
        "tiger.zcta5": {"schema_name": tiger_schema, "table_name": "zcta5"},
    }


def _archive_signature(
    schema: str = "mrf",
    tiger_schema: str = "reference_family_archive_" + "a" * 32,
    npi_gen: list[object] | None = None,
):
    bindings = _archive_bindings(schema, tiger_schema)
    sig = {key: [entry["schema_name"], entry["table_name"]] for key, entry in bindings.items()}
    if npi_gen is not None:
        sig[f"{schema}.npi_result_generation"] = npi_gen
    return sig


def test_python_signature_matches_stored_bindings_and_fails_closed():
    bindings = _archive_bindings()
    lineage = "11111111-1111-1111-1111-111111111111"
    sig = _archive_signature(npi_gen=[lineage, 7])
    ok, point_ok, expected_npi, refs = geo_policy._python_signature_matches_stored_bindings(
        "mrf", geo_projection.GEO_ASSURANCE_VERSION, bindings, sig
    )
    assert ok is True
    assert point_ok is True
    assert expected_npi == [lineage, 7]
    assert len(refs) == 7

    # Non-archive tiger schema fails point_archive_valid while keeping state_valid True.
    tiger_bindings = _archive_bindings(tiger_schema="tiger")
    tiger_sig = _archive_signature(tiger_schema="tiger", npi_gen=[lineage, 7])
    ok2, point_ok2, _, _ = geo_policy._python_signature_matches_stored_bindings(
        "mrf", geo_projection.GEO_ASSURANCE_VERSION, tiger_bindings, tiger_sig
    )
    assert ok2 is True and point_ok2 is False

    # Wrong version or drifted signature fails closed.
    bad_ok, _, _, _ = geo_policy._python_signature_matches_stored_bindings("mrf", 99, bindings, sig)
    assert bad_ok is False
    drifted = dict(sig)
    drifted["extra_key"] = ["mrf", "other"]
    drifted_ok, _, _, _ = geo_policy._python_signature_matches_stored_bindings(
        "mrf", geo_projection.GEO_ASSURANCE_VERSION, bindings, drifted
    )
    assert drifted_ok is False


def test_projected_sql_shortcuts_factor_mutable_checks_and_skip_st_covers():
    validity = geo_projection.GeoProjectionValidity(
        schema_name="mrf", state_valid=True, point_valid=True, npi_valid=True
    )
    token = geo_projection.set_geo_projection_validity(validity)
    try:
        point_sql = geo_projection.projected_boolean_sql(
            "addr", "geo_point_coherent", schema_name="mrf", legacy_sql="ST_Covers(z.the_geom, pt)"
        )
        assert point_sql == "(addr.geo_assurance_version = 1 AND addr.geo_point_coherent IS TRUE)"
        assert "ST_Covers" not in point_sql

        identity_sql = geo_policy.provider_address_identity_coherence_sql("addr", schema_name="mrf")
        assert "addr.geo_identity_coherent IS TRUE" in identity_sql
        assert identity_sql.count("geo_zip_lookup") == 1

        assured_sql = geo_projection.projected_assured_address_sql("addr", schema_name="mrf")
        assert assured_sql is not None
        assert "addr.geo_evidence_source_id = 1" in assured_sql
        assert assured_sql.count("mrf.mrf_address") == 1
        assert assured_sql.count("mrf.doctor_clinician_address") == 1
    finally:
        geo_projection.reset_geo_projection_validity(token)


@pytest.mark.asyncio
async def test_provider_address_geo_references_reentrant_and_populates_validity():
    lineage = "22222222-2222-2222-2222-222222222222"
    state_payload = {
        "active_geo_assurance_version": 1,
        "active_dependency_bindings": _archive_bindings(),
        "active_relation_signature": _archive_signature(npi_gen=[lineage, 3]),
    }

    class _FakeSession:
        def __init__(self):
            self.scalar_calls = 0
            self.execute_calls = 0
            self.info = {}

        @asynccontextmanager
        async def begin_nested(self):
            yield

        async def scalar(self, statement, params=None):
            self.scalar_calls += 1
            sql = str(statement)
            if "to_regclass" in sql:
                return True
            if "jsonb_build_object" in sql:
                return state_payload
            return False

        async def execute(self, statement, params=None):
            self.execute_calls += 1
            sql = str(statement)
            if "all_plain_heaps" in sql:
                return SimpleNamespace(
                    first=lambda: SimpleNamespace(_mapping={"all_plain_heaps": True, "npi_generation": [lineage, 3]})
                )
            return SimpleNamespace(first=lambda: None)

    session = _FakeSession()
    async with geo_policy.provider_address_geo_references(
        session, schema_name="mrf", request_args={"zip5": "62701"}
    ) as outer_bindings:
        validity = geo_projection.active_geo_projection_validity("mrf")
        assert validity == geo_projection.GeoProjectionValidity("mrf", True, True, True)
        calls_after_outer = (session.scalar_calls, session.execute_calls)
        async with geo_policy.provider_address_geo_references(
            session, schema_name="mrf", request_args={"zip5": "62701"}
        ) as inner_bindings:
            assert inner_bindings == outer_bindings
            assert (session.scalar_calls, session.execute_calls) == calls_after_outer
    assert geo_projection.active_geo_projection_validity("mrf") is None


@pytest.mark.asyncio
async def test_geo_rates_and_membership_enter_geo_references_even_in_managed_scope(monkeypatch):
    entered_scopes = []

    @asynccontextmanager
    async def fake_geo_refs(session, *, schema_name, request_args=None):
        entered_scopes.append((schema_name, request_args.get("zip5") if request_args else None))
        yield None

    monkeypatch.setattr(membership_sql, "provider_address_geo_references", fake_geo_refs)
    monkeypatch.setattr(serving, "_require_strict_shared_v3", lambda _tables: None)
    monkeypatch.setattr(serving, "_membership_address_table_for_request", AsyncMock(return_value=None))

    session = SimpleNamespace(scalar=AsyncMock(return_value=False))
    tables = _v4_tables("snap_managed", 11)
    result = await membership_sql._membership_location_query(
        session,
        tables,
        {"zip5": "60601", "lat": "41.88", "long": "-87.62", "radius_miles": "25"},
        candidate_npis=None,
        limit=50,
    )
    assert result is None
    assert entered_scopes == [("mrf", "60601")]


def test_candidate_and_zcta_sql_deduplicate_taxonomy_and_use_matched_zips():
    query_ctx = _MembershipLocationQuery(
        address_table="mrf.entity_address_unified",
        npi_scope_table="mrf.ptg2_v4_npi_scope",
        filter_sql="TRUE",
        parameter_map={"geo_min_lat": 41.5, "geo_radius_miles": 25.0, "zip5": "60601"},
        distance_sql="0.0",
        knn_order_sql=None,
        address_assurance_sql="(addr.geo_assurance_version = 1 AND addr.geo_evidence_source_id = 1)",
        address_filter_sql="addr.type IN ('primary', 'secondary', 'practice', 'site') AND addr.npi IN (SELECT npi FROM mrf.npi_taxonomy)",
        provider_filter_sql="addr.npi IN (SELECT npi FROM mrf.npi_taxonomy)",
        zcta_relation_sql='ONLY "reference_family_archive_' + "a" * 32 + '"."zcta5"',
        address_only_filter_sql="addr.type IN ('primary', 'secondary', 'practice', 'site')",
        has_spatial_identity_coherence=True,
    )
    assert _can_use_zcta_reverse_npi_scan(query_ctx) is True
    zcta_sql = _membership_zcta_npi_sql(query_ctx)
    assert "ST_XMin" in zcta_sql and "ST_Centroid" not in zcta_sql
    assert "scoped_candidates AS MATERIALIZED" in zcta_sql
    assert "WHERE (zin.npi IN (SELECT npi FROM mrf.npi_taxonomy))" in zcta_sql
    assert "ARRAY_AGG(DISTINCT zin.zip5) AS matched_zips" in zcta_sql
    assert "addr.zip5 = ANY(c.matched_zips)" in zcta_sql
    assert zcta_sql.count("mrf.npi_taxonomy") == 1  # single-ring filtered ZCTA scans taxonomy once

    unfiltered_ctx = replace(query_ctx, provider_filter_sql="TRUE")
    unfiltered_zcta_sql = _membership_zcta_npi_sql(unfiltered_ctx)
    assert "zip_rank <= 12" in unfiltered_zcta_sql
    assert "ring1_distinct AS MATERIALIZED" in unfiltered_zcta_sql
    assert "ring2_distinct AS MATERIALIZED" in unfiltered_zcta_sql
    assert "(SELECT npi_map FROM ring1_stats) ? d.npi::text" in unfiltered_zcta_sql

    cand_ctx = replace(query_ctx, parameter_map={"candidate_npis": [1001], "geo_min_lat": 41.5})
    cand_sql = _membership_candidate_npi_sql(cand_ctx)
    assert "WITH scoped AS MATERIALIZED" in cand_sql
    assert cand_sql.count("mrf.npi_taxonomy") == 1  # pruned in scoped CTE only, never duplicated in LATERAL


@pytest.mark.asyncio
async def test_dense_reverse_graph_checks_hop2_and_propagates_errors(monkeypatch):
    tables = _v4_tables("snap_1", 42)
    monkeypatch.setattr(
        serving, "load_v4_graph_root", AsyncMock(return_value=SimpleNamespace(representation="exact_v1"))
    )

    # Hop-1 sparse (8.0), Hop-2 dense (200.0) -> product 1600 > 1024 -> dense!
    async def manifests(_session, *, snapshot_key, relation, schema_name):
        if relation == "npi_groups_exact":
            return SimpleNamespace(owner_count=100, logical_member_count=800)
        return SimpleNamespace(owner_count=100, logical_member_count=20000)

    monkeypatch.setattr(serving, "load_v4_relation_manifest", manifests)
    assert await geo_rates._is_v4_reverse_graph_dense(SimpleNamespace(execute=AsyncMock()), tables) is True

    # Database and shared-block integrity errors must propagate, never be swallowed.
    monkeypatch.setattr(
        serving,
        "load_v4_graph_root",
        AsyncMock(side_effect=OperationalError("SELECT 1", {}, Exception("boom"))),
    )
    with pytest.raises(OperationalError):
        await geo_rates._is_v4_reverse_graph_dense(SimpleNamespace(execute=AsyncMock()), tables)

    monkeypatch.setattr(serving, "load_v4_graph_root", AsyncMock(side_effect=PTG2SharedBlockError("corrupt")))
    with pytest.raises(PTG2SharedBlockError):
        await geo_rates._is_v4_reverse_graph_dense(SimpleNamespace(execute=AsyncMock()), tables)


def _install_forward_first_mocks(monkeypatch):
    """Install synthetic 3-tier rate/membership mocks and return call recorders."""
    rate_rows = [
        {"price_key": 1, "provider_set_global_id_128": "S_LARGE_MISS", "provider_count": 300},
        {"price_key": 2, "provider_set_global_id_128": "S_SMALL_HIT", "provider_count": 2},
        {"price_key": 3, "provider_set_global_id_128": "S_LARGE_HIT", "provider_count": 300},
    ]
    merge_calls: list[tuple[int, int]] = []
    npis_calls: list[tuple[tuple[str, ...], int, bool, bool]] = []

    async def fake_merge(_session, _tables, *, limit, offset, **_kwargs):
        merge_calls.append((offset, limit))
        return rate_rows[offset : offset + limit]

    async def fake_npis(_session, _tables, set_ids, *, limit_per_set, use_hot_prefixes=True, use_prefix_cache=True):
        npis_calls.append((tuple(set_ids), limit_per_set, use_hot_prefixes, use_prefix_cache))
        members_by_set = {
            "S_SMALL_HIT": (1001, 1002),
            "S_LARGE_MISS": tuple(range(5000, 5300)),
            "S_LARGE_HIT": tuple([2001] + list(range(6000, 6299))),
        }
        return {sid: members_by_set[sid][:limit_per_set] for sid in set_ids}

    async def fake_membership(_session, _tables, _args, *, candidate_npis, limit, offset):
        matched_rows = [{"npi": npi} for npi in candidate_npis if npi in {1002, 2001}]
        return matched_rows[:limit]

    monkeypatch.setattr(serving, "_merge_manifest_code_variant_rows", fake_merge)
    monkeypatch.setattr(serving, "_provider_npis_for_sets", fake_npis)
    monkeypatch.setattr(serving, "_membership_npi_rows", fake_membership)
    monkeypatch.setattr(serving, "_ptg2_manifest_id", lambda value: str(value))
    monkeypatch.setattr(serving, "_v4_hot_prefix_limits", lambda _tables: SimpleNamespace(target=201))
    monkeypatch.setattr(serving, "_ptg2_manifest_location_match_limit", lambda: 1000)
    return merge_calls, npis_calls


@pytest.mark.asyncio
async def test_forward_first_3tier_skips_cold_prefix_cache(monkeypatch):
    """Verify buffered prefetch, Tier 2 short-circuit, and use_prefix_cache=False on Tier 3."""
    tables = _v4_tables("snap_dense", 99)
    merge_calls, npis_calls = _install_forward_first_mocks(monkeypatch)
    budget = _GeoRateSelectionBudget(
        caps=_V4ProviderExpansionRequestCaps(
            rate_page_rows=64,
            maximum_rate_rows=256,
            maximum_provider_sets=64,
            maximum_graph_batches=16,
        ),
        maximum_candidate_members=100_000,
    )
    req = geo_rates._GeoRateSelectionRequest(
        args={"zip5": "62701"},
        code_rows=({"code_key": 1, "rate_count": 3},),
        network_names=[],
        target_count=2,
        descending=False,
        source_trace_set_hash=None,
    )
    selection = await geo_rates._select_forward_first_geo_rate_prefix(
        object(), tables, req, budget, declared_rate_count=3, maximum_rate_rows=256
    )
    assert selection is not None
    assert [rate_row["price_key"] for rate_row in selection.row_data] == [2, 3]
    assert selection.exhausted is False
    assert merge_calls == [(0, 3)]
    tier3_calls = [call for call in npis_calls if call[2] is False]
    assert len(tier3_calls) == 1
    assert tier3_calls[0][0] == ("S_LARGE_MISS",)
    assert tier3_calls[0][3] is False


@pytest.mark.asyncio
async def test_tier3_large_set_applies_v4_forward_limits_projection_scope(monkeypatch):
    """Tier-3 large-set resolution passes V4 scan_budget limits into projection scope."""
    tables = _v4_tables("snap_t3", 55)
    observed_limits: list[tuple[int, int, int, int]] = []

    @contextmanager
    def _fake_scope(*, maximum_members: int, maximum_pages: int, maximum_bytes: int, maximum_batches: int):
        observed_limits.append((maximum_members, maximum_pages, maximum_bytes, maximum_batches))
        yield None

    limits = _V4GeoRateForwardLimits(
        maximum_retained_memberships=100,
        maximum_projection_members=10_000,
        maximum_code_occurrences=100,
        maximum_code_sets=100,
        maximum_graph_batches=96,
        scan_budget=ForwardReadBudget(maximum_fragments=768, maximum_raw_payload_bytes=64 * 1024 * 1024),
    )
    monkeypatch.setattr(geo_rates, "_v4_geo_rate_forward_limits", lambda _tables: limits)
    monkeypatch.setattr(serving, "v4_graph_taxonomy_projection_scope", _fake_scope)
    monkeypatch.setattr(geo_rates, "_provider_npis_for_sets", AsyncMock(return_value={"S_BIG": (101, 102)}))
    monkeypatch.setattr(serving, "_provider_npis_for_sets", geo_rates._provider_npis_for_sets)
    monkeypatch.setattr(serving, "_membership_npi_rows", AsyncMock(return_value=[{"npi": 102}]))

    caps = _V4ProviderExpansionRequestCaps(
        rate_page_rows=64, maximum_rate_rows=256, maximum_provider_sets=64, maximum_graph_batches=16
    )
    budget = _GeoRateSelectionBudget(caps=caps, maximum_candidate_members=10_000)
    budget.provider_counts_by_id["S_BIG"] = 2
    state = geo_rates._ForwardSelectionState(
        budget=budget, hot_target=1, effective_max_batches=16, effective_max_sets=64
    )
    assert await geo_rates._resolve_tier3_large_set(object(), tables, {"zip5": "62701"}, "S_BIG", state) is True
    assert observed_limits == [(10_000, 768, 64 * 1024 * 1024, 96)]


def test_published_snapshot_cache_scope_isolation():
    class _DummyEngine:
        pass

    e1 = _DummyEngine()
    e2 = _DummyEngine()
    s1 = SimpleNamespace(get_bind=lambda: e1, info={})
    s2 = SimpleNamespace(get_bind=lambda: e2, info={})
    s_cand = SimpleNamespace(get_bind=lambda: e1, info={"ptg_snapshot_candidate_reads": {"snap": "x"}})

    with audit_cache.published_snapshot_cache_scope(s1, snapshot_id="snap", shared_snapshot_key=7) as scope1:
        with audit_cache.published_snapshot_cache_scope(s2, snapshot_id="snap", shared_snapshot_key=7) as scope2:
            assert scope2 == scope1
    with audit_cache.published_snapshot_cache_scope(s1, snapshot_id="snap", shared_snapshot_key=7) as scope_a:
        assert scope_a is not None
    with audit_cache.published_snapshot_cache_scope(s2, snapshot_id="snap", shared_snapshot_key=7) as scope_b:
        assert scope_b is not None and scope_a != scope_b
    with audit_cache.published_snapshot_cache_scope(s_cand, snapshot_id="snap", shared_snapshot_key=7) as scope_c:
        assert scope_c is None


@pytest.mark.asyncio
async def test_zip_context_cache_caches_hits_only_never_misses():
    pricing_endpoint.clear_pricing_catalog_cache()

    class _DummyEngine:
        pass

    engine = _DummyEngine()
    calls = []

    class _Session:
        def get_bind(self):
            return engine

        async def execute(self, statement):
            calls.append(str(statement))
            if len(calls) == 1:
                return SimpleNamespace(first=lambda: None)
            return SimpleNamespace(
                first=lambda: SimpleNamespace(
                    _mapping={
                        "zip5": "62701",
                        "state": "IL",
                        "city_lower": "springfield",
                        "latitude": 39.8,
                        "longitude": -89.65,
                    }
                )
            )

    session = _Session()
    assert await pricing_endpoint._lookup_zip_context(session, "62701") is None
    hit1 = await pricing_endpoint._lookup_zip_context(session, "62701")
    hit2 = await pricing_endpoint._lookup_zip_context(session, "62701")
    assert hit1 is not None and hit1 == hit2 and hit1["state"] == "IL"
    # First miss was NOT cached, second call populated cache, third hit cache without DB execute.
    assert len(calls) == 2
    pricing_endpoint.clear_pricing_catalog_cache()


@pytest.mark.asyncio
async def test_membership_reader_short_circuits_and_uses_reader_metadata_cache():
    session = SimpleNamespace(
        info={"api_reader_verified": True},
        scalar=AsyncMock(return_value=False),
    )
    assert await membership_reader._has_attached_membership_views(session) is False
    assert await membership_reader._has_attached_membership_views(session) is False
    assert session.scalar.await_count == 1
    assert ("ptg_membership", "has_pm_objects") in session.info["_reader_metadata_cache"]
    assert "relkind" not in str(membership_reader._HAS_MEMBERSHIP_VIEWS_SQL)
    assert "left(c.relname, 3) = 'pm_'" in str(membership_reader._HAS_MEMBERSHIP_VIEWS_SQL)


@pytest.mark.asyncio
async def test_release_binding_readiness_revalidates_cached_tables(monkeypatch):
    readiness.clear_release_binding_tables_cache()

    class _DummyEngine:
        pass

    engine = _DummyEngine()
    tables = _v4_tables("snap_rel", 77, source_key="src_a", plan_id="plan_a", plan_market_type="group")
    loader = AsyncMock(return_value=tables)
    monkeypatch.setattr(readiness, "snapshot_serving_tables", loader)
    monkeypatch.setattr(readiness, "_DEFAULT_SNAPSHOT_SERVING_TABLES", loader)
    monkeypatch.setattr(readiness, "current_snapshot_id", AsyncMock(return_value="snap_rel"))
    revalidator = AsyncMock(return_value=True)
    monkeypatch.setattr("api.ptg_serving.search.index._is_cached_network_serving_tables_current", revalidator)

    session = SimpleNamespace(get_bind=lambda: engine, info={"api_reader_verified": True})
    binding = PlanReleaseSnapshotBinding(0, "snap_rel", "src_a", "plan_a", "group", "in_network", True)
    assert await readiness.is_release_binding_serving_ready(session, binding) is True
    assert await readiness.is_release_binding_serving_ready(session, binding) is True
    assert loader.await_count == 1
    assert revalidator.await_count == 1

    async def _is_current_after_cache_clear(_session, _tables_by_id):
        readiness.clear_release_binding_tables_cache()
        return True

    monkeypatch.setattr(
        "api.ptg_serving.search.index._is_cached_network_serving_tables_current", _is_current_after_cache_clear
    )
    assert await readiness.is_release_binding_serving_ready(session, binding) is True
    assert loader.await_count == 1
    readiness.clear_release_binding_tables_cache()


@pytest.mark.asyncio
async def test_dense_forward_budget_overrun_falls_back_to_reverse_and_caps_batches(monkeypatch):
    """Unexpanded forward caps match sealed graph batches, and dense overruns try reverse selection."""
    from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded

    tables = _v4_tables("snap_dense_fb", 88)
    caps = _V4ProviderExpansionRequestCaps(
        rate_page_rows=64, maximum_rate_rows=256, maximum_provider_sets=64, maximum_graph_batches=4
    )
    budget = _GeoRateSelectionBudget(caps=caps, maximum_candidate_members=10_000)
    monkeypatch.setattr(serving, "_v4_hot_prefix_limits", lambda _t: SimpleNamespace(target=100))
    state = geo_rates._new_forward_selection_state(tables, budget, maximum_rate_rows=256)
    assert state.effective_max_batches == 4

    expected = geo_rates._GeoRateSelection(({"price_key": 9},), False)
    monkeypatch.setattr(geo_rates, "_is_v4_reverse_graph_dense", AsyncMock(return_value=True))
    monkeypatch.setattr(
        geo_rates, "_select_forward_first_geo_rate_prefix", AsyncMock(side_effect=PTG2OnlineWorkBudgetExceeded("cap"))
    )
    monkeypatch.setattr(geo_rates, "_select_bounded_geo_rate_scope", AsyncMock(return_value=expected))
    monkeypatch.setattr(serving, "_geo_rate_selection_budget", lambda _t: _GeoRateSelectionBudget(caps, 10_000))
    req = geo_rates._GeoRateSelectionRequest(
        code_rows=({"code_key": 1, "rate_count": 1},),
        args={"zip5": "62701"},
        network_names=[],
        target_count=1,
        descending=False,
    )
    assert await geo_rates._select_geo_rate_request(object(), tables, req) == expected


@pytest.mark.asyncio
async def test_v4_slice_only_member_decode_and_lateral_block_query():
    """V4 member decoding unpacks only the requested owner slice and block reads use LATERAL pruning."""
    import struct
    from typing import Any, cast

    from api import ptg2_shared_blocks as shared_blocks
    from api import ptg2_v4_graph as v4_graph

    member_bytes = struct.pack("<6I", 10, 20, 30, 5, 15, 25)
    validated_bytes, entry_count = v4_graph._validated_member_page_payload(
        member_bytes, entry_count=6, maximum_entries=16
    )
    assert validated_bytes == member_bytes
    assert entry_count == 6

    lookup = cast(
        Any,
        SimpleNamespace(
            relation="group_npis_exact",
            allowed_member_keys=None,
            manifest=SimpleNamespace(members_per_page=16),
        ),
    )
    decoded = v4_graph._decode_v4_owner_members(lookup, 3, 3, {0: (validated_bytes, entry_count)})
    assert decoded == (5, 15, 25)
    filtered = v4_graph._decode_v4_owner_members(
        lookup, 0, 3, {0: (validated_bytes, entry_count)}, allowed_members=frozenset({20})
    )
    assert filtered == (20,)
    bad_bytes = struct.pack("<3I", 10, 10, 20)
    with pytest.raises(shared_blocks.PTG2SharedBlockError):
        v4_graph._decode_v4_owner_members(lookup, 0, 3, {0: (bad_bytes, 3)})

    captured_queries: list[str] = []

    class _RecordingSession:
        async def execute(self, stmt, _params=None):
            captured_queries.append(str(stmt))
            return []

    streamed_records = [
        record
        async for record in shared_blocks._stream_shared_physical_records(_RecordingSession(), "mrf", [b"\x01" * 32])
    ]
    assert streamed_records == []
    assert captured_queries and "CROSS JOIN LATERAL" in captured_queries[0]
    assert "block_hash = req.block_hash" in captured_queries[0]


def _fake_v4_manifest(relation: str, owner_count: int, member_count: int) -> SimpleNamespace:
    """Build a synthetic V4 relation manifest for Tier-3 cost-model unit tests."""
    return SimpleNamespace(
        snapshot_key=91,
        relation=relation,
        owner_base=0,
        owner_count=owner_count,
        vector_member_count=member_count,
        logical_member_count=member_count,
        locator_owner_span=1365,
        members_per_page=4096,
    )


def _tier3_test_state(counts_by_sid: dict[str, int], max_members: int) -> geo_rates._ForwardSelectionState:
    """Create a pre-seeded forward state for direct Tier-3 unit tests."""
    caps = _V4ProviderExpansionRequestCaps(64, 256, 64, 64)
    budget = _GeoRateSelectionBudget(caps=caps, maximum_candidate_members=max_members)
    budget.provider_counts_by_id.update(counts_by_sid)
    state = geo_rates._ForwardSelectionState(
        budget=budget, hot_target=201, effective_max_sets=64, effective_max_batches=64
    )
    state.set_key_by_id.update({sid: idx + 1 for idx, sid in enumerate(counts_by_sid)})
    return state


@pytest.mark.asyncio
async def test_direct_tier3_batches_small_groups_without_reverse_geo(monkeypatch):
    """Small-group direct V4 Tier 3 resolves in one batch without scanning local geo."""
    from api.ptg2_v4_graph import V4GraphRoot
    from api.ptg_serving.expansion import geo_rates_tier3 as tier3

    tables = _v4_tables("snap_t3", 91)
    sid_a, sid_b = "a" * 32, "b" * 32
    session = SimpleNamespace(execute=AsyncMock(), get_bind=lambda: object())
    root = V4GraphRoot(snapshot_key=91, representation="direct_v1", map_digest=b"\x00" * 32)
    monkeypatch.setattr(serving, "load_v4_graph_root", AsyncMock(return_value=root))
    monkeypatch.setattr(
        serving, "load_v4_relation_manifest", AsyncMock(return_value=_fake_v4_manifest("group_npis_exact", 500, 5_000))
    )

    async def _fake_lookup_small(_session, *, relation, owner_keys, **_kwargs):
        return {1: (10, 11), 2: (12,)} if relation == "set_groups_direct" else {10: (100,), 11: (101,), 12: (102,)}

    async def _has_fake_probe_match(_session, _tables, _args, npis, match_map):
        for npi in npis:
            match_map[int(npi)] = int(npi) == 1000000102
        return True

    monkeypatch.setattr(tier3, "lookup_v4_relation_members", _fake_lookup_small)
    monkeypatch.setattr(
        tier3, "v4_npi_values_for_keys", AsyncMock(return_value={100: 1000000100, 101: 1000000101, 102: 1000000102})
    )
    state_small = _tier3_test_state({sid_a: 300, sid_b: 300}, max_members=10_000)
    rate_rows = [
        {"provider_set_global_id_128": sid_a, "_ptg_provider_set_key": 1, "provider_count": 300},
        {"provider_set_global_id_128": sid_b, "_ptg_provider_set_key": 2, "provider_count": 300},
    ]
    callbacks = tier3._Tier3PageCallbacks(
        bounded_reverse_fn=AsyncMock(side_effect=AssertionError("small-group path must not call reverse geo")),
        probe_npis_fn=_has_fake_probe_match,
        probe_chunks_fn=AsyncMock(),
    )
    assert (
        await tier3.resolve_direct_tier3_page(
            session, tables, {"zip5": "60601"}, rate_rows, state_small, normalized_target=1, callbacks=callbacks
        )
        is True
    )
    assert state_small.eligibility_by_set == {sid_a: False, sid_b: True}


@pytest.mark.asyncio
async def test_direct_tier3_uses_meet_in_the_middle_for_dense_groups(monkeypatch):
    """Dense direct V4 Tier 3 chooses Meet-in-the-Middle npi_groups_exact over group_npis_exact."""
    from api.ptg2_v4_graph import V4GraphRoot
    from api.ptg_serving.expansion import geo_rates_tier3 as tier3

    tables = _v4_tables("snap_t3", 91)
    sid_a, sid_b = "a" * 32, "b" * 32
    session = SimpleNamespace(execute=AsyncMock(), get_bind=lambda: object())
    root = V4GraphRoot(snapshot_key=91, representation="direct_v1", map_digest=b"\x00" * 32)
    monkeypatch.setattr(serving, "load_v4_graph_root", AsyncMock(return_value=root))
    dense_group = _fake_v4_manifest("group_npis_exact", 800_000, 120_000_000)
    dense_npi = _fake_v4_manifest("npi_groups_exact", 160_000, 120_000_000)

    async def _load_dense_manifest(_session, *, relation, **_kwargs):
        return dense_group if relation == "group_npis_exact" else dense_npi

    queried_relations: list[str] = []

    async def _fake_lookup_mitm(_session, *, relation, owner_keys, **_kwargs):
        queried_relations.append(relation)
        if relation == "set_groups_direct":
            return {1: tuple(range(1000, 1500)), 2: tuple(range(2000, 2500))}
        if relation == "npi_groups_exact":
            return {7: (2042, 9999)}
        raise AssertionError(f"unexpected relation: {relation}")

    monkeypatch.setattr(serving, "load_v4_relation_manifest", _load_dense_manifest)
    monkeypatch.setattr(tier3, "lookup_v4_relation_members", _fake_lookup_mitm)
    monkeypatch.setattr(tier3, "v4_npi_keys_for_values", AsyncMock(return_value={1000000999: 7}))
    state_dense = _tier3_test_state({sid_a: 15_000, sid_b: 12_000}, max_members=100_000)
    state_dense.tier3_forward_probed_members = tier3._DENSE_FORWARD_TIER3_MEMBER_CAP
    rate_rows = [
        {"provider_set_global_id_128": sid_a, "_ptg_provider_set_key": 1, "provider_count": 15_000},
        {"provider_set_global_id_128": sid_b, "_ptg_provider_set_key": 2, "provider_count": 12_000},
    ]
    callbacks = tier3._Tier3PageCallbacks(
        bounded_reverse_fn=AsyncMock(return_value=((1000000999,), True)),
        probe_npis_fn=AsyncMock(),
        probe_chunks_fn=AsyncMock(),
    )
    assert (
        await tier3.resolve_direct_tier3_page(
            session, tables, {"zip5": "62701"}, rate_rows, state_dense, normalized_target=1, callbacks=callbacks
        )
        is True
    )
    assert queried_relations == ["set_groups_direct", "npi_groups_exact"]
    assert state_dense.eligibility_by_set == {sid_a: False, sid_b: True}
    assert state_dense.local_npi_set == frozenset({1000000999})
    assert state_dense.local_first_members == frozenset({2042, 9999})


def test_oversized_code_filter_skip_bounds_and_zcta_sql_rewrites(monkeypatch):
    """Code-filter skip honors set/shard bounds and ZCTA SQL uses circle pruning and zip-state map."""
    from api import ptg2_geo_projection as geo_proj
    from api.ptg_serving.address import provenance as prov

    tables = _v4_tables("snap_skip", 92)
    caps = _V4ProviderExpansionRequestCaps(64, 256, 64, 64)
    budget = _GeoRateSelectionBudget(caps=caps, maximum_candidate_members=10_000)
    fwd_limits = _V4GeoRateForwardLimits(
        maximum_retained_memberships=65_536,
        maximum_projection_members=131_072,
        maximum_code_occurrences=6_700,
        maximum_code_sets=6_600,
        maximum_graph_batches=32,
        scan_budget=ForwardReadBudget(maximum_fragments=256, maximum_raw_payload_bytes=4 * 1024 * 1024),
    )
    assert geo_rates._can_skip_oversized_code_filter(tables, (10,), tuple(range(1, 300)), budget, fwd_limits) is True
    assert geo_rates._can_skip_oversized_code_filter(tables, (10,), tuple(range(1, 6_602)), budget, fwd_limits) is False
    scattered_sets = tuple(i * 1024 for i in range(1, 80))
    assert geo_rates._can_skip_oversized_code_filter(tables, (10,), scattered_sets, budget, fwd_limits) is False

    issuer_sql = geo_proj.independent_issuer_sql("geo_mrf.source_issuer_names")
    assert "COALESCE(cardinality(geo_mrf.source_issuer_names), 0) >= 2" in issuer_sql
    mrf_sql = geo_proj._legacy_mrf_evidence_sql("addr", "mrf")
    assert "addr.address_key IS NOT NULL" in mrf_sql

    canon_zip = geo_policy._canonical_zip_state_sql("addr", "mrf")
    qc = _MembershipLocationQuery(
        address_table="mrf.entity_address_unified",
        npi_scope_table="mrf.ptg2_v4_npi_scope",
        filter_sql="TRUE",
        parameter_map={"zip5": "60601", "geo_min_lat": 41.5, "geo_radius_miles": 25.0},
        distance_sql="0.0",
        knn_order_sql=None,
        address_assurance_sql="(addr.geo_assurance_version = 1)",
        address_filter_sql=f"addr.type IN ('primary', 'secondary', 'practice', 'site') AND {canon_zip}",
        zcta_relation_sql="tiger.zcta5",
        address_only_filter_sql=f"addr.type IN ('primary', 'secondary', 'practice', 'site') AND {canon_zip}",
        has_spatial_identity_coherence=True,
    )
    rendered = prov._membership_zcta_npi_sql(qc)
    assert "eligible_zip_state_map AS MATERIALIZED" in rendered
    assert "LEAST(GREATEST(CAST(:geo_long AS double precision)" in rendered
    assert "geo_zip_lookup AS address_zip" not in rendered


class _DummyBindEngine:
    """Weakref-capable dummy bind token for session-scoped cache tests."""


class _FakeCacheReaderSession:
    """Minimal verified-reader session fake recording DB execute counts for cache tests."""

    def __init__(self, sid_hex: str) -> None:
        self._engine = _DummyBindEngine()
        self._sid_hex = sid_hex
        self.info: dict[str, object] = {"api_reader_verified": True}
        self.execute_calls = 0

    def get_bind(self):
        return self._engine

    @asynccontextmanager
    async def begin_nested(self):
        yield

    async def execute(self, stmt, _params=None):
        self.execute_calls += 1
        sql = str(stmt)
        if "provider_set_global_id_128" in sql:
            return [
                {
                    "provider_set_key": 7,
                    "provider_set_global_id_128": bytes.fromhex(self._sid_hex),
                    "provider_count": 42,
                    "network_names": ["Net A"],
                    "prefix_member_count": None,
                    "prefix_member_digest": None,
                }
            ]
        if "code_catalog" in sql:
            return [{"code_system": "CPT", "code": "70551", "display_name": "MRI Brain", "short_description": "MRI"}]
        return []


@pytest.mark.asyncio
async def test_provider_set_code_scope_and_catalog_caches_on_verified_reader():
    """Verified reader sessions cache provider-set metadata, sealed code rows, and code catalog."""
    from api import ptg2_code_scope as code_scope
    from api.ptg_serving.manifests import scope as manifest_scope
    from api.ptg_serving.search import manifest_response as resp_mod
    from api.reader_metadata_cache import clear_reader_metadata_cache

    clear_reader_metadata_cache()
    tables = _v4_tables("snap_cache_test", 93)
    sid_hex = "c" * 32
    fake_session = _FakeCacheReaderSession(sid_hex)

    id_map = await manifest_scope._provider_set_ids_for_keys(fake_session, tables, [7])
    assert id_map == {7: sid_hex}
    assert fake_session.execute_calls == 1

    meta_map = await manifest_scope._provider_set_metadata_for_ids(fake_session, tables, [sid_hex])
    assert meta_map[sid_hex].provider_set_key == 7
    assert meta_map[sid_hex].provider_count == 42
    rate_entries = [{"provider_set_global_id_128": sid_hex}]
    await manifest_scope._hydrate_provider_set_network_names(fake_session, tables, rate_entries)
    assert rate_entries[0]["network_names"] == ["Net A"]
    assert fake_session.execute_calls == 1

    details_1 = await resp_mod._procedure_details_for_rows(
        fake_session, [{"reported_code_system": "CPT", "reported_code": "70551"}]
    )
    details_2 = await resp_mod._procedure_details_for_rows(
        fake_session, [{"reported_code_system": "CPT", "reported_code": "70551"}]
    )
    assert details_1 == details_2 == {("CPT", "70551"): {"procedure_name": "MRI Brain", "procedure_description": "MRI"}}
    assert fake_session.execute_calls == 2

    clear_reader_metadata_cache()
    assert not manifest_scope._PROVIDER_SET_CACHE_BY_KEY
    assert not code_scope._SEALED_CODE_ROWS_CACHE


@pytest.mark.asyncio
async def test_cache_keys_isolate_logical_snapshots_and_allowed_only_validates(monkeypatch):
    """Logical snapshot IDs separate shared-physical caches and allowed-only releases validate readiness."""
    from api import plan_release_serving as prs
    from api import ptg2_code_scope as code_scope
    from api.ptg_serving.manifests import scope as manifest_scope

    fake_session = _FakeCacheReaderSession("d" * 32)
    tables_a = _v4_tables("snap_logical_a", 99)
    tables_b = _v4_tables("snap_logical_b", 99)
    key_a = code_scope._sealed_code_cache_key(
        fake_session,
        tables_a,
        code_relation="mrf.ptg2_v3_code",
        shared_snapshot_key=99,
        requested_plan="plan_a",
        plan_market_type="group",
        system="CPT",
        reported_code_values=("70551",),
    )
    key_b = code_scope._sealed_code_cache_key(
        fake_session,
        tables_b,
        code_relation="mrf.ptg2_v3_code",
        shared_snapshot_key=99,
        requested_plan="plan_a",
        plan_market_type="group",
        system="CPT",
        reported_code_values=("70551",),
    )
    assert key_a is not None and key_b is not None and key_a != key_b
    assert manifest_scope._provider_set_cache_prefix(
        fake_session, tables_a
    ) != manifest_scope._provider_set_cache_prefix(fake_session, tables_b)

    allowed_binding = PlanReleaseSnapshotBinding(0, "snap_allowed", "src", "plan_a", "group", "allowed_amounts", True)
    allowed_only = prs.PlanReleaseServingSelection(
        serving_revision_id="rev-1",
        plan_release_id="hprelease_" + "0" * 26,
        healthporta_plan_id="hpplan_" + "0" * 26,
        plan_version_id=None,
        release_month="2026-12",
        release_status="published",
        binding_set_digest="0" * 64,
        bindings=(allowed_binding,),
    )
    readiness_mock = AsyncMock(return_value=False)
    monkeypatch.setattr(prs, "_is_release_binding_set_serving_ready", readiness_mock)
    assert await prs.validate_plan_release_serving_tables(fake_session, allowed_only) is None
    readiness_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_tier3_respects_candidate_budget_for_batch_and_reverse_probe(monkeypatch):
    """Tier 3 uses sequential resolution when batch exceeds budget and reserves forward capacity."""
    from api.ptg2_v4_graph import V4GraphRoot
    from api.ptg_serving.expansion import geo_rates_tier3 as tier3

    tables = _v4_tables("snap_t3_budget", 91)
    sid_a, sid_b = "a" * 32, "b" * 32
    session = SimpleNamespace(execute=AsyncMock(), get_bind=lambda: object())
    root = V4GraphRoot(snapshot_key=91, representation="direct_v1", map_digest=b"\x00" * 32)
    monkeypatch.setattr(serving, "load_v4_graph_root", AsyncMock(return_value=root))
    monkeypatch.setattr(
        serving, "load_v4_relation_manifest", AsyncMock(return_value=_fake_v4_manifest("group_npis_exact", 500, 5_000))
    )

    async def _lookup_small(_session, *, relation, owner_keys, **_kwargs):
        return {1: (10,), 2: (11,)} if relation == "set_groups_direct" else {10: (100,), 11: (101,)}

    monkeypatch.setattr(tier3, "lookup_v4_relation_members", _lookup_small)
    monkeypatch.setattr(tier3, "v4_npi_values_for_keys", AsyncMock(return_value={100: 1000000100}))
    state_tight = _tier3_test_state({sid_a: 2000, sid_b: 2000}, max_members=3000)
    state_tight.checked_prefix_by_set[sid_a] = tuple(range(201))
    state_tight.checked_prefix_by_set[sid_b] = tuple(range(201))
    state_tight.budget.candidate_members = 402
    rate_rows = [
        {"provider_set_global_id_128": sid_a, "_ptg_provider_set_key": 1, "provider_count": 2000},
        {"provider_set_global_id_128": sid_b, "_ptg_provider_set_key": 2, "provider_count": 2000},
    ]
    callbacks = tier3._Tier3PageCallbacks(
        bounded_reverse_fn=AsyncMock(),
        probe_npis_fn=AsyncMock(side_effect=AssertionError("over-budget batch must fall back to sequential")),
        probe_chunks_fn=AsyncMock(return_value=True),
    )
    assert (
        await tier3.resolve_direct_tier3_page(
            session, tables, {"zip5": "60601"}, rate_rows, state_tight, normalized_target=1, callbacks=callbacks
        )
        is True
    )
    assert state_tight.eligibility_by_set == {sid_a: True}

    reverse_limits: list[int] = []

    async def _bounded_reverse(_session, _tables, _args, candidate_limit):
        reverse_limits.append(candidate_limit)
        return tuple(range(candidate_limit)), False

    ctx_state = _tier3_test_state({sid_a: 1000}, max_members=3000)
    ctx_state.checked_prefix_by_set[sid_a] = tuple(range(201))
    ctx_state.budget.candidate_members = 201
    ctx = tier3._Tier3GraphContext(session, tables, {"zip5": "60601"}, 91, "mrf", ctx_state)
    scope = await tier3._load_tier3_reverse_geo_scope(ctx, _bounded_reverse, reserved_forward_members=799)
    assert scope is not None and scope[1] is False
    assert reverse_limits == [2000]
    assert ctx_state.budget.maximum_candidate_members - ctx_state.budget.candidate_members == 799


def test_fenced_bbox_prepends_subplan_free_conjunct_and_filtered_zcta_splits_nppes():
    """Fenced address filter prepends a top-level bbox conjunct and filtered ZCTA splits NPPES assurance."""
    from api.ptg_serving.address import provenance as prov
    from api.ptg_serving.address.models import _ptg2_geo_dwithin_sql

    dwithin_sql = _ptg2_geo_dwithin_sql("addr.lat", "addr.long")
    location_sql = geo_policy.provider_address_location_filter_sql(
        "addr",
        schema_name="mrf",
        exact_zip_predicate="addr.zip5 = :zip5",
        radius_predicates=["addr.lat IS NOT NULL", "addr.long IS NOT NULL", dwithin_sql],
    )
    assert location_sql is not None
    validity = geo_projection.GeoProjectionValidity("mrf", state_valid=True, point_valid=True, npi_valid=True)
    token = geo_projection.set_geo_projection_validity(validity)
    try:
        assured_sql = geo_projection.projected_assured_address_sql("addr", schema_name="mrf")
        assert assured_sql is not None
        qc = _MembershipLocationQuery(
            address_table="mrf.entity_address_unified",
            npi_scope_table="mrf.ptg2_v4_npi_scope",
            filter_sql=location_sql,
            parameter_map={"zip5": "60601", "geo_min_lat": 41.5, "geo_radius_miles": 25.0},
            distance_sql="0.0",
            knn_order_sql=None,
            address_assurance_sql=assured_sql,
            address_filter_sql=f"addr.type IN ('primary', 'secondary', 'practice', 'site') AND {location_sql}",
            provider_filter_sql="addr.npi IN (SELECT npi FROM mrf.npi_taxonomy)",
            zcta_relation_sql="tiger.zcta5",
            address_only_filter_sql=f"addr.type IN ('primary', 'secondary', 'practice', 'site') AND {location_sql}",
            has_spatial_identity_coherence=True,
        )
        fenced = prov._fenced_bbox_address_filter_sql(qc)
        assert fenced.startswith("(((addr.zip5 = :zip5 AND addr.lat IS NULL AND addr.long IS NULL) OR ")
        assert f"(SELECT {dwithin_sql} OFFSET 0)" in fenced
        zcta_sql = prov._membership_zcta_npi_sql(qc)
        assert "filtered_addrs AS MATERIALIZED" in zcta_sql
        assert "nppes_assured AS MATERIALIZED" in zcta_sql
        assert "fallback_candidates AS MATERIALIZED" in zcta_sql
        assert "(SELECT npi_map FROM nppes_stats) ? addr.npi::text" in zcta_sql
        assert "fallback_assured AS MATERIALIZED" in zcta_sql
        assert zcta_sql.count("mrf.npi_taxonomy") == 1
    finally:
        geo_projection.reset_geo_projection_validity(token)


def _install_dense_tier3_mocks(monkeypatch):
    """Install synthetic dense direct_v1 V4 graph mocks for Tier-3 tests."""
    from api.ptg2_v4_graph import V4GraphRoot
    from api.ptg_serving.expansion import geo_rates_tier3 as tier3

    tables = _v4_tables("snap_t3_v2", 95)
    session = SimpleNamespace(execute=AsyncMock(), get_bind=lambda: object())
    root = V4GraphRoot(snapshot_key=95, representation="direct_v1", map_digest=b"\x00" * 32)
    dense_group = _fake_v4_manifest("group_npis_exact", 800_000, 120_000_000)
    dense_npi = _fake_v4_manifest("npi_groups_exact", 160_000, 120_000_000)
    monkeypatch.setattr(serving, "load_v4_graph_root", AsyncMock(return_value=root))
    monkeypatch.setattr(
        serving,
        "load_v4_relation_manifest",
        AsyncMock(
            side_effect=lambda _s, *, relation, **_kw: dense_group if relation == "group_npis_exact" else dense_npi
        ),
    )

    async def _lookup_dense(_session, *, relation, owner_keys, **_kwargs):
        if relation == "set_groups_direct":
            return {1: tuple(range(100, 300)), 2: tuple(range(400, 600))}
        if relation == "group_npis_exact":
            return {gk: (1000 + gk,) for gk in owner_keys}
        raise AssertionError(f"unexpected relation: {relation}")

    monkeypatch.setattr(tier3, "lookup_v4_relation_members", _lookup_dense)
    monkeypatch.setattr(
        tier3,
        "v4_npi_values_for_keys",
        AsyncMock(side_effect=lambda _s, *, npi_keys, **_kw: {k: 10**9 + k for k in npi_keys}),
    )
    return tier3, session, tables


@pytest.mark.asyncio
async def test_direct_tier3_dense_medium_set_resolves_forward(monkeypatch):
    """Dense Tier-3 probes medium sets forward in cost order without calling reverse-geo."""
    tier3, session, tables = _install_dense_tier3_mocks(monkeypatch)
    sid_a, sid_b = "a" * 32, "b" * 32

    async def _has_chunk_match(_session, _tables, _args, probe_npis, match_map):
        for npi in probe_npis:
            match_map[int(npi)] = int(npi) == 10**9 + 1105
        return (10**9 + 1105) in probe_npis

    state_dense = _tier3_test_state({sid_a: 6_000, sid_b: 5_000}, max_members=100_000)
    rate_rows = [
        {"provider_set_global_id_128": sid_a, "_ptg_provider_set_key": 1, "provider_count": 6_000},
        {"provider_set_global_id_128": sid_b, "_ptg_provider_set_key": 2, "provider_count": 5_000},
    ]
    callbacks = tier3._Tier3PageCallbacks(
        bounded_reverse_fn=AsyncMock(side_effect=AssertionError("dense medium set should resolve forward")),
        probe_npis_fn=AsyncMock(),
        probe_chunks_fn=_has_chunk_match,
    )
    assert (
        await tier3.resolve_direct_tier3_page(
            session, tables, {"zip5": "60601"}, rate_rows, state_dense, normalized_target=1, callbacks=callbacks
        )
        is True
    )
    assert state_dense.eligibility_by_set == {sid_a: True}


@pytest.mark.asyncio
async def test_direct_tier3_chunked_mitm_falls_back_to_intersections(monkeypatch):
    """Oversized MITM member estimates fall back cleanly to group_npis_exact intersections."""
    tier3, session, tables = _install_dense_tier3_mocks(monkeypatch)
    sid_a = "a" * 32
    intersections = AsyncMock(return_value={100: (50,)})
    monkeypatch.setattr(tier3, "lookup_v4_relation_intersections", intersections)
    monkeypatch.setattr(
        tier3,
        "v4_npi_keys_for_values",
        AsyncMock(return_value={2_000_000_000 + idx: idx for idx in range(1, 2_001)}),
    )
    state_huge = _tier3_test_state({sid_a: 20_000}, max_members=100_000)
    state_huge.tier3_forward_probed_members = tier3._DENSE_FORWARD_TIER3_MEMBER_CAP
    rate_rows = [{"provider_set_global_id_128": sid_a, "_ptg_provider_set_key": 1, "provider_count": 20_000}]
    callbacks = tier3._Tier3PageCallbacks(
        bounded_reverse_fn=AsyncMock(return_value=(tuple(range(2_000_000_001, 2_000_002_001)), True)),
        probe_npis_fn=AsyncMock(),
        probe_chunks_fn=AsyncMock(),
    )
    assert (
        await tier3.resolve_direct_tier3_page(
            session, tables, {"zip5": "60601"}, rate_rows, state_huge, normalized_target=1, callbacks=callbacks
        )
        is True
    )
    assert state_huge.eligibility_by_set == {sid_a: True}
    intersections.assert_awaited_once()


@pytest.mark.asyncio
async def test_tier3_mitm_preserves_fallback_batch_and_deducts_speculative_charge(monkeypatch):
    """Chunked MITM reserves a fallback batch and speculative misses are deducted from remaining charges."""
    tier3, session, tables = _install_dense_tier3_mocks(monkeypatch)
    sid_a = "a" * 32
    intersections = AsyncMock(return_value={100: (50,)})
    monkeypatch.setattr(tier3, "lookup_v4_relation_intersections", intersections)
    monkeypatch.setattr(tier3, "v4_npi_keys_for_values", AsyncMock(return_value={2_000_000_001: 1}))

    # Only 1 batch remains: MITM skips so sequential intersection fallback still has a batch.
    state_tight = _tier3_test_state({sid_a: 20_000}, max_members=100_000)
    state_tight.effective_max_batches = 1
    state_tight.tier3_forward_probed_members = tier3._DENSE_FORWARD_TIER3_MEMBER_CAP
    rate_rows = [{"provider_set_global_id_128": sid_a, "_ptg_provider_set_key": 1, "provider_count": 20_000}]
    callbacks = tier3._Tier3PageCallbacks(
        bounded_reverse_fn=AsyncMock(return_value=((2_000_000_001,), True)),
        probe_npis_fn=AsyncMock(),
        probe_chunks_fn=AsyncMock(),
    )
    assert (
        await tier3.resolve_direct_tier3_page(
            session, tables, {"zip5": "60601"}, rate_rows, state_tight, normalized_target=1, callbacks=callbacks
        )
        is True
    )
    assert state_tight.eligibility_by_set == {sid_a: True}
    intersections.assert_awaited_once()

    # Speculative misses deduct from _remaining_tier3_members so later full-set charges do not double-count.
    state_spec = _tier3_test_state({sid_a: 10_000}, max_members=10_000)
    ctx = tier3._Tier3GraphContext(session, tables, {"zip5": "60601"}, 95, "mrf", state_spec)
    assert (
        await tier3._probe_set_speculative_chunks(
            ctx, sid_a, tuple(range(100, 110)), AsyncMock(return_value=False), remaining_probe_cap=5_000
        )
        is False
    )
    assert state_spec.speculative_charged_by_set[sid_a] == 10
    assert tier3._remaining_tier3_members((sid_a,), state_spec) == 9_990
    assert state_spec.budget.candidate_members + tier3._remaining_tier3_members((sid_a,), state_spec) == 10_000


@pytest.mark.asyncio
async def test_oversized_unfiltered_probe_hands_off_on_exhausted_reverse_scope(monkeypatch):
    """Unfiltered oversized probe hands off to oversized scope on exhausted reverse-geo without duplicate SQL."""
    from api.ptg_serving.expansion.geo_rates_forward import _carry_reverse_geo_scope_to_budget

    tables = _v4_tables("snap_handover", 96)
    caps = _V4ProviderExpansionRequestCaps(64, 256, 64, 64)
    budget = _GeoRateSelectionBudget(caps=caps, maximum_candidate_members=10_000)
    monkeypatch.setattr(serving, "_geo_rate_selection_budget", lambda _t: _GeoRateSelectionBudget(caps, 10_000))
    monkeypatch.setattr(serving, "_v4_hot_prefix_limits", lambda _t: SimpleNamespace(target=201))
    monkeypatch.setattr(serving, "_ptg2_manifest_location_match_limit", lambda: 5_000)
    monkeypatch.setattr(serving, "_is_ptg2_provider_filter_requested", lambda _args: False)

    async def _fake_forward(_session, _tables, _req, _budget, _declared, *, maximum_rate_rows, resume=None):
        assert resume is not None and resume.state.stop_on_exhausted_reverse_scope is True
        resume.state.reverse_geo_scope = ((111, 222), True)
        resume.state.reverse_geo_limit = 5_000
        resume.state.handover_to_oversized = True
        resume.state.resume_rate_offset = 0
        return geo_rates._GeoRateSelection((), exhausted=False)

    monkeypatch.setattr(geo_rates, "_select_forward_first_geo_rate_prefix", _fake_forward)
    req = geo_rates._GeoRateSelectionRequest(
        code_rows=({"code_key": 1, "rate_count": 300},),
        args={"zip5": "62701"},
        network_names=[],
        target_count=10,
        descending=False,
    )
    is_decided, selection, page0_state, _rows = await geo_rates._try_oversized_page0_probe(
        SimpleNamespace(execute=AsyncMock(), get_bind=lambda: object()),
        tables,
        req,
        declared_rate_count=300,
        fallback_max_rows=1024,
        normalized_target=10,
    )
    assert is_decided is False and selection is None and page0_state is not None
    assert page0_state.handover_to_oversized is True

    _carry_reverse_geo_scope_to_budget(page0_state, budget)
    assert budget.reverse_geo_scope == ((111, 222), True, 5_000)

    # Non-exhausted scope loaded with a shrunk limit must NOT be carried over to a full-limit budget.
    shrunk_state = geo_rates._ForwardSelectionState(
        budget=budget, hot_target=201, effective_max_sets=64, effective_max_batches=64
    )
    shrunk_state.reverse_geo_scope = ((111,), False)
    shrunk_state.reverse_geo_limit = 500
    fresh_budget = _GeoRateSelectionBudget(caps=caps, maximum_candidate_members=10_000)
    _carry_reverse_geo_scope_to_budget(shrunk_state, fresh_budget)
    assert fresh_budget.reverse_geo_scope is None
