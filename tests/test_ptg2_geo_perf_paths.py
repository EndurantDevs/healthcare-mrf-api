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
    assert "zip_rank <= 12" in zcta_sql
    assert "ARRAY_AGG(DISTINCT zin.zip5) AS matched_zips" in zcta_sql
    assert "addr.zip5 = ANY(c.matched_zips)" in zcta_sql
    assert zcta_sql.count("mrf.npi_taxonomy") == 2  # once in ring1_candidates, once in ring2_candidates, 0 in LATERAL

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
