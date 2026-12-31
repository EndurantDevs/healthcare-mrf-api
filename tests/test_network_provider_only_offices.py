# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for read-time public-office discovery on provider-only canonical networks."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import InvalidUsage
from sqlalchemy import select
from sqlalchemy.dialects import postgresql

from api import network_address_scope as scope_module
from api import provider_collection_network_contract as collection_contract
from api import provider_detail_network_metadata as metadata_module
from api import provider_geo_search as geo_search_module
from api import provider_geo_sql as geo_sql_module
from api import provider_list_sql as list_sql_module
from api.network_provider_only_scope import (
    PO_DISCOVERY_VERSION,
    NetworkProviderOnlyScope,
    combined_discovery_address_relation_sql,
    combined_point_hydration_address_relation_sql,
    custom_shadow_exclusion_sql,
    eligible_provider_only_npi_sql,
    has_verified_provider_only_npis,
    has_verified_provider_only_offices,
    merge_address_rows_by_location,
    mixed_provider_only_npi_sql,
    provider_only_evidence_probe_sql,
    public_base_address_relation_sql,
    pure_provider_only_npi_probe_sql,
    pure_provider_only_npi_sql,
    resolve_network_provider_only_scope,
    resolve_point_provider_only_npis,
    scoped_public_base_statement,
    spatial_eligible_po_npis_ctes_sql,
)
from api.npi_address_score_helpers import has_list_implicit_v5_scores, needs_scoped_column_warm
from api.provider_batch import _verified_po_batch_members
from db.models import EntityAddressUnified
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_geo_search,
    bind_compact_network_stats,
)
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_network_catalog_read import RegistryNetworkCatalogError

_CANDIDATE_ID = "00000000-0000-0000-0000-000000000017"
_SCHEMA = "network_candidate_00000000000000000000000000000017"
_NPI = 1234567890
_ADDR_OFFICE = "11111111-1111-4111-8111-111111111111"
_ADDR_PUBLIC = "22222222-2222-4222-8222-222222222222"


def _compact_manifest(*, base_table: str = "entity_address_unified", with_custom: bool = True, with_geo: bool = True):
    base = CompactAddressRelation("mrf", base_table)
    custom = CompactAddressRelation(_SCHEMA, "entity_address_unified") if with_custom else None
    layout = CompactNetworkLayout(
        ref_map=CompactAddressRelation(_SCHEMA, "network_slice_ref"),
        base=base,
        artifacts=(CompactEdgeArtifact(_CANDIDATE_ID, _SCHEMA),),
        custom=custom,
    )
    if with_geo:
        bind_compact_geo_search(layout, CompactAddressRelation(_SCHEMA, "network_geo_search"))
        object.__setattr__(layout, "_geo_search_has_address_scores", True)
    manifest = PinnedNetworkServingManifest(
        17,
        _CANDIDATE_ID,
        _SCHEMA,
        1,
        {},
        5,
        "a" * 64,
        base,
    )
    object.__setattr__(manifest, "_compact_layout", layout)
    object.__setattr__(manifest, "_supports_location_lookup", True)
    object.__setattr__(manifest, "_factored_membership", True)
    return manifest


def _po_scope(
    *,
    office_ids: tuple[int, ...] = (),
    pure_po_ids: tuple[int, ...] = (200,),
    mixed_ids: tuple[int, ...] = (),
    base_table: str = "entity_address_unified",
    with_custom: bool = True,
    is_factored: bool = True,
) -> NetworkProviderOnlyScope:
    return NetworkProviderOnlyScope(
        schema_name=_SCHEMA,
        office_network_ids=office_ids,
        pure_po_network_ids=pure_po_ids,
        mixed_network_ids=mixed_ids,
        base_schema="mrf",
        base_table=base_table,
        custom_schema=_SCHEMA if with_custom else None,
        custom_table="entity_address_unified" if with_custom else None,
        is_factored_membership=is_factored,
        uses_live_base=(base_table == "entity_address_unified"),
    )


@pytest.mark.asyncio
async def test_resolve_po_scope_classifies_shapes():
    manifest = _compact_manifest()

    # Pure office -> returns None (zero overhead on pure office path).
    driver_office = SimpleNamespace(
        fetchval=AsyncMock(return_value=True),
        fetch=AsyncMock(return_value=[{"network_id": 10, "has_office": True, "has_po": False}]),
    )
    assert await resolve_network_provider_only_scope(driver_office, manifest, (10,)) is None

    # Pure provider-only -> is_pure_provider_only.
    driver_po = SimpleNamespace(
        fetchval=AsyncMock(return_value=True),
        fetch=AsyncMock(return_value=[{"network_id": 200, "has_office": False, "has_po": True}]),
    )
    po = await resolve_network_provider_only_scope(driver_po, manifest, (200,))
    assert po is not None
    assert po.is_pure_provider_only and not po.is_combined and po.uses_live_base
    assert po.office_network_ids == () and po.pure_po_network_ids == (200,) and po.mixed_network_ids == ()

    # Multi-network mix (office + pure PO + mixed) -> is_combined.
    driver_mix = SimpleNamespace(
        fetchval=AsyncMock(return_value=True),
        fetch=AsyncMock(
            return_value=[
                {"network_id": 10, "has_office": True, "has_po": False},
                {"network_id": 20, "has_office": False, "has_po": True},
                {"network_id": 30, "has_office": True, "has_po": True},
            ]
        ),
    )
    mixed = await resolve_network_provider_only_scope(driver_mix, manifest, (10, 20, 30))
    assert mixed is not None
    assert mixed.is_combined and not mixed.is_pure_provider_only
    assert mixed.office_network_ids == (10, 30)
    assert mixed.pure_po_network_ids == (20,)
    assert mixed.mixed_network_ids == (30,)


@pytest.mark.asyncio
async def test_resolve_po_scope_fallbacks_and_stats():
    manifest = _compact_manifest()
    driver_po = SimpleNamespace(
        fetchval=AsyncMock(return_value=True),
        fetch=AsyncMock(return_value=[{"network_id": 200, "has_office": False, "has_po": True}]),
    )

    # Missing evidence table (legacy schema) -> returns None gracefully.
    driver_missing = SimpleNamespace(fetchval=AsyncMock(return_value=False), fetch=AsyncMock())
    assert await resolve_network_provider_only_scope(driver_missing, manifest, (200,)) is None
    driver_missing.fetch.assert_not_awaited()

    # Non-DB mock driver without fetchval/fetch -> returns None safely.
    assert await resolve_network_provider_only_scope(object(), manifest, (200,)) is None

    # Retained historical base heap -> uses_live_base is False.
    retained_manifest = _compact_manifest(base_table="entity_address_unified_retained_42")
    po_ret = await resolve_network_provider_only_scope(driver_po, retained_manifest, (200,))
    assert po_ret is not None and not po_ret.uses_live_base

    # Non-compact (flat) manifest -> returns None cleanly (no column-order UNION mismatches).
    flat_manifest = PinnedNetworkServingManifest(
        17, _CANDIDATE_ID, _SCHEMA, 1, {}, 5, "a" * 64, CompactAddressRelation(_SCHEMA, "entity_address_unified")
    )
    assert await resolve_network_provider_only_scope(driver_po, flat_manifest, (200,)) is None

    # network_stats_summary classification uses summary counts first (prevents misclassifying pure-office networks).
    stats_manifest = _compact_manifest()
    bind_compact_network_stats(stats_manifest.compact_layout, _SCHEMA)
    driver_stats = SimpleNamespace(
        fetchval=AsyncMock(return_value=True),
        fetchrow=AsyncMock(return_value={"evidence_ok": True, "stats_ok": True, "catalog_ok": False}),
        fetch=AsyncMock(return_value=[{"network_id": 10, "has_office": True, "has_po": False}]),
    )
    assert await resolve_network_provider_only_scope(driver_stats, stats_manifest, (10,)) is None
    assert "network_stats_summary" in driver_stats.fetch.await_args.args[0]


def test_sql_builders_enforce_safe_cast_and_anti_join():
    pure = _po_scope(pure_po_ids=(200,))
    pure_sql = pure_provider_only_npi_sql(pure)
    assert "CASE WHEN _po.provider_id ~ '^[0-9]{10}$' THEN _po.provider_id::bigint END" in pure_sql
    assert "SELECT DISTINCT" in pure_sql
    assert "_po.provider_system = 'npi'" in pure_sql

    pub_sql = public_base_address_relation_sql(pure)
    assert "_po_base.row_origin <> 'network_custom'" in pub_sql
    assert "_po_base.row_origin IN ('base','ptg_overlay')" in pub_sql
    assert "'{}'::integer[] AS \"canonical_network_ids\"" in pub_sql
    assert "_po_custom.location_key = _po_base.location_key" in pub_sql

    # Factored mixed network anti-join uses network_set_dict + network_office_membership + custom NPI guard.
    mixed = _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True)
    mixed_sql = mixed_provider_only_npi_sql(mixed)
    assert "network_set_dict" in mixed_sql and "network_office_membership" in mixed_sql
    assert "_ho.network_id = _ev.network_id" in mixed_sql
    assert "provider_location_binding" in mixed_sql

    # Spatial-first mixed CTE evaluates anti-join on spatial survivors only.
    spatial_ctes = spatial_eligible_po_npis_ctes_sql(mixed, spatial_cte_name="native_eligible_geo")
    assert "_po_spatial_npis AS MATERIALIZED" in spatial_ctes
    assert "_po_spatial_has_office AS MATERIALIZED" in spatial_ctes
    assert "_ho.network_id = _ev.network_id" in spatial_ctes

    # Flat (non-factored) mixed network without custom table only queries network_membership (never absent candidate heap).
    mixed_flat = _po_scope(office_ids=(30,), pure_po_ids=(), mixed_ids=(30,), with_custom=False, is_factored=False)
    flat_sql = mixed_provider_only_npi_sql(mixed_flat)
    assert "network_membership" in flat_sql and "network_office_membership" not in flat_sql
    assert "entity_address_unified" not in flat_sql

    # O(log N) PK probe for non-projected fallback geo reads.
    probe_sql = pure_provider_only_npi_probe_sql(pure)
    assert "lpad((a.npi)::text, 10, '0')" in probe_sql and "network_provider_only_evidence" in probe_sql

    # Point hydration combined SQL bounds lateral reads to pn.npi without nationwide scans.
    point_hyd = combined_point_hydration_address_relation_sql("(SELECT * FROM office_lookup)", mixed)
    assert "pn.npi" in point_hyd and "_po_mixed_sets" not in point_hyd

    # Union of pure + mixed.
    both = _po_scope(office_ids=(30,), pure_po_ids=(20,), mixed_ids=(30,))
    both_sql = eligible_provider_only_npi_sql(both)
    assert "UNION" in both_sql

    # Discovery union gives explicit offices precedence on location_key (using lookup relation),
    # and skips duplicate probe for single-mixed-only selections (strictly disjoint NPIs).
    disc_sql = combined_discovery_address_relation_sql(
        "(SELECT * FROM office_arm)", both, office_lookup_relation_sql="(SELECT * FROM office_lookup)"
    )
    assert "_disc_dup.location_key = _disc_po.location_key" in disc_sql and "office_lookup" in disc_sql
    single_mixed_disc = combined_discovery_address_relation_sql("(SELECT * FROM office_arm)", mixed)
    assert "_disc_dup" not in single_mixed_disc
    assert custom_shadow_exclusion_sql(_po_scope(with_custom=False), "a") == ""


def test_mixed_po_bounded_custom_anti_join_and_evidence_probe():
    """Verify mixed PO builders avoid Cartesian set scans and push evidence-PK pre-filters."""
    from api.network_provider_only_npi import _initial_po_geo_filters

    mixed = _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True)
    both = _po_scope(office_ids=(30,), pure_po_ids=(20,), mixed_ids=(30,), is_factored=True)

    mixed_sql = mixed_provider_only_npi_sql(mixed)
    assert "_po_mixed_ev_pids AS MATERIALIZED" in mixed_sql and "JOIN _po_mixed_sets _cms" not in mixed_sql

    spatial_ctes = spatial_eligible_po_npis_ctes_sql(mixed, spatial_cte_name="native_eligible_geo")
    assert (
        "_po_spatial_mixed_pids AS MATERIALIZED (SELECT DISTINCT provider_id, npi FROM _po_spatial_mixed_ev)"
        in spatial_ctes
    )
    assert "JOIN _po_spatial_mixed_sets _cms" not in spatial_ctes

    assert "_po_mixed_sets" not in combined_discovery_address_relation_sql("(SELECT * FROM office_arm)", mixed)
    assert "_po_mixed_sets" not in combined_discovery_address_relation_sql("(SELECT * FROM office_arm)", both)

    mixed_probe = provider_only_evidence_probe_sql(mixed)
    assert "_po_mixed_network_ids" in mixed_probe and "_po_pure_network_ids" not in mixed_probe
    both_probe = provider_only_evidence_probe_sql(both)
    assert "_po_pure_network_ids" in both_probe and "_po_mixed_network_ids" in both_probe

    filters_with_proj, member_sql = _initial_po_geo_filters(mixed, [], provider_search=SimpleNamespace())
    assert member_sql is None and any("network_provider_only_evidence" in clause for clause in filters_with_proj)
    filters_no_proj, member_sql_no_proj = _initial_po_geo_filters(both, [], provider_search=None)
    assert member_sql_no_proj is None and any("_po_pure_network_ids" in clause for clause in filters_no_proj)


def test_combined_ordered_list_page_splits_arms_with_top_limit():
    """Verify combined /npi/all page splits office and PO arms with per-arm ORDER BY + LIMIT."""
    from api.network_provider_only_npi import combined_ordered_list_page_sql

    mixed = _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True)
    both = _po_scope(office_ids=(100, 300), pure_po_ids=(200,), mixed_ids=(300,), is_factored=True)

    state_sql = combined_ordered_list_page_sql(
        both, "(SELECT * FROM office_lookup)", ["c.type IN ('primary')", "state_name = :state"]
    )
    assert state_sql.count("ORDER BY npi LIMIT (CAST(:limit AS bigint) + CAST(:start AS bigint))") == 3
    assert (
        state_sql.count(
            "GROUP BY _po.provider_id ORDER BY _po.provider_id LIMIT (CAST(:limit AS bigint) + CAST(:start AS bigint))"
        )
        == 2
    )
    assert "CROSS JOIN LATERAL" in state_sql and "unnest(CAST(:_po_mixed_network_ids AS integer[]))" in state_sql
    assert "_po_pure_network_ids" in state_sql and "_po_mixed_network_ids" in state_sql
    assert "ORDER BY npi LIMIT :limit OFFSET :start" in state_sql and "_po_off_prefix_page" not in state_sql

    prefix_sql = combined_ordered_list_page_sql(
        mixed,
        "(SELECT * FROM office_lookup)",
        ["c.type IN ('primary')"],
        office_prefix_membership_sql="EXISTS (SELECT 1 FROM office_dict WHERE location_key = office.location_key)",
    )
    assert "_po_off_prefix_page AS MATERIALIZED" in prefix_sql and "_po_off_prefix_filled" in prefix_sql

    manifest = _compact_manifest()
    with scope_module.network_address_read_scope(manifest, (300,), provider_only=mixed) as scope:
        disc_rel = scope_module.scoped_discovery_address_relation_sql()
        unfiltered = list_sql_module._provider_plain_network_page(
            scope, {}, ["c.type IN ('primary')"], "mrf", 10, is_plain=True, address_source=(f"{disc_rel} as c", True)
        )
        assert unfiltered is not None
        assert "_po_off_prefix_page" in unfiltered[2]("ignored") and "pn.npi" in unfiltered[3]
        state_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"state": "IL"},
            ["c.type IN ('primary')", "state_name = :state"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert state_plan is not None and "_po_off_prefix_page" not in state_plan[2]("ignored")
        zip_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"zip_code": "60601"},
            ["c.type IN ('primary')"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert zip_plan is None


def test_scoped_public_base_statement_rewrites_unified_table_with_public_guard():
    po = _po_scope(pure_po_ids=(200,), with_custom=True)
    stmt = select(EntityAddressUnified.npi, EntityAddressUnified.address_key).where(EntityAddressUnified.npi == _NPI)
    rewritten = scoped_public_base_statement(stmt, po)
    compiled = str(rewritten.compile(dialect=postgresql.dialect()))
    assert 'ONLY "mrf"."entity_address_unified"' in compiled
    assert "row_origin IN ('base','ptg_overlay')" in compiled
    assert "_po_custom.location_key" in compiled


def test_merge_address_rows_by_location_prefers_explicit_office_rows():
    office_rows = [{"location_key": "aa", "address_key": _ADDR_OFFICE, "tag": "office"}]
    public_rows = [
        {"location_key": "aa", "address_key": _ADDR_OFFICE, "tag": "public_dup_loc"},
        {"location_key": "bb", "address_key": _ADDR_OFFICE, "tag": "public_dup_addr"},
        {"location_key": "cc", "address_key": _ADDR_PUBLIC, "tag": "public_new_1"},
        {"location_key": "dd", "address_key": _ADDR_PUBLIC, "tag": "public_new_2"},
        {"location_key": "cc", "address_key": _ADDR_PUBLIC, "tag": "public_dup_same_loc"},
    ]
    merged_rows = merge_address_rows_by_location(office_rows, public_rows)
    # Explicit office wins on location_key/address_key; distinct public variants sharing a new address_key survive.
    assert [entry["tag"] for entry in merged_rows] == ["office", "public_new_1", "public_new_2"]


def test_network_address_scope_parameters_relations_cache_key_and_plural_plan_guards():
    manifest = _compact_manifest()
    pure = _po_scope(pure_po_ids=(200,))
    combined = _po_scope(office_ids=(10,), pure_po_ids=(20,), mixed_ids=())

    # Plural plan parameters rejected alongside network_ids; managed collection rejects plan_release_id + selector.
    for field in ("healthporta_plan_ids", "plan_release_ids"):
        req = SimpleNamespace(query_string=f"network_ids=10&{field}=hpplan_01TEST")
        with pytest.raises(InvalidUsage, match="one explicit network selector namespace"):
            scope_module._request_selector(req, None)
    for kind in ("list", "geo"):
        with pytest.raises(ValueError, match="managed_collection_query_invalid"):
            collection_contract.parse_managed_collection_query(
                {
                    "kind": kind,
                    "native_query": {"plan_release_id": "hprelease_" + "0" * 26},
                    "selector": {"namespace": "canonical", "values": [200]},
                }
            )

    with scope_module.network_address_read_scope(manifest, (200,), provider_only=pure):
        assert scope_module.scoped_address_insurance_predicate() == "TRUE"
        pub_rel = scope_module.scoped_public_base_address_relation_sql()
        assert pub_rel is not None
        assert scope_module.is_scoped_address_relation(pub_rel)
        # Public base relation must NEVER be redirected to office-only network_geo_search.
        assert scope_module.scoped_geo_search_relation_sql(pub_rel) is None
        params = scope_module.scoped_address_parameters({"limit": 25})
        assert params["_po_pure_network_ids"] == [200]
        assert params["_po_office_network_ids"] == []
        with pytest.raises(ValueError, match="network_address_reserved_parameter"):
            scope_module.scoped_address_parameters({"_po_pure_network_ids": [999]})
        cache_key = scope_module.scoped_address_cache_key("base")
        assert PO_DISCOVERY_VERSION in cache_key and "p=200" in cache_key

    with scope_module.network_address_read_scope(manifest, (10, 20), provider_only=combined):
        office_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        geo_rel = scope_module.scoped_geo_search_relation_sql(office_rel)
        assert geo_rel is not None and ":_po_office_network_ids" in geo_rel
        caps = scope_module.scoped_geo_search_capabilities()
        assert caps["search_network_ids"] == (10,)

    # Office-only scope rejects spoofed PO params.
    with scope_module.network_address_read_scope(manifest, (10,)):
        with pytest.raises(ValueError, match="network_address_reserved_parameter"):
            scope_module.scoped_address_parameters({"_po_pure_network_ids": [10]})


class _DummyConnScope:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, *_args):
        return False


@pytest.mark.asyncio
async def test_request_geo_search_gating_for_po_scopes(monkeypatch):
    manifest = _compact_manifest()
    fake_search = geo_search_module.ProviderGeoSearch(
        "mrf.provider_geo_search_g50", has_address_score=True, has_telehealth_only=True
    )
    geo_search_mock = AsyncMock(return_value=fake_search)
    monkeypatch.setattr(geo_search_module, "current_provider_geo_search", geo_search_mock)

    # Pure office -> disabled (None).
    with scope_module.network_address_read_scope(manifest, (10,)):
        office_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        assert await geo_search_module.request_geo_search(_DummyConnScope(), office_rel, schema="mrf") is None

    # Live-base pure PO -> enabled (returns g50) AND passes require_current_inputs=True.
    pure = _po_scope(pure_po_ids=(200,))
    with scope_module.network_address_read_scope(manifest, (200,), provider_only=pure):
        pub_rel = scope_module.scoped_public_base_address_relation_sql()
        assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_rel, schema="mrf") is fake_search
        assert geo_search_mock.await_args is not None
        assert geo_search_mock.await_args.kwargs["require_current_inputs"] is True
        # Pre-layout-10 projections lacking public-origin filtering are rejected for PO scopes.
        stale_layout_search = geo_search_module.ProviderGeoSearch(
            "mrf.provider_geo_search_g49", layout=9, has_address_score=True, has_telehealth_only=True
        )
        monkeypatch.setattr(
            geo_search_module, "current_provider_geo_search", AsyncMock(return_value=stale_layout_search)
        )
        assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_rel, schema="mrf") is None
        # Layout-10 projections lacking is_telehealth_only are also rejected.
        legacy_modality_search = geo_search_module.ProviderGeoSearch(
            "mrf.provider_geo_search_g48", layout=10, has_address_score=True, has_telehealth_only=False
        )
        monkeypatch.setattr(
            geo_search_module, "current_provider_geo_search", AsyncMock(return_value=legacy_modality_search)
        )
        assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_rel, schema="mrf") is None
        monkeypatch.setattr(geo_search_module, "current_provider_geo_search", geo_search_mock)

    # Retained-base pure PO -> disabled (None; falls back to pinned retained base).
    retained = _po_scope(pure_po_ids=(200,), base_table="entity_address_unified_retained_42")
    ret_manifest = _compact_manifest(base_table="entity_address_unified_retained_42")
    with scope_module.network_address_read_scope(ret_manifest, (200,), provider_only=retained):
        pub_rel = scope_module.scoped_public_base_address_relation_sql()
        assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_rel, schema="mrf") is None


@pytest.mark.asyncio
async def test_request_geo_search_gating_for_unfiltered_managed_scopes(monkeypatch):
    """Unfiltered custom-free live-base managed scopes use provider_geo_search; retained/custom/legacy do not."""
    fake_search = geo_search_module.ProviderGeoSearch(
        "mrf.provider_geo_search_g50", has_address_score=True, has_telehealth_only=True
    )
    geo_search_mock = AsyncMock(return_value=fake_search)
    monkeypatch.setattr(geo_search_module, "current_provider_geo_search", geo_search_mock)

    live_no_custom = _compact_manifest(with_custom=False)
    with scope_module.network_address_read_scope(
        live_no_custom, None, access_scope_sha256="b" * 64, excluded_network_ids=()
    ):
        pub_geo_rel = scope_module.scoped_default_public_geo_relation_sql()
        assert pub_geo_rel is not None
        assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_geo_rel, schema="mrf") is fake_search
        assert geo_search_mock.await_args is not None
        assert geo_search_mock.await_args.kwargs["require_current_inputs"] is True
        for rejected_search in (
            geo_search_module.ProviderGeoSearch(
                "mrf.provider_geo_search_g49", layout=9, has_address_score=True, has_telehealth_only=True
            ),
            geo_search_module.ProviderGeoSearch(
                "mrf.provider_geo_search_g48", layout=10, has_address_score=True, has_telehealth_only=False
            ),
        ):
            monkeypatch.setattr(
                geo_search_module, "current_provider_geo_search", AsyncMock(return_value=rejected_search)
            )
            assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_geo_rel, schema="mrf") is None
        monkeypatch.setattr(geo_search_module, "current_provider_geo_search", geo_search_mock)

    # Retained-base unfiltered managed scope -> disabled (None; must not cross generations).
    retained_no_custom = _compact_manifest(base_table="entity_address_unified_retained_42", with_custom=False)
    with scope_module.network_address_read_scope(
        retained_no_custom, None, access_scope_sha256="b" * 64, excluded_network_ids=()
    ):
        pub_geo_rel = scope_module.scoped_default_public_geo_relation_sql()
        assert pub_geo_rel is not None
        assert await geo_search_module.request_geo_search(_DummyConnScope(), pub_geo_rel, schema="mrf") is None

    # Live-base unfiltered managed scope with custom offices -> disabled (None).
    live_with_custom = _compact_manifest(with_custom=True)
    with scope_module.network_address_read_scope(
        live_with_custom, None, access_scope_sha256="b" * 64, excluded_network_ids=()
    ):
        full_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        assert await geo_search_module.request_geo_search(_DummyConnScope(), full_rel, schema="mrf") is None

    # Legacy checksum scope -> disabled (None).
    with scope_module.network_address_read_scope(
        live_no_custom, (10,), access_scope_sha256="b" * 64, legacy_checksums=(99,)
    ):
        legacy_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        assert await geo_search_module.request_geo_search(_DummyConnScope(), legacy_rel, schema="mrf") is None


@pytest.mark.asyncio
async def test_combined_geo_sql_and_continuation_disabled(monkeypatch):
    """Verify combined office+PO geo SQL dedup/hydration and disabled bounded continuation."""
    manifest = _compact_manifest()
    combined = _po_scope(office_ids=(10,), pure_po_ids=(), mixed_ids=(10,))
    with scope_module.network_address_read_scope(manifest, (10,), provider_only=combined):
        office_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        pub_rel = scope_module.scoped_public_base_address_relation_sql()
        po_branch = geo_sql_module.NearbySqlQuery(
            taxonomy_conditions="1=1",
            extra_clause="\n          AND a.address_score >= 45",
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql=pub_rel,
            geo_precision_clause="",
            geo_type_clause="",
            search_table_sql="mrf.provider_geo_search_g50",
            search_provider_facts=True,
            search_has_address_score=True,
            po_spatial_scope=combined,
            address_has_inferred_npi=True,
        )
        combined_query = geo_sql_module.NearbySqlQuery(
            taxonomy_conditions="1=1",
            extra_clause="\n          AND a.max_network_score >= 45",
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql=office_rel,
            geo_precision_clause="",
            geo_type_clause="",
            search_table_sql=scope_module.scoped_geo_search_relation_sql(office_rel),
            combined_po_branch=po_branch,
            include_total=True,
            address_has_inferred_npi=True,
        )
        page_sql = geo_sql_module.build_native_nearby_sql(combined_query, use_search_page=True)
        assert "_office_eligible_geo AS MATERIALIZED" in page_sql and "_po_eligible_geo AS MATERIALIZED" in page_sql
        assert "DISTINCT ON (npi_code, address_key)" in page_sql and "_geo_arm ASC" in page_sql
        assert "page_geo._geo_arm = 0" in page_sql and "page_geo._geo_arm = 1" in page_sql
        assert "_po_spatial_has_office AS MATERIALIZED" in page_sql and "AS _geo_total" in page_sql
        assert (
            "SELECT COUNT(*) AS total_count FROM native_eligible_geo;"
            in geo_sql_module.build_native_nearby_count_sql(combined_query)
        )
        monkeypatch.setattr(
            geo_sql_module,
            "build_nearby_page_edge_sql",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("bounded continuation must be disabled")),
        )
        conn = SimpleNamespace(all=AsyncMock(return_value=[]))
        batch_rows = await geo_sql_module.fetch_nearby_batch(
            conn,
            combined_query,
            " AND (a.cursor_distance_meters, a.npi_code, a.address_key) > (1.0, 1, '00000000-0000-0000-0000-000000000000')",
            {"radius": 10.0, "cursor_distance_meters": 0.5},
            {"use_search_page": True, "legacy_page_clauses": None},
            is_requested_continuation=True,
        )
        assert batch_rows == [] and conn.all.await_count == 1


def test_list_shortcuts_bypassed_and_v5_score_gating_for_provider_only():
    manifest = _compact_manifest(with_geo=False)
    pure = _po_scope(pure_po_ids=(200,))
    with scope_module.network_address_read_scope(manifest, (200,), provider_only=pure) as scope:
        pub_rel = scope_module.scoped_public_base_address_relation_sql()
        assert list_sql_module._is_unified_address_table(pub_rel)
        assert list_sql_module._provider_indexed_location_address(scope, pub_rel, "mrf", "60601", False) == (
            False,
            pub_rel,
        )
        assert list_sql_module._provider_network_count_plan(
            scope, pub_rel, {"state": "IL"}, ["c.type IN ('primary')"], taxonomy_filter_count=0
        ) == (None, pub_rel, {})
        assert (
            list_sql_module._provider_plain_network_page(
                scope, {"state": "IL"}, ["c.type IN ('primary')"], "mrf", 50, is_plain=True
            )
            is None
        )
        # Pure PO checks global_logit on base columns rather than office-only network_geo_search.
        assert has_list_implicit_v5_scores(True, {"global_logit", "confidence_score"}, scope) is True
        assert has_list_implicit_v5_scores(True, {"confidence_score"}, scope) is False
        assert needs_scoped_column_warm(scope) is True


@pytest.mark.asyncio
async def test_metadata_projection_pure_office_and_pure_po(monkeypatch):
    manifest = _compact_manifest()
    pure = _po_scope(pure_po_ids=(200,))
    session = SimpleNamespace(in_transaction=lambda: True)

    # 1) Pure office with missing office membership -> still fails closed (503).
    monkeypatch.setattr(metadata_module, "_read_memberships", AsyncMock(return_value={}))
    with scope_module.network_address_read_scope(manifest, (10,), access_scope_sha256="b" * 64):
        with pytest.raises(RegistryNetworkCatalogError):
            await metadata_module.project_managed_collection_metadata(
                session,
                manifest,
                [{"npi": _NPI, "address_key": _ADDR_PUBLIC}],
                include_sources=False,
                include_evidence=False,
            )

    # 2) Pure PO with verified PO public office -> emits network_memberships: [].
    verify_ok = AsyncMock(return_value=True)
    monkeypatch.setattr("api.network_provider_only_scope.has_verified_provider_only_offices", verify_ok)
    with scope_module.network_address_read_scope(manifest, (200,), access_scope_sha256="b" * 64, provider_only=pure):
        projected = await metadata_module.project_managed_collection_metadata(
            session,
            manifest,
            [{"npi": _NPI, "address_key": _ADDR_PUBLIC, "plans_network_array": [999]}],
            include_sources=False,
            include_evidence=False,
        )
        assert projected[0]["network_memberships"] == []
        assert "plans_network_array" not in projected[0]
        verify_ok.assert_awaited_once()

    # 3) Pure PO when verifier fails (e.g., non-public/custom office or non-member NPI) -> fails closed (503).
    monkeypatch.setattr(
        "api.network_provider_only_scope.has_verified_provider_only_offices", AsyncMock(return_value=False)
    )
    with scope_module.network_address_read_scope(manifest, (200,), access_scope_sha256="b" * 64, provider_only=pure):
        with pytest.raises(RegistryNetworkCatalogError):
            await metadata_module.project_managed_collection_metadata(
                session,
                manifest,
                [{"npi": _NPI, "address_key": _ADDR_PUBLIC}],
                include_sources=False,
                include_evidence=False,
            )


@pytest.mark.asyncio
async def test_metadata_projection_combined_and_zero_address(monkeypatch):
    manifest = _compact_manifest()
    pure = _po_scope(pure_po_ids=(200,))
    combined = _po_scope(office_ids=(10,), pure_po_ids=(20,))
    session = SimpleNamespace(in_transaction=lambda: True)

    office_memberships = [
        {"network_id": 10, "provider_system": "npi", "provider_id": f"{_NPI:010d}", "location_id": _ADDR_OFFICE}
    ]
    monkeypatch.setattr(
        metadata_module, "_read_memberships", AsyncMock(return_value={(_NPI, _ADDR_OFFICE): office_memberships})
    )
    verify_combined = AsyncMock(return_value=True)
    monkeypatch.setattr("api.network_provider_only_scope.has_verified_provider_only_offices", verify_combined)
    with scope_module.network_address_read_scope(
        manifest, (10, 20), access_scope_sha256="b" * 64, provider_only=combined
    ):
        projected = await metadata_module.project_managed_collection_metadata(
            session,
            manifest,
            [{"npi": _NPI, "address_list": [{"address_key": _ADDR_OFFICE}, {"address_key": _ADDR_PUBLIC}]}],
            include_sources=False,
            include_evidence=False,
        )
        assert projected[0]["address_list"][0]["network_memberships"] == office_memberships
        assert projected[0]["address_list"][1]["network_memberships"] == []
        assert verify_combined.await_args is not None
        assert verify_combined.await_args.args[2] == [(_NPI, _ADDR_PUBLIC, None)]

    # Zero-address PO provider row fails closed unless has_verified_provider_only_npis passes.
    monkeypatch.setattr(
        "api.network_provider_only_scope.has_verified_provider_only_npis", AsyncMock(return_value=False)
    )
    with scope_module.network_address_read_scope(manifest, (200,), access_scope_sha256="b" * 64, provider_only=pure):
        with pytest.raises(RegistryNetworkCatalogError):
            await metadata_module.project_managed_collection_metadata(
                session, manifest, [{"npi": _NPI, "address_list": []}], include_sources=False, include_evidence=False
            )


def _fake_scalar_result(entries, scalar_value=None):
    return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: entries), scalar=lambda: scalar_value)


@pytest.mark.asyncio
async def test_point_probe_verifier_and_batch_members():
    pure = _po_scope(pure_po_ids=(200,))
    manifest = _compact_manifest()

    session = SimpleNamespace(execute=AsyncMock(side_effect=[_fake_scalar_result([f"{_NPI:010d}", "not-an-npi"])]))
    found = await resolve_point_provider_only_npis(session, pure, [_NPI, 9999999999])
    assert found == frozenset({_NPI})

    # Verifier returns True only when both NPI and public base office counts match.
    verify_session = SimpleNamespace(
        execute=AsyncMock(side_effect=[_fake_scalar_result([f"{_NPI:010d}"]), _fake_scalar_result([], scalar_value=1)])
    )
    with scope_module.network_address_read_scope(manifest, (200,), provider_only=pure) as scope:
        assert await has_verified_provider_only_offices(verify_session, scope, [(_NPI, _ADDR_PUBLIC)]) is True
        assert await has_verified_provider_only_npis(
            SimpleNamespace(execute=AsyncMock(return_value=_fake_scalar_result([f"{_NPI:010d}"]))), scope, [_NPI]
        )

    # Batch member helper admits verified PO members with NPPES identity only when no locator is required.
    batch_session = SimpleNamespace(execute=AsyncMock(return_value=_fake_scalar_result([f"{_NPI:010d}"])))
    with scope_module.network_address_read_scope(manifest, (200,), provider_only=pure):
        members = await _verified_po_batch_members(
            [_NPI, 9999999999],
            {_NPI: {"npi": _NPI}, 9999999999: {"npi": 9999999999}},
            batch_session,
            has_locator=False,
        )
        assert members == {_NPI}
        assert await _verified_po_batch_members([_NPI], {_NPI: {"npi": _NPI}}, batch_session, has_locator=True) == set()


def test_small_mixed_po_gate_uses_bounded_raw_npi_upper_bound():
    """Mixed PO uses evidence-first subtraction only when total_npi_count bounds raw evidence scan."""
    from dataclasses import replace

    from api.network_provider_only_npi import _initial_po_geo_filters

    small_mixed = replace(
        _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True),
        po_raw_npi_upper_bound=91,
    )
    high_overlap_mixed = replace(small_mixed, po_raw_npi_upper_bound=500_000)

    small_filters, small_member_sql = _initial_po_geo_filters(small_mixed, [], provider_search=SimpleNamespace())
    assert small_member_sql is not None and "_po_mixed_ev" in small_member_sql
    assert not any("network_provider_only_evidence" in clause for clause in small_filters)

    large_filters, large_member_sql = _initial_po_geo_filters(high_overlap_mixed, [], provider_search=SimpleNamespace())
    assert large_member_sql is None and any("network_provider_only_evidence" in clause for clause in large_filters)


def test_small_mixed_po_branch_uses_bounded_plan_member_npi_lookup():
    """Small mixed PO clears spatial scope and checks plan_members with a bounded OFFSET LIMIT probe."""
    from dataclasses import replace

    from api.network_provider_only_npi import CombinedPoGeoContext, _build_po_branch_query, _initial_po_geo_filters
    from api.provider_geo_scope_sql import _radius_rows_sql
    from api.provider_geo_sql import NearbySqlQuery

    small_mixed = replace(
        _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True),
        po_raw_npi_upper_bound=91,
    )
    _, small_member_sql = _initial_po_geo_filters(small_mixed, [], provider_search=SimpleNamespace())
    ctx = CombinedPoGeoContext(
        small_mixed, (), 0, SimpleNamespace(), 45, (45, False), "", "", (False, False, False, False), set()
    )
    built = _build_po_branch_query(
        ctx,
        "mrf.entity_address_unified",
        "\n AND a.confidence_score >= 45",
        small_member_sql,
        build_nearby_query=lambda *args, **kwargs: NearbySqlQuery(
            "",
            "\n AND a.confidence_score >= 45",
            "",
            False,
            False,
            "mrf.entity_address_unified",
            "",
            "",
            search_table_sql="mrf.provider_geo_search_g62",
            search_provider_facts=True,
            search_has_address_score=True,
            search_has_npi_index=True,
        ),
        exact_geo_precision=lambda _t: "",
    )
    assert built.plan_member_sql == small_member_sql and built.po_spatial_scope is None
    radius_sql = _radius_rows_sql(
        built,
        "plan_members",
        "a.npi, a.address_key",
        "mrf.provider_geo_search_g62 AS a",
        "ST_DWithin(a.geo, center, 10)",
    )
    assert "CROSS JOIN LATERAL (" in radius_sql and "WHERE a.npi = named.npi" in radius_sql
    assert (
        "NOT EXISTS (SELECT 1 FROM plan_members OFFSET CAST(FLOOR(LEAST(:radius * 2000.0, 5000.0)) AS bigint) LIMIT 1)"
        in radius_sql
    )


def _po_bbox_context(
    *,
    provider_search=None,
    score_and_geo=(45, False, 39.7, -104.9, 10.0),
    unified_cols=None,
    has_bbox_indexes=True,
):
    from dataclasses import replace

    from api.network_provider_only_npi import CombinedPoGeoContext

    po_scope = replace(
        _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True),
        base_schema="mrf",
        base_table="entity_address_unified_retained_synthetic",
        has_bbox_indexes=has_bbox_indexes,
    )
    cols = (
        {"lat", "long", "npi", "address_key", "address_precision", "type", "confidence_score", "global_logit"}
        if unified_cols is None
        else unified_cols
    )
    return CombinedPoGeoContext(
        po_scope, (), 0, provider_search, 45, score_and_geo, "", "", (True, True, True, True), cols
    )


def test_po_bbox_prefilter_gates():
    """Retained-base PO bbox prefilter refuses missing indexes, missing coords, search tables, wide radii, or poles."""
    from api.network_provider_only_npi import _po_bbox_prefilter
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE

    geo_type = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
    for bad_ctx, member_sql in (
        (_po_bbox_context(has_bbox_indexes=False), None),
        (_po_bbox_context(provider_search=SimpleNamespace()), None),
        (_po_bbox_context(), "SELECT 1"),
        (_po_bbox_context(score_and_geo=(45, False, None, None, 10.0)), None),
        (_po_bbox_context(score_and_geo=(45, False, float("nan"), -104.9, 10.0)), None),
        (_po_bbox_context(score_and_geo=(45, False, 39.7, -104.9, 30.0)), None),
        (_po_bbox_context(score_and_geo=(45, False, 89.5, 0.0, 10.0)), None),
        (_po_bbox_context(unified_cols={"lat", "long"}), None),
    ):
        assert _po_bbox_prefilter(bad_ctx, member_sql, EXACT_GEO_PRECISION_CLAUSE, geo_type) is None


def test_po_bbox_prefilter_confidence_and_params():
    """Retained-base PO bbox prefilter preserves score predicates and builds bounded bbox parameters."""
    from api.network_provider_only_npi import _po_bbox_prefilter, apply_po_bbox_parameters
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE, NearbySqlQuery

    geo_type = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
    ctx = _po_bbox_context()
    default_pf = _po_bbox_prefilter(ctx, None, EXACT_GEO_PRECISION_CLAUSE, geo_type)
    assert default_pf is not None
    assert default_pf.physical_base_sql == ctx.po_scope.base_relation_sql
    assert default_pf.confidence_predicate_sql == "(b.confidence_score IS NULL OR b.confidence_score >= 45)"
    assert "network_provider_only_evidence" in default_pf.evidence_probe_sql

    explicit_pf = _po_bbox_prefilter(
        _po_bbox_context(score_and_geo=(60, True, 39.7, -104.9, 10.0)), None, EXACT_GEO_PRECISION_CLAUSE, geo_type
    )
    assert explicit_pf is not None and explicit_pf.confidence_predicate_sql == "b.confidence_score >= 60"

    zero_pf = _po_bbox_prefilter(
        _po_bbox_context(score_and_geo=(0, False, 39.7, -104.9, 10.0)), None, EXACT_GEO_PRECISION_CLAUSE, geo_type
    )
    assert zero_pf is not None and zero_pf.confidence_predicate_sql is None

    po_branch = NearbySqlQuery(
        "",
        "",
        "",
        True,
        True,
        "mrf.entity_address_unified",
        EXACT_GEO_PRECISION_CLAUSE,
        geo_type,
        po_bbox_prefilter=default_pf,
    )
    outer = NearbySqlQuery(
        "",
        "",
        "",
        True,
        True,
        "mrf.entity_address_unified",
        EXACT_GEO_PRECISION_CLAUSE,
        geo_type,
        combined_po_branch=po_branch,
    )
    params_by_name: dict[str, float] = {}
    apply_po_bbox_parameters(params_by_name, outer, 39.7, -104.9, 10.0)
    assert set(params_by_name) == {"_po_bbox_min_lat", "_po_bbox_max_lat", "_po_bbox_min_long", "_po_bbox_max_long"}
    assert params_by_name["_po_bbox_min_lat"] < 39.7 < params_by_name["_po_bbox_max_lat"]
    assert params_by_name["_po_bbox_min_long"] < -104.9 < params_by_name["_po_bbox_max_long"]


def test_po_bbox_eligible_geo_cte_materializes_primary_taxonomy_before_lateral_hydration():
    """Primary-only PO bbox prefilter narrows NPIs before LATERAL hydration into retained unified addresses."""
    from api.provider_geo_sql import (
        EXACT_GEO_PRECISION_CLAUSE,
        NearbySqlQuery,
        PoBboxPrefilter,
        _po_bbox_eligible_geo_cte,
    )

    prefilter = PoBboxPrefilter(
        physical_base_sql='ONLY "mrf"."entity_address_unified_retained_synthetic"',
        evidence_probe_sql="EXISTS (SELECT 1 FROM synthetic_ev _po WHERE _po.provider_id = lpad((b.npi)::text, 10, '0'))",
        confidence_predicate_sql="(b.confidence_score IS NULL OR b.confidence_score >= 45)",
    )
    geo_type = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
    primary_query = NearbySqlQuery(
        "",
        "",
        "",
        use_taxonomy_filter=True,
        primary_only=True,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=EXACT_GEO_PRECISION_CLAUSE,
        geo_type_clause=geo_type,
        use_resolved_taxonomy_arrays=True,
        po_bbox_prefilter=prefilter,
    )
    primary_sql = _po_bbox_eligible_geo_cte(primary_query, spatial_first=True)
    assert "_po_bbox_keys AS MATERIALIZED (" in primary_sql
    assert "_po_bbox_npis AS MATERIALIZED (" in primary_sql
    assert "_po_bbox_tax_npis AS MATERIALIZED (" in primary_sql
    assert "_po_bbox_candidates AS MATERIALIZED (" in primary_sql
    assert "FROM _po_bbox_candidates AS _bk" in primary_sql
    assert "CROSS JOIN LATERAL (" in primary_sql
    assert "WHERE a.address_key = _bk.address_key" in primary_sql
    assert "OFFSET 0" in primary_sql

    non_primary_query = NearbySqlQuery(
        "",
        "",
        "",
        use_taxonomy_filter=True,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=EXACT_GEO_PRECISION_CLAUSE,
        geo_type_clause=geo_type,
        use_resolved_taxonomy_arrays=True,
        po_bbox_prefilter=prefilter,
    )
    non_primary_sql = _po_bbox_eligible_geo_cte(non_primary_query, spatial_first=True)
    assert "_po_bbox_keys AS MATERIALIZED (" in non_primary_sql
    assert "_po_bbox_tax_npis" not in non_primary_sql
    assert "FROM _po_bbox_keys AS _bk" in non_primary_sql


def test_combined_list_compact_office_selection_pushes_down_state_and_type():
    """Verify combined-PO filtered list bounds compact office keys and pushes state/type into network_search."""
    from dataclasses import replace

    from api.network_provider_only_npi import list_po_ownership_table

    mixed = _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True)
    manifest = _compact_manifest()
    object.__setattr__(manifest.compact_layout, "_slice_contract_version", 2)
    object.__setattr__(manifest.compact_layout, "_network_search", True)
    with scope_module.network_address_read_scope(manifest, (300,), provider_only=mixed) as scope:
        disc_rel = scope_module.scoped_discovery_address_relation_sql()
        assert list_po_ownership_table(scope, disc_rel, include_service_locations=True) == (
            scope_module.scoped_public_base_address_relation_sql()
        )
        assert list_po_ownership_table(scope, disc_rel, include_service_locations=False) is None

        state_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"state": "ID"},
            ["c.type IN ('primary')", "state_name = :state"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert state_plan is not None
        bound_keys, _fallback, wrap_fn, hydration = state_plan
        assert bound_keys is not None and "_po_off_bound AS MATERIALIZED" in bound_keys
        assert "g.state_name = :state" in bound_keys and "g.type IN ('primary')" in bound_keys
        assert "total <= 500000" in bound_keys
        page_sql = wrap_fn("ignored")
        assert "_po_off_compact" in page_sql and "_po_off_large" in page_sql and "pn.npi" in hydration

        city_plan = list_sql_module._provider_plain_network_page(
            scope,
            {"city": "Boise"},
            ["c.type IN ('primary')", "city = :city"],
            "mrf",
            10,
            is_plain=True,
            address_source=(f"{disc_rel} as c", True),
        )
        assert city_plan is not None and city_plan[0] is not None and "total <= 50000" in city_plan[0]

    # Verify list_po_ownership_table leaves pure-office scopes untouched.
    with scope_module.network_address_read_scope(manifest, (300,)) as office_scope:
        office_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified")
        assert list_po_ownership_table(office_scope, office_rel, include_service_locations=True) == office_rel
    assert replace(mixed, office_network_ids=(300,)).is_combined


def test_combined_name_count_uses_lateral_only_for_selective_names():
    """Verify combined-PO name COUNT uses EXISTS + LATERAL for real name filters, not bare entity_type_code."""
    from api.network_provider_only_npi import (
        CombinedNameQuerySpec,
        combined_name_count_sql,
        has_selective_name_filter,
    )

    mixed = _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True)
    manifest = _compact_manifest()
    selective_by_name = {"parsed_q": "saint"}
    bare_type_by_name = {"entity_type_code": 2}
    assert (
        has_selective_name_filter(selective_by_name) is True and has_selective_name_filter(bare_type_by_name) is False
    )

    with scope_module.network_address_read_scope(manifest, (300,), provider_only=mixed) as scope:
        disc_rel = scope_module.scoped_discovery_address_relation_sql()
        selective_spec = CombinedNameQuerySpec(
            "filtered_npi", disc_rel, "COALESCE(c.npi, c.inferred_npi)", "", True, selective_by_name
        )
        count_sql = combined_name_count_sql(
            scope,
            "mrf",
            selective_spec,
            name_ctes="WITH filtered_npi AS (SELECT 1 AS npi)",
            address_clauses=["c.state_name = :state"],
        )
        assert "SELECT COUNT(*) FROM filtered_npi AS fn WHERE EXISTS (SELECT 1 FROM LATERAL " in count_sql
        assert "fn.npi" in count_sql

        bare_spec = CombinedNameQuerySpec(
            "filtered_npi", disc_rel, "COALESCE(c.npi, c.inferred_npi)", "", True, bare_type_by_name
        )
        bare_count_sql = combined_name_count_sql(
            scope,
            "mrf",
            bare_spec,
            name_ctes="WITH filtered_npi AS (SELECT 1 AS npi)",
            address_clauses=["c.state_name = :state"],
        )
        assert "SELECT COUNT(DISTINCT COALESCE(c.npi, c.inferred_npi))" in bare_count_sql
        assert f"JOIN {disc_rel} AS c" in bare_count_sql
        assert "FROM LATERAL " not in bare_count_sql


def test_combined_name_page_and_hydration_use_lateral_only_for_selective_names():
    """Verify combined-PO name page and hydration helpers use point LATERAL only for selective name queries."""
    from api.network_provider_only_npi import (
        CombinedNameQuerySpec,
        combined_name_page_source,
        combined_page_hydration_source,
    )

    mixed = _po_scope(office_ids=(300,), pure_po_ids=(), mixed_ids=(300,), is_factored=True)
    manifest = _compact_manifest()
    selective_by_name = {"parsed_q": "saint"}
    bare_type_by_name = {"entity_type_code": 2}

    with scope_module.network_address_read_scope(manifest, (300,), provider_only=mixed) as scope:
        disc_rel = scope_module.scoped_discovery_address_relation_sql()
        selective_spec = CombinedNameQuerySpec(
            "filtered_npi", disc_rel, "COALESCE(c.npi, c.inferred_npi)", "", True, selective_by_name
        )
        rel_source, use_point_rel = combined_name_page_source(scope, "mrf", selective_spec, allow_point_relevance=True)
        assert use_point_rel is True and rel_source.startswith("LATERAL ") and "fn.npi" in rel_source

        bare_spec = CombinedNameQuerySpec(
            "filtered_npi", disc_rel, "COALESCE(c.npi, c.inferred_npi)", "", True, bare_type_by_name
        )
        bare_page_source, use_bare_rel = combined_name_page_source(scope, "mrf", bare_spec, allow_point_relevance=True)
        assert use_bare_rel is False and f"JOIN {disc_rel} as c" in bare_page_source
        assert "CROSS JOIN LATERAL (" not in bare_page_source.split(disc_rel, 1)[0]

        tax_spec = CombinedNameQuerySpec(
            "taxonomy_matched_npi", disc_rel, "COALESCE(c.npi, c.inferred_npi)", "", True, selective_by_name
        )
        tax_source, use_tax_rel = combined_name_page_source(scope, "mrf", tax_spec, allow_point_relevance=False)
        assert (
            use_tax_rel is False and "taxonomy_matched_npi as fn" in tax_source and "CROSS JOIN LATERAL" in tax_source
        )

        name_hydration = combined_page_hydration_source(scope, "mrf", rel_source, selective_spec, is_name_filtered=True)
        assert "pn.npi" in name_hydration and "filtered_npi" not in name_hydration

        bare_hydration = combined_page_hydration_source(
            scope, "mrf", bare_page_source, bare_spec, is_name_filtered=True
        )
        assert "pn.npi" in bare_hydration and "filtered_npi" not in bare_hydration


def _po_evidence_context(
    *,
    upper_bound: int | None = 3_332,
    score_and_geo: tuple[object, ...] = (45, False, 41.8785, -87.6298, 50.0),
    base_extra_filters: tuple[str, ...] = (),
    query_flags: tuple[bool, bool, bool, bool] = (True, True, True, True),
    has_npi_score_index: bool = True,
    has_npi_index: bool = True,
    has_bbox_indexes: bool = True,
    has_global_logit: bool = True,
):
    from dataclasses import replace

    from api.network_provider_only_npi import CombinedPoGeoContext

    po_scope = replace(
        _po_scope(office_ids=(2108,), pure_po_ids=(), mixed_ids=(2108,), is_factored=True),
        base_schema="mrf",
        base_table="entity_address_unified_retained_synthetic",
        po_raw_npi_upper_bound=upper_bound,
        has_bbox_indexes=has_bbox_indexes,
        has_npi_score_index=has_npi_score_index,
        has_npi_index=has_npi_index,
    )
    cols = {"lat", "long", "npi", "inferred_npi", "address_key", "address_precision", "type", "confidence_score"}
    if has_global_logit:
        cols.add("global_logit")
    return CombinedPoGeoContext(
        po_scope, base_extra_filters, 0, None, 45, score_and_geo, "", "code = ANY(:codes)", query_flags, cols
    )


def test_po_evidence_prefilter_gates_and_index_selection():
    """Retained-base PO evidence prefilter selects scored/plain NPI index and respects filtered/unfiltered caps."""
    from api.network_provider_only_npi import _po_evidence_prefilter

    geo_type = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
    scored_pf = _po_evidence_prefilter(_po_evidence_context(upper_bound=11_153), None, geo_type)
    assert scored_pf is not None
    assert "COALESCE(a.npi, a.inferred_npi) = _pk.npi" in scored_pf.npi_lookup_predicate_sql
    assert "confidence_score >= 45" in scored_pf.npi_lookup_predicate_sql

    unscored_default_pf = _po_evidence_prefilter(
        _po_evidence_context(upper_bound=3_332, score_and_geo=(45, False, 41.8, -87.6, 50.0), has_global_logit=False),
        None,
        geo_type,
    )
    assert unscored_default_pf is not None and unscored_default_pf.npi_lookup_predicate_sql == "a.npi = _pk.npi"

    explicit_unscored_pf = _po_evidence_prefilter(
        _po_evidence_context(upper_bound=3_332, score_and_geo=(45, True, 41.8, -87.6, 50.0), has_global_logit=False),
        None,
        geo_type,
    )
    assert (
        explicit_unscored_pf is not None and "confidence_score >= 45" in explicit_unscored_pf.npi_lookup_predicate_sql
    )

    zero_pf = _po_evidence_prefilter(
        _po_evidence_context(upper_bound=3_332, score_and_geo=(0, True, 41.8, -87.6, 50.0)), None, geo_type
    )
    assert zero_pf is not None and zero_pf.npi_lookup_predicate_sql == "a.npi = _pk.npi"

    entity_pf = _po_evidence_prefilter(
        _po_evidence_context(
            upper_bound=11_153,
            base_extra_filters=("d.entity_type_code = :entity_type_code",),
            query_flags=(False, False, False, False),
        ),
        None,
        geo_type,
    )
    assert entity_pf is not None and "d.entity_type_code = :entity_type_code" in entity_pf.npi_filter_sql

    for bad_ctx, member_sql in (
        (_po_evidence_context(upper_bound=None), None),
        (_po_evidence_context(upper_bound=15_001, query_flags=(True, False, False, False)), None),
        (_po_evidence_context(upper_bound=4_001, query_flags=(False, False, False, False)), None),
        (_po_evidence_context(has_npi_score_index=False, has_npi_index=False), None),
        (_po_evidence_context(), "SELECT 1"),
    ):
        assert _po_evidence_prefilter(bad_ctx, member_sql, geo_type) is None


def test_po_evidence_prefilter_gates_wide_primary_taxonomy_only():
    """Above the filtered cap only wide (> bbox radius) primary-taxonomy searches without an exact NPI are gated."""
    from api.network_provider_only_npi import _po_evidence_prefilter

    geo_type = "AND a.type IN ('primary', 'secondary', 'practice', 'site')"
    assert _po_evidence_prefilter(_po_evidence_context(upper_bound=11_153), None, geo_type).narrowed_cap is None
    gated_pf = _po_evidence_prefilter(_po_evidence_context(upper_bound=15_001), None, geo_type)
    assert gated_pf is not None and gated_pf.narrowed_cap == 15_000 and gated_pf.raw_cap == 150_000
    assert gated_pf.raw_rows_sql and not gated_pf.raw_rows_sql.startswith("SELECT DISTINCT")
    for not_gated_ctx in (
        _po_evidence_context(upper_bound=15_001, score_and_geo=(45, False, 41.8785, -87.6298, 25.0)),
        _po_evidence_context(upper_bound=15_001, base_extra_filters=("a.npi = :q_npi",)),
    ):
        assert _po_evidence_prefilter(not_gated_ctx, None, geo_type) is None


def test_po_gated_evidence_geo_cte_runs_exactly_one_arm():
    """Oversized PO evidence with primary taxonomy renders a capped evidence arm plus a gated spatial fallback."""
    from api.network_provider_only_npi import _build_po_branch_query
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE, NearbySqlQuery, _combined_po_geo_body

    ctx = _po_evidence_context(upper_bound=15_001, score_and_geo=(45, False, 38.98, -76.74, 50.0))
    probe = provider_only_evidence_probe_sql(ctx.po_scope, npi_expr="a.npi")
    branch = _build_po_branch_query(
        ctx,
        "mrf.entity_address_unified",
        f"\n          AND {probe}",
        None,
        build_nearby_query=lambda tax, extra, ilike, **kw: NearbySqlQuery(
            tax,
            extra,
            ilike,
            kw["use_taxonomy_filter"],
            kw["primary_only"],
            kw["address_table_sql"],
            kw["geo_precision_clause"],
            "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        ),
        exact_geo_precision=lambda _t: EXACT_GEO_PRECISION_CLAUSE,
    )
    assert branch.po_evidence_prefilter is not None and branch.po_evidence_prefilter.narrowed_cap == 15_000
    assert probe not in branch.extra_clause, "the evidence arm must not re-run the redundant evidence probe"
    assert branch.po_evidence_prefilter.spatial_fallback_probe_sql == f"\n          AND {probe}"

    body = _combined_po_geo_body(branch, ("location_key",), "_geo_address_location_key")
    assert "LIMIT 150001" in body and "_po_ev_raw_count AS MATERIALIZED (" in body
    assert "WHERE (SELECT n FROM _po_ev_raw_count) <= 150000" in body
    assert "ORDER BY _ev_raw.npi" in body
    assert "(provider_taxonomy.healthcare_provider_taxonomy_code || '') = ANY (" in body
    assert "LIMIT 15001" in body and "_po_ev_candidates_count AS MATERIALIZED (" in body
    assert "CASE WHEN (SELECT n FROM _po_ev_raw_count) > 150000 THEN 15001 ELSE" in body
    assert "_po_ev_eligible_geo AS MATERIALIZED (" in body and "_po_sp_eligible_geo AS MATERIALIZED (" in body
    ev_section, sp_section = body.split("_po_sp_eligible_geo AS MATERIALIZED (", 1)
    assert probe not in ev_section and probe in sp_section
    assert "SELECT * FROM _po_ev_eligible_geo WHERE (SELECT n FROM _po_ev_candidates_count) <= 15000" in body
    assert "SELECT * FROM _po_sp_eligible_geo WHERE (SELECT n FROM _po_ev_candidates_count) > 15000" in body
    assert body.count("native_eligible_geo AS MATERIALIZED (") == 1
    assert "_po_eligible_spatial_npis" in body


def _pure_po_context(
    *,
    upper_bound: int | None = 15_001,
    score_and_geo: tuple[object, ...] = (45, False, 42.5263, -88.58, 50.0, None),
    base_extra_filters: tuple[str, ...] = ("d.entity_type_code = :entity_type_code",),
    service_area_states: tuple[str, ...] = (),
):
    from dataclasses import replace

    from api.network_provider_only_location_policy import ProviderOnlyLocationPolicy
    from api.network_provider_only_npi import CombinedPoGeoContext

    po_scope = replace(
        _po_scope(office_ids=(), pure_po_ids=(1229961,), mixed_ids=(), is_factored=True),
        base_schema="mrf",
        base_table="entity_address_unified_retained_synthetic",
        location_policy=ProviderOnlyLocationPolicy(service_area_states=service_area_states),
        po_raw_npi_upper_bound=upper_bound,
        has_bbox_indexes=True,
        has_npi_score_index=True,
        has_npi_index=True,
    )
    cols = {
        "lat",
        "long",
        "npi",
        "inferred_npi",
        "address_key",
        "address_precision",
        "type",
        "confidence_score",
        "global_logit",
    }
    return CombinedPoGeoContext(
        po_scope,
        base_extra_filters,
        0,
        None,
        45,
        score_and_geo,
        "",
        "code = ANY(:codes)",
        (True, True, True, True),
        cols,
    )


def test_pure_po_geo_prefilters_and_sql_builders():
    """Retained-base pure-PO geo attaches bounded/gated evidence or bbox prefilters and renders page/count SQL."""
    from api.network_provider_only_npi import apply_po_bbox_parameters, attach_pure_po_geo_prefilters
    from api.provider_geo_sql import (
        EXACT_GEO_PRECISION_CLAUSE,
        NearbySqlQuery,
        build_native_nearby_count_sql,
        build_native_nearby_sql,
    )

    wide_ctx = _pure_po_context(upper_bound=15_001, score_and_geo=(45, False, 42.5263, -88.58, 50.0, None))
    probe = pure_provider_only_npi_probe_sql(wide_ctx.po_scope, npi_expr="a.npi")
    base_query = NearbySqlQuery(
        "code = ANY(:codes)",
        f"\n          AND d.entity_type_code = :entity_type_code\n          AND {probe}",
        "",
        True,
        True,
        "mrf.entity_address_unified",
        EXACT_GEO_PRECISION_CLAUSE,
        "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        use_resolved_taxonomy_arrays=True,
        include_total=True,
    )
    gated = attach_pure_po_geo_prefilters(base_query, wide_ctx)
    assert gated.po_evidence_prefilter is not None and gated.po_evidence_prefilter.narrowed_cap == 15_000
    assert probe not in gated.extra_clause and gated.po_evidence_prefilter.spatial_fallback_probe_sql is not None
    page_sql = build_native_nearby_sql(gated)
    count_sql = build_native_nearby_count_sql(gated)
    assert "_po_ev_eligible_geo AS MATERIALIZED (" in page_sql and "_geo_total" in page_sql
    assert "_po_sp_eligible_geo AS MATERIALIZED (" in count_sql and "SELECT COUNT(*) AS total_count" in count_sql

    small_ctx = _pure_po_context(upper_bound=2_000)
    bounded = attach_pure_po_geo_prefilters(base_query, small_ctx)
    assert bounded.po_evidence_prefilter is not None and bounded.po_evidence_prefilter.narrowed_cap is None
    assert probe not in bounded.extra_clause

    narrow_ctx = _pure_po_context(upper_bound=15_001, score_and_geo=(45, False, 42.5263, -88.58, 10.0, None))
    bboxed = attach_pure_po_geo_prefilters(base_query, narrow_ctx)
    assert bboxed.po_bbox_prefilter is not None and bboxed.po_evidence_prefilter is None
    assert probe not in bboxed.extra_clause
    params_by_name: dict[str, object] = {}
    apply_po_bbox_parameters(params_by_name, bboxed, 42.5263, -88.58, 10.0)
    assert set(params_by_name) == {"_po_bbox_min_lat", "_po_bbox_max_lat", "_po_bbox_min_long", "_po_bbox_max_long"}


def test_pure_po_geo_prefilters_skip_guards():
    """Pure-PO prefilter attachment skips projected, combined, exact-NPI, empty, and out-of-area queries."""
    from dataclasses import replace

    from api.network_provider_only_npi import attach_pure_po_geo_prefilters
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE, NearbySqlQuery

    base_query = NearbySqlQuery(
        "code = ANY(:codes)",
        "",
        "",
        True,
        True,
        "mrf.entity_address_unified",
        EXACT_GEO_PRECISION_CLAUSE,
        "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
    )
    wide_ctx = _pure_po_context()
    for query, ctx in (
        (base_query, None),
        (replace(base_query, search_table_sql="mrf.provider_geo_search"), wide_ctx),
        (replace(base_query, plan_member_sql="SELECT 1"), wide_ctx),
        (replace(base_query, combined_po_branch=base_query), wide_ctx),
        (base_query, _pure_po_context(base_extra_filters=("1=0",))),
        (base_query, _pure_po_context(base_extra_filters=("a.npi = :q_npi",))),
        (base_query, _pure_po_context(upper_bound=2_000, base_extra_filters=("a.npi = :q_npi",))),
        (
            base_query,
            _pure_po_context(
                upper_bound=15_001,
                score_and_geo=(45, False, 42.5263, -88.58, 10.0, None),
                base_extra_filters=("a.npi = :q_npi",),
            ),
        ),
        (
            base_query,
            _pure_po_context(score_and_geo=(45, False, 25.76, -80.19, 50.0, None), service_area_states=("WI",)),
        ),
        (base_query, _po_evidence_context(upper_bound=15_001)),
    ):
        attached = attach_pure_po_geo_prefilters(query, ctx)
        assert attached.po_evidence_prefilter is None and attached.po_bbox_prefilter is None


def _gated_pure_po_query():
    from api.network_provider_only_npi import attach_pure_po_geo_prefilters
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE, NearbySqlQuery

    return attach_pure_po_geo_prefilters(
        NearbySqlQuery(
            "code = ANY(:codes)",
            "",
            "",
            True,
            True,
            "mrf.entity_address_unified",
            EXACT_GEO_PRECISION_CLAUSE,
            "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        ),
        _pure_po_context(),
    )


def test_combined_name_probe_gates_po_ev_raw_before_limit():
    """Zero-match combined name searches gate _po_ev_raw before LIMIT so raw evidence is not scanned."""
    from api.provider_geo_sql import COMBINED_NAME_PROBE_GATE_SQL, _po_ev_npis_cte

    gated_query = _gated_pure_po_query()
    assert gated_query.po_evidence_prefilter is not None
    raw_gated_sql = _po_ev_npis_cte(gated_query.po_evidence_prefilter, use_combined_name_probe=True)
    raw_section = raw_gated_sql.split("_po_ev_raw_count", 1)[0]
    assert COMBINED_NAME_PROBE_GATE_SQL in raw_section
    assert raw_section.index(COMBINED_NAME_PROBE_GATE_SQL) < raw_section.index("LIMIT 150001")


@pytest.mark.asyncio
async def test_pure_po_collector_uses_single_batch_unless_distinct_npis():
    """Prefiltered pure-PO short pages run once with exact limit while fuzzy distinct-NPI mode keeps looping."""
    from dataclasses import replace

    from api.provider_geo_search import collect_nearby_page_rows

    gated_query = _gated_pure_po_query()
    seen_limits: list[int] = []

    async def _fetch_batch(_conn, _query, _cursor_clause, params_by_name, _opts, *, is_requested_continuation):
        del is_requested_continuation
        seen_limits.append(int(params_by_name["limit"]))
        if len(seen_limits) > 1:
            return []
        return [
            SimpleNamespace(_mapping={"npi_code": 1000000004, "address_key": "addr-4", "cursor_distance_meters": 100.0})
        ]

    collected_records = await collect_nearby_page_rows(
        None, gated_query, {}, None, 10, {"use_search_page": False}, lambda _c: ("", {}), _fetch_batch
    )
    assert len(collected_records) == 1 and seen_limits == [10]

    seen_limits.clear()
    await collect_nearby_page_rows(
        None,
        replace(gated_query, count_distinct_npis=True),
        {},
        None,
        10,
        {"use_search_page": False},
        lambda _c: ("", {}),
        _fetch_batch,
    )
    assert len(seen_limits) == 2 and seen_limits[0] > 10


def test_po_evidence_eligible_geo_cte_narrows_and_strips_redundant_probe():
    """Bounded retained-base PO branch prefers evidence-first CTE, strips duplicate probe, and keeps spatial anti-join."""
    from api.network_provider_only_npi import _build_po_branch_query
    from api.provider_geo_sql import EXACT_GEO_PRECISION_CLAUSE, NearbySqlQuery, _combined_po_geo_body

    ctx = _po_evidence_context(
        upper_bound=3_332,
        score_and_geo=(45, False, 41.8785, -87.6298, 10.0),
        base_extra_filters=("d.entity_type_code = :entity_type_code",),
    )
    probe = provider_only_evidence_probe_sql(ctx.po_scope, npi_expr="a.npi")
    extra_clause = f"\n          AND d.entity_type_code = :entity_type_code\n          AND {probe}"
    branch = _build_po_branch_query(
        ctx,
        "mrf.entity_address_unified",
        extra_clause,
        None,
        build_nearby_query=lambda tax, extra, ilike, **kw: NearbySqlQuery(
            tax,
            extra,
            ilike,
            kw["use_taxonomy_filter"],
            kw["primary_only"],
            kw["address_table_sql"],
            kw["geo_precision_clause"],
            "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        ),
        exact_geo_precision=lambda _t: EXACT_GEO_PRECISION_CLAUSE,
    )
    assert branch.po_evidence_prefilter is not None and branch.po_bbox_prefilter is None
    assert branch.po_spatial_scope is ctx.po_scope
    assert probe not in branch.extra_clause

    body = _combined_po_geo_body(branch, ("location_key",), "_geo_address_location_key")
    assert "_po_ev_npis AS MATERIALIZED (" in body
    assert "_po_ev_candidates AS MATERIALIZED (" in body
    assert "JOIN mrf.npi AS d ON d.npi = _pn.npi" in body
    assert "FROM mrf.npi_taxonomy AS provider_taxonomy" in body
    assert "CROSS JOIN LATERAL (" in body and "OFFSET 0" in body
    assert "_po_eligible_spatial_npis" in body


@pytest.mark.asyncio
async def test_resolve_po_scope_probes_bounded_evidence_count_and_index_capabilities():
    """resolve_network_provider_only_scope refines oversized total_npi_count via bounded PK probe and reads NPI indexes."""
    manifest = _compact_manifest(base_table="entity_address_unified_retained_probe_test")
    bind_compact_network_stats(manifest.compact_layout, _SCHEMA)

    async def _fetchrow(sql, *_args):
        if "evidence_ok" in sql:
            return {"evidence_ok": True, "stats_ok": True, "catalog_ok": False}
        if "has_npi_score" in sql:
            return {"has_bbox": True, "has_npi_score": True, "has_npi": True}
        return None

    async def _fetchval(sql, *_args):
        if "LIMIT 15001" in sql:
            return 11_153
        return True

    driver = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=_fetchrow),
        fetchval=AsyncMock(side_effect=_fetchval),
        fetch=AsyncMock(
            return_value=[{"network_id": 1166224, "has_office": True, "has_po": True, "po_total_npi_count": 156_944}]
        ),
    )
    scope = await resolve_network_provider_only_scope(driver, manifest, (1166224,))
    assert scope is not None
    assert scope.po_raw_npi_upper_bound == 11_153
    assert scope.has_bbox_indexes and scope.has_npi_score_index and scope.has_npi_index

    # A capped raw evidence probe (15_001) must never be lowered by a smaller distinct-provider stats count.
    capped_driver = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=_fetchrow),
        fetchval=AsyncMock(side_effect=lambda sql, *_a: 15_001 if "LIMIT 15001" in sql else True),
        fetch=AsyncMock(
            return_value=[{"network_id": 1166224, "has_office": True, "has_po": True, "po_total_npi_count": 3_000}]
        ),
    )
    capped_scope = await resolve_network_provider_only_scope(capped_driver, manifest, (1166224,))
    assert capped_scope is not None and capped_scope.po_raw_npi_upper_bound == 15_001


def _combined_nearby_fixture(*, include_total: bool = False, with_evidence_prefilter: bool = False):
    manifest = _compact_manifest()
    combined = _po_scope(office_ids=(10,), pure_po_ids=(), mixed_ids=(10,))
    with scope_module.network_address_read_scope(manifest, (10,), provider_only=combined):
        office_rel = scope_module.scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
        pub_rel = scope_module.scoped_public_base_address_relation_sql()
        search_sql = scope_module.scoped_geo_search_relation_sql(office_rel)
    ev_prefilter = (
        geo_sql_module.PoEvidencePrefilter(
            evidence_npis_sql="SELECT 1234567890::bigint AS npi",
            npi_lookup_predicate_sql="a.npi = _pk.npi",
            npi_filter_sql="",
        )
        if with_evidence_prefilter
        else None
    )
    po_branch = geo_sql_module.NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.confidence_score >= 45",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql=pub_rel,
        geo_precision_clause="",
        geo_type_clause="",
        search_table_sql=None if with_evidence_prefilter else "mrf.provider_geo_search_g50",
        search_provider_facts=not with_evidence_prefilter,
        search_has_address_score=not with_evidence_prefilter,
        po_spatial_scope=combined,
        po_evidence_prefilter=ev_prefilter,
        address_has_inferred_npi=True,
    )
    return geo_sql_module.NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="\n          AND a.max_network_score >= 45",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql=office_rel,
        geo_precision_clause="",
        geo_type_clause="",
        search_table_sql=search_sql,
        combined_po_branch=po_branch,
        include_total=include_total,
        address_has_inferred_npi=True,
    )


def test_combined_geo_bounded_page_sql_and_page_edge_cursor_toggle():
    """Verify first-page edge SQL omits cursor predicates and cursor_bounded caps both combined arms."""
    from dataclasses import replace

    for with_ev in (False, True):
        combined_query = _combined_nearby_fixture(include_total=False, with_evidence_prefilter=with_ev)
        office_only = replace(combined_query, combined_po_branch=None, po_spatial_scope=None)
        first_edge = geo_sql_module.build_nearby_page_edge_sql(office_only, include_cursor=False)
        cont_edge = geo_sql_module.build_nearby_page_edge_sql(office_only, include_cursor=True)
        assert ":cursor_distance_meters" not in first_edge and "OFFSET :limit - 1 LIMIT 1" in first_edge
        assert ":cursor_distance_meters" in cont_edge

        bounded_sql = geo_sql_module.build_native_nearby_sql(combined_query, cursor_bounded=True)
        bounded_radius = "LEAST(:radius * 1609.34, CAST(:page_edge_meters AS double precision) * 1.01)"
        assert bounded_sql.count(bounded_radius) == 2
        assert "AND a.cursor_distance_meters <= CAST(:page_edge_meters AS double precision)" in bounded_sql

        unbounded_sql = geo_sql_module.build_native_nearby_sql(combined_query, cursor_bounded=False)
        assert bounded_radius not in unbounded_sql
        assert ":page_edge_meters" not in unbounded_sql


def _fake_geo_row(npi_val: int, addr_key: str, dist_m: float):
    return SimpleNamespace(_mapping={"npi_code": npi_val, "address_key": addr_key, "cursor_distance_meters": dist_m})


def _patch_noop_nearest_first(monkeypatch):
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _noop_nearest(*_args, **_kwargs):
        yield

    monkeypatch.setattr(geo_sql_module, "nearest_first_pages", _noop_nearest)


@pytest.mark.asyncio
async def test_fetch_bounded_combined_po_batch_pages_and_retries(monkeypatch):
    """Verify bounded combined PO batch serves first page and retries across edge multipliers."""
    _patch_noop_nearest_first(monkeypatch)
    combined_query = _combined_nearby_fixture(include_total=False)
    base_params_by_name = {"radius": 50.0, "limit": 2}
    opts_by_name = {"use_search_page": True, "legacy_page_clauses": None}

    row_a = _fake_geo_row(1000000001, _ADDR_OFFICE, 120.0)
    row_b = _fake_geo_row(1000000002, _ADDR_PUBLIC, 250.0)
    conn_first = SimpleNamespace(all=AsyncMock(side_effect=[[(250.0,)], [row_a, row_b]]))
    first_rows = await geo_sql_module.fetch_nearby_batch(
        conn_first, combined_query, "", base_params_by_name, opts_by_name, is_requested_continuation=False
    )
    assert list(first_rows) == [row_a, row_b] and conn_first.all.await_count == 2
    assert conn_first.all.await_args_list[0].kwargs["limit"] == 2
    assert conn_first.all.await_args_list[1].kwargs["page_edge_meters"] == 250.0

    conn_retry = SimpleNamespace(
        all=AsyncMock(side_effect=[[(120.0,)], [row_a], [(120.0,)], [(400.0,)], [row_a, row_b]])
    )
    retry_rows = await geo_sql_module.fetch_nearby_batch(
        conn_retry, combined_query, "", base_params_by_name, opts_by_name, is_requested_continuation=False
    )
    assert list(retry_rows) == [row_a, row_b] and conn_retry.all.await_count == 5
    edge_limits = [call.kwargs["limit"] for call in conn_retry.all.await_args_list if "page_edge_share" in call.kwargs]
    assert edge_limits == [2, 8, 32]

    # Verify nearest_first_pages (enable_bitmapscan=off) wraps only edge_sql, never bounded_sql.
    from contextlib import asynccontextmanager

    bitmap_state = {"in_nearest": False}
    query_states: list[tuple[bool, bool]] = []

    @asynccontextmanager
    async def _track_nearest(*_args, **_kwargs):
        bitmap_state["in_nearest"] = True
        try:
            yield
        finally:
            bitmap_state["in_nearest"] = False

    monkeypatch.setattr(geo_sql_module, "nearest_first_pages", _track_nearest)

    async def _record_all(_stmt, **kwargs):
        is_edge = "page_edge_share" in kwargs
        query_states.append((is_edge, bitmap_state["in_nearest"]))
        return [(250.0,)] if is_edge else [row_a, row_b]

    conn_track = SimpleNamespace(all=AsyncMock(side_effect=_record_all))
    tracked_rows = await geo_sql_module.fetch_nearby_batch(
        conn_track, combined_query, "", base_params_by_name, opts_by_name, is_requested_continuation=False
    )
    assert list(tracked_rows) == [row_a, row_b]
    assert query_states == [(True, True), (False, False)]


@pytest.mark.asyncio
async def test_fetch_bounded_combined_po_batch_fallbacks_and_gates(monkeypatch):
    """Verify sparse probes, far continuations, and gated combined PO queries fall back to full radius."""
    from dataclasses import replace

    _patch_noop_nearest_first(monkeypatch)
    combined_query = _combined_nearby_fixture(include_total=False)
    base_params_by_name = {"radius": 50.0, "limit": 2}
    opts_by_name = {"use_search_page": True, "legacy_page_clauses": None}
    row_a = _fake_geo_row(1000000001, _ADDR_OFFICE, 120.0)
    row_b = _fake_geo_row(1000000002, _ADDR_PUBLIC, 250.0)

    conn_sparse = SimpleNamespace(all=AsyncMock(side_effect=[[], [row_a]]))
    sparse_rows = await geo_sql_module.fetch_nearby_batch(
        conn_sparse, combined_query, "", base_params_by_name, opts_by_name, is_requested_continuation=False
    )
    assert list(sparse_rows) == [row_a] and conn_sparse.all.await_count == 2
    assert "page_edge_meters" not in conn_sparse.all.await_args_list[1].kwargs

    cursor_clause = (
        " AND (a.cursor_distance_meters, a.npi_code, a.address_key) > "
        "(20000.0, 1, '00000000-0000-0000-0000-000000000000')"
    )
    conn_far = SimpleNamespace(all=AsyncMock(return_value=[row_b]))
    far_rows = await geo_sql_module.fetch_nearby_batch(
        conn_far,
        combined_query,
        cursor_clause,
        {"radius": 50.0, "limit": 2, "cursor_distance_meters": 20_000.0},
        opts_by_name,
        is_requested_continuation=True,
    )
    assert list(far_rows) == [row_b] and conn_far.all.await_count == 1

    for gated_query in (
        replace(combined_query, include_total=True),
        replace(combined_query, ilike_clause=" AND d.provider_last_name ILIKE :q"),
        replace(combined_query, use_office_identity=True),
        replace(combined_query, count_distinct_npis=True),
    ):
        conn_gated = SimpleNamespace(all=AsyncMock(return_value=[]))
        await geo_sql_module.fetch_nearby_batch(
            conn_gated, gated_query, "", base_params_by_name, opts_by_name, is_requested_continuation=False
        )
        assert conn_gated.all.await_count == 1
