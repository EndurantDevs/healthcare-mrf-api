# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for custom-network (>1.5B) read paths, multi-network unions, and isolation."""

from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import pytest
from sanic.exceptions import Forbidden, NotFound, SanicException

from api.custom_network_read_scope import (
    CUSTOM_CLIENT_ID_HEADER,
    CUSTOM_NETWORK_ADDRESS_SCORE,
    CUSTOM_NETWORK_ID_MIN,
    CUSTOM_REVISION_HEADER,
    CUSTOM_VERSIONS_HEADER,
    STANDARD_NETWORK_ID_MAX,
    CustomGeoBranchContext,
    CustomGeoBranchHooks,
    CustomNetworkReadScope,
    CustomProvidersQuery,
    PinnedCustomNetwork,
    build_custom_geo_branches,
    current_unfiltered_custom_scope,
    custom_csv_projected_relation_sql,
    custom_list_address_relation_sql,
    custom_public_base_address_relation_sql,
    extract_custom_network_headers,
    fetch_custom_catalog_items,
    fetch_custom_npi_memberships_map,
    matched_custom_network_ids_for_npi,
    merge_custom_locations_with_score_floor,
    merge_membership_maps,
    partition_network_ids,
    read_custom_network_providers,
    reset_unfiltered_custom_scope,
    resolve_custom_network_read_scope,
    set_unfiltered_custom_scope,
)
from api.network_address_scope import (
    has_scoped_geo_search_address_scores,
    is_scoped_address_relation,
    network_address_read_scope,
    scoped_address_cache_key,
    scoped_address_insurance_predicate,
    scoped_address_parameters,
    scoped_address_relation_sql,
    scoped_geo_search_capabilities,
    scoped_geo_search_relation_sql,
)
from api.network_provider_only_npi import is_fast_list_card_mode
from api.provider_geo_sql import (
    NearbySqlQuery,
    PoEvidencePrefilter,
    _combined_eligible_geo_cte,
    _hydrated_address_lateral_sql,
    _nearby_geography,
    build_native_nearby_sql,
)
from api.provider_list_sql import (
    _provider_indexed_location_address,
    _provider_network_count_plan,
    _provider_plain_network_page,
)
from api.provider_service_scope import _canonical_network_procedure_clause
from db.models import EntityAddressUnified
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_serving_read import PinnedNetworkServingManifest


def _make_manifest(*, with_compact: bool = True) -> PinnedNetworkServingManifest:
    cand_id = "11111111-1111-4111-8111-111111111111"
    cand_schema = "network_candidate_" + cand_id.replace("-", "")
    base_rel = CompactAddressRelation("mrf", "entity_address_unified")
    manifest = PinnedNetworkServingManifest(
        generation_id=101,
        candidate_id=cand_id,
        schema_name=cand_schema,
        schema_revision=1,
        source_generations={},
        approved_custom_revision=7,
        manifest_sha256="a" * 64,
        address_relation=base_rel,
    )
    object.__setattr__(manifest, "_supports_location_lookup", True)
    if with_compact:
        geo_rel = CompactAddressRelation(cand_schema, "network_geo_search")
        layout = CompactNetworkLayout(
            ref_map=CompactAddressRelation(cand_schema, "network_slice_ref"),
            base=base_rel,
            artifacts=(CompactEdgeArtifact(candidate_id=cand_id, schema_name=cand_schema),),
            custom=None,
        )
        object.__setattr__(layout, "_slice_contract_version", 2)
        object.__setattr__(layout, "_geo_search", geo_rel)
        object.__setattr__(layout, "_network_search", True)
        object.__setattr__(layout, "_geo_search_has_address_scores", True)
        object.__setattr__(layout, "_geo_search_has_source_count", True)
        object.__setattr__(layout, "_geo_search_has_provider_facts", True)
        object.__setattr__(layout, "_geo_search_has_zip5_valid", True)
        object.__setattr__(layout, "_geo_search_has_office_key", True)
        object.__setattr__(manifest, "_compact_layout", layout)
    return manifest


def _make_custom_scope(
    *,
    selected: tuple[PinnedCustomNetwork, ...] = (),
    unfiltered: tuple[PinnedCustomNetwork, ...] = (),
    client_id: str = "client-alpha",
    client_revision: int = 3,
    has_bbox_indexes: bool = True,
    has_npi_score_index: bool = True,
    has_npi_index: bool = True,
) -> CustomNetworkReadScope:
    return CustomNetworkReadScope(
        client_id=client_id,
        client_revision=client_revision,
        selected_networks=selected,
        unfiltered_networks=unfiltered,
        base_schema="mrf",
        base_table="entity_address_unified",
        has_inferred_npi=True,
        has_bbox_indexes=has_bbox_indexes,
        has_npi_score_index=has_npi_score_index,
        has_npi_index=has_npi_index,
    )


class _FakeResolveDriver:
    def __init__(self, network_rows, rev=5):
        self.network_rows = network_rows
        self.rev = rev

    async def fetchval(self, sql, *args):
        if "to_regclass" in sql or "information_schema.columns" in sql:
            return True
        if "custom_network_client_state" in sql:
            return self.rev
        return None

    async def fetchrow(self, sql, *args):
        return {"has_bbox": True, "has_npi_score": True, "has_npi": True}

    async def fetch(self, sql, *args):
        return list(self.network_rows)


def _sample_custom_network_rows() -> list[dict]:
    return [
        {
            "network_id": 1500000001,
            "owner_client_id": "client-alpha",
            "display_name": "Alpha Preferred",
            "address_mode": "db_plus_csv",
            "active_version": 2,
            "archived": False,
            "member_count": 25,
            "location_count": 10,
        },
        {
            "network_id": 1500000002,
            "owner_client_id": "client-alpha",
            "display_name": "Empty Draft",
            "address_mode": "csv_only",
            "active_version": 0,
            "archived": False,
            "member_count": 0,
            "location_count": 0,
        },
    ]


@dataclass
class _TestScoreCtx:
    min_score: int
    is_score_explicit: bool
    address_table_sql: str
    is_unified_geo: bool
    has_network_projection: bool
    has_scoped_scores: bool
    active_network_scope: object
    has_provider_projection: bool
    has_provider_scores: bool
    has_facility_ownership: bool
    has_telehealth_only: bool = False


async def _noop_append_scores(*_args, **_kwargs):
    return None


def _build_test_nearby_query(
    taxonomy_conditions,
    extra_clause,
    ilike_clause,
    *,
    use_taxonomy_filter,
    primary_only,
    address_table_sql,
    geo_precision_clause,
    provider_search,
):
    return NearbySqlQuery(
        taxonomy_conditions=taxonomy_conditions,
        extra_clause=extra_clause,
        ilike_clause=ilike_clause,
        use_taxonomy_filter=use_taxonomy_filter,
        primary_only=primary_only,
        address_table_sql=address_table_sql,
        geo_precision_clause=geo_precision_clause,
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
    )


def _make_geo_branch_context() -> CustomGeoBranchContext:
    return CustomGeoBranchContext(
        base_extra_filters=[],
        base_plan_pos=0,
        provider_search=None,
        minimum=0,
        min_score=45,
        score_explicit=False,
        in_lat=42.96,
        in_long=-85.67,
        radius=15.0,
        ilike_clause="",
        taxonomy_conditions="",
        use_taxonomy_filter=False,
        primary_only=False,
        use_resolved_taxonomy_arrays=False,
        name_has_trigram=False,
        unified_cols={"global_logit", "confidence_score"},
        claims_scope=None,
    )


def _make_geo_branch_hooks() -> CustomGeoBranchHooks:
    return CustomGeoBranchHooks(
        score_ctx_cls=_TestScoreCtx,
        append_scores=_noop_append_scores,
        build_nearby_query=_build_test_nearby_query,
        exact_geo_precision=lambda _rel: "AND COALESCE(a.address_precision, '') <> 'city_zip'",
    )


def test_partition_network_ids_splits_boundary_cleanly():
    std, custom = partition_network_ids([42, STANDARD_NETWORK_ID_MAX, CUSTOM_NETWORK_ID_MIN, 1500000009, 42])
    assert std == (42, STANDARD_NETWORK_ID_MAX)
    assert custom == (CUSTOM_NETWORK_ID_MIN, 1500000009)
    assert partition_network_ids(None) == ((), ())


def test_extract_custom_network_headers_validates_and_sorts():
    req = SimpleNamespace(
        headers={
            CUSTOM_CLIENT_ID_HEADER: "client-alpha",
            CUSTOM_VERSIONS_HEADER: "1500000002:0:csv_only,1500000001:4:db_plus_csv",
            CUSTOM_REVISION_HEADER: "9",
        }
    )
    client_id, versions, rev = extract_custom_network_headers(req)
    assert client_id == "client-alpha"
    assert versions == ((1500000001, 4, "db_plus_csv"), (1500000002, 0, "csv_only"))
    assert rev == 9


def test_extract_custom_network_headers_rejects_malformed_or_missing_client():
    bad_req = SimpleNamespace(headers={CUSTOM_VERSIONS_HEADER: "1500000001:1:db_plus_csv"})
    with pytest.raises(ValueError, match="custom_network_client_id_required"):
        extract_custom_network_headers(bad_req)

    bad_id_req = SimpleNamespace(
        headers={CUSTOM_CLIENT_ID_HEADER: "client-alpha", CUSTOM_VERSIONS_HEADER: "1500000000:1:db_plus_csv"}
    )
    with pytest.raises(ValueError, match="custom_network_versions_invalid"):
        extract_custom_network_headers(bad_id_req)


@pytest.mark.asyncio
async def test_resolve_custom_scope_verifies_owner_and_empty_sentinel():
    manifest = _make_manifest()
    driver = _FakeResolveDriver(_sample_custom_network_rows())

    with pytest.raises(Forbidden):
        await resolve_custom_network_read_scope(driver, manifest, client_id=None, requested_custom_ids=(1500000001,))

    scope = await resolve_custom_network_read_scope(
        driver,
        manifest,
        client_id="client-alpha",
        requested_custom_ids=(1500000001, 1500000002),
        pinned_versions=((1500000001, 2, "db_plus_csv"), (1500000002, 0, "csv_only")),
        client_revision=5,
    )
    assert scope is not None
    assert scope.client_id == "client-alpha"
    assert scope.client_revision == 5
    assert [n.network_id for n in scope.selected_networks] == [1500000001, 1500000002]
    assert [n.network_id for n in scope.active_selected] == [1500000001]
    assert [n.network_id for n in scope.db_plus_csv_networks] == [1500000001]


@pytest.mark.asyncio
async def test_resolve_custom_scope_rejects_version_mismatch_and_missing():
    manifest = _make_manifest()
    driver = _FakeResolveDriver(_sample_custom_network_rows())

    with pytest.raises(SanicException) as exc_info:
        await resolve_custom_network_read_scope(
            driver,
            manifest,
            client_id="client-alpha",
            requested_custom_ids=(1500000001, 1500000002),
            pinned_versions=((1500000001, 1, "db_plus_csv"), (1500000002, 0, "csv_only")),
            client_revision=5,
        )
    assert exc_info.value.status_code == 409

    missing_driver = _FakeResolveDriver([])
    with pytest.raises(NotFound):
        await resolve_custom_network_read_scope(
            missing_driver,
            manifest,
            client_id="client-beta",
            requested_custom_ids=(1500000001,),
        )


def test_custom_csv_projected_relation_matches_exact_entity_address_unified_columns():
    sql = custom_csv_projected_relation_sql()
    model_cols = [col.name for col in EntityAddressUnified.__table__.columns]
    for name in model_cols:
        assert f'AS "{name}"' in sql
    assert 'AS "zip5_valid"' not in sql
    assert 'AS "geog"' not in sql
    assert "DISTINCT ON (_cnl.npi, _cnl.address_key)" in sql
    assert 'COALESCE(_cnl.taxonomy_array, _cnl.primary_taxonomy_array, ARRAY[0]::integer[]) AS "taxonomy_array"' in sql
    assert "ARRAY['custom_network']::character varying[] AS \"address_sources\"" in sql
    assert 'ARRAY[_cnl.network_id]::integer[] AS "canonical_network_ids"' in sql
    geog_sql = custom_csv_projected_relation_sql(include_geog=True)
    assert "DISTINCT ON" not in geog_sql
    assert 'AS "geog"' in geog_sql


def test_mixed_network_scope_separates_standard_geo_and_custom_params():
    manifest = _make_manifest(with_compact=True)
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 120, 40, "Custom A")
    cn2 = PinnedCustomNetwork(1500000002, 1, "csv_only", 50, 50, "Custom B")
    custom_scope = _make_custom_scope(selected=(cn1, cn2))

    with network_address_read_scope(
        manifest,
        (100, 200, 1500000001, 1500000002),
        access_scope_sha256="b" * 64,
        custom_scope=custom_scope,
    ) as scope:
        assert scope.has_custom_networks is True
        assert scope.is_mixed_custom is True
        assert scope.is_custom_only is False
        assert scope.effective_standard_network_ids == (100, 200)
        assert is_fast_list_card_mode("card", None, scope) is False
        assert has_scoped_geo_search_address_scores() is True
        assert scoped_geo_search_capabilities()["search_network_ids"] == (100, 200)

        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        geo_search = scoped_geo_search_relation_sql(std_rel, "a.lat IS NOT NULL")
        assert geo_search is not None and "network_geo_search" in geo_search

        params = scoped_address_parameters({})
        assert params["_canonical_network_ids"] == [100, 200]
        assert params["_cn_db_ids"] == [1500000001]
        assert params["_cn_db_versions"] == [2]
        assert params["_cn_loc_ids"] == [1500000001, 1500000002]
        assert params["_cn_loc_versions"] == [2, 1]
        assert params["_cn_all_ids"] == [1500000001, 1500000002]

        pub_rel = custom_public_base_address_relation_sql(custom_scope)
        csv_rel = custom_csv_projected_relation_sql()
        list_rel = custom_list_address_relation_sql(scope, std_rel)
        assert is_scoped_address_relation(pub_rel) is True
        assert is_scoped_address_relation(csv_rel) is True
        assert is_scoped_address_relation(list_rel) is True
        assert "UNION ALL" in list_rel
        assert _canonical_network_procedure_clause({}, None, EntityAddressUnified.npi) is not None


def test_custom_only_scope_handles_empty_standard_and_blocks_pricing():
    manifest = _make_manifest(with_compact=True)
    cn1 = PinnedCustomNetwork(1500000001, 3, "db_plus_csv", 10, 8, "Custom Only")
    custom_scope = _make_custom_scope(selected=(cn1,))

    with network_address_read_scope(
        manifest,
        (1500000001,),
        access_scope_sha256="c" * 64,
        custom_scope=custom_scope,
    ) as scope:
        assert scope.is_custom_only is True
        assert scope.is_mixed_custom is False
        assert scope.effective_standard_network_ids == ()
        assert has_scoped_geo_search_address_scores() is False
        assert scoped_geo_search_capabilities() == {}

        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        assert "_cn_std_empty WHERE FALSE" in std_rel
        assert is_scoped_address_relation(std_rel) is True
        assert scoped_geo_search_relation_sql(std_rel, "a.lat IS NOT NULL") is None

        proc_clause = _canonical_network_procedure_clause({}, None, EntityAddressUnified.npi)
        assert getattr(proc_clause, "value", None) is False


@pytest.mark.asyncio
async def test_custom_geo_branches_mixed_small_network_uses_npi_prefilter():
    manifest = _make_manifest(with_compact=True)
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 500, 100, "Small DB+CSV")
    cn2 = PinnedCustomNetwork(1500000002, 1, "csv_only", 200, 200, "CSV Only")
    small_scope = _make_custom_scope(selected=(cn1, cn2))

    with network_address_read_scope(
        manifest,
        (100, 200, 1500000001, 1500000002),
        access_scope_sha256="d" * 64,
        custom_scope=small_scope,
    ) as scope:
        branches = await build_custom_geo_branches(scope, _make_geo_branch_context(), _make_geo_branch_hooks())
        assert len(branches) == 2
        assert branches[0].po_evidence_prefilter is not None
        assert branches[0].po_bbox_prefilter is None
        assert "custom_network_location" in branches[1].address_table_sql
        assert "a.confidence_score >= 45" in branches[1].extra_clause

        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        mixed_nearby = NearbySqlQuery(
            taxonomy_conditions="",
            extra_clause="",
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql=std_rel,
            search_table_sql=scoped_geo_search_relation_sql(std_rel, "a.lat IS NOT NULL"),
            geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
            geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
            extra_geo_branches=branches,
            skip_primary_branch=False,
        )
        combined_sql = build_native_nearby_sql(mixed_nearby, use_search_page=True)
        assert "_office_eligible_geo AS MATERIALIZED" in combined_sql
        assert "_extra_eligible_geo_2 AS MATERIALIZED" in combined_sql
        assert "_extra_eligible_geo_3 AS MATERIALIZED" in combined_sql
        assert "network_geo_search" in combined_sql
        assert "page_geo._geo_arm = 0" in combined_sql
        assert "page_geo._geo_arm = 2" in combined_sql
        assert "page_geo._geo_arm = 3" in combined_sql


@pytest.mark.asyncio
async def test_custom_geo_branches_large_custom_only_uses_bbox_prefilter():
    manifest = _make_manifest(with_compact=True)
    large_cn = PinnedCustomNetwork(1500000003, 1, "db_plus_csv", 25_000, 1000, "Large 25K Custom")
    large_scope = _make_custom_scope(selected=(large_cn,))

    with network_address_read_scope(
        manifest,
        (1500000003,),
        access_scope_sha256="e" * 64,
        custom_scope=large_scope,
    ) as scope:
        branches = await build_custom_geo_branches(scope, _make_geo_branch_context(), _make_geo_branch_hooks())
        assert len(branches) == 2
        assert branches[0].po_evidence_prefilter is None
        assert branches[0].po_bbox_prefilter is not None

        custom_only_nearby = NearbySqlQuery(
            taxonomy_conditions="",
            extra_clause="",
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql=scoped_address_relation_sql("mrf.entity_address_unified"),
            geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
            geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
            extra_geo_branches=branches,
            skip_primary_branch=True,
        )
        cte_sql = _combined_eligible_geo_cte(custom_only_nearby)
        assert "_office_eligible_geo" not in cte_sql
        assert "_extra_eligible_geo_2 AS MATERIALIZED" in cte_sql
        lateral_sql = _hydrated_address_lateral_sql(
            custom_only_nearby, "\n       AND a.location_key = page_geo._geo_address_location_key"
        )
        assert "page_geo._geo_arm = 0" not in lateral_sql
        assert "page_geo._geo_arm = 2" in lateral_sql
        assert "page_geo._geo_arm = 3" in lateral_sql


def test_combined_eligible_geo_cte_empty_unpublished_custom_only():
    empty_nearby = NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="",
        extra_geo_branches=(),
        skip_primary_branch=True,
    )
    assert "WHERE FALSE" in _combined_eligible_geo_cte(empty_nearby)


def test_merge_custom_locations_with_score_floor_scoped_strictly_to_selected_custom():
    ak_shared = "11111111-1111-4111-8111-111111111111"
    ak_novel = "22222222-2222-4222-8222-222222222222"
    base_by_npi = {
        1000000004: [
            {"npi": 1000000004, "address_key": ak_shared, "confidence_score": 30, "address_score": 30},
        ]
    }
    custom_by_npi = {
        1000000004: [
            {"npi": 1000000004, "address_key": ak_shared, "confidence_score": 65, "address_score": 65},
            {"npi": 1000000004, "address_key": ak_novel, "confidence_score": 65, "address_score": 65},
        ]
    }
    selected_merged = merge_custom_locations_with_score_floor(base_by_npi, custom_by_npi, apply_score_floor=True)
    assert len(selected_merged[1000000004]) == 2
    assert selected_merged[1000000004][0]["confidence_score"] == CUSTOM_NETWORK_ADDRESS_SCORE
    assert selected_merged[1000000004][1]["address_key"] == ak_novel

    unfiltered_merged = merge_custom_locations_with_score_floor(base_by_npi, custom_by_npi, apply_score_floor=False)
    assert unfiltered_merged[1000000004][0]["confidence_score"] == 30
    assert len(unfiltered_merged[1000000004]) == 2


def test_unfiltered_owner_cache_key_isolates_clients_and_revisions():
    cn = PinnedCustomNetwork(1500000001, 1, "db_plus_csv", 10, 5, "Alpha Net")
    scope_a_r1 = _make_custom_scope(unfiltered=(cn,), client_id="client-alpha", client_revision=1)
    scope_a_r2 = _make_custom_scope(unfiltered=(cn,), client_id="client-alpha", client_revision=2)
    scope_b_r1 = _make_custom_scope(unfiltered=(cn,), client_id="client-beta", client_revision=1)

    base_key = "npi:1000000004"
    assert scoped_address_cache_key(base_key) == base_key

    tok = set_unfiltered_custom_scope(scope_a_r1)
    try:
        key_a_r1 = scoped_address_cache_key(base_key)
    finally:
        reset_unfiltered_custom_scope(tok)

    tok = set_unfiltered_custom_scope(scope_a_r2)
    try:
        key_a_r2 = scoped_address_cache_key(base_key)
    finally:
        reset_unfiltered_custom_scope(tok)

    tok = set_unfiltered_custom_scope(scope_b_r1)
    try:
        key_b_r1 = scoped_address_cache_key(base_key)
    finally:
        reset_unfiltered_custom_scope(tok)

    assert current_unfiltered_custom_scope() is None
    assert len({base_key, key_a_r1, key_a_r2, key_b_r1}) == 4


@pytest.mark.asyncio
async def test_fetch_custom_npi_memberships_and_merge_dedupes():
    ak1 = "11111111-1111-4111-8111-111111111111"
    loc_id = "33333333-3333-4333-8333-333333333333"
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 10, 5, "Alpha DB+CSV")
    cn2 = PinnedCustomNetwork(1500000002, 1, "csv_only", 5, 5, "Alpha CSV")
    custom_scope = _make_custom_scope(selected=(cn1, cn2))

    class _FakeSession:
        async def fetch(self, sql, *args):
            if "custom_network_member" in sql:
                return [{"npi": 1000000004, "network_id": 1500000001, "version": 2}]
            if "custom_network_location" in sql:
                return [
                    {
                        "npi": 1000000004,
                        "address_key": ak1,
                        "network_id": 1500000002,
                        "version": 1,
                        "location_id": loc_id,
                    }
                ]
            return [{"npi": 1000000004, "address_key": ak1}]

    memberships = await fetch_custom_npi_memberships_map(
        _FakeSession(),
        custom_scope,
        {(1000000004, ak1): 1},
        include_evidence=True,
    )
    entries = memberships[(1000000004, ak1)]
    assert [entry["network_id"] for entry in entries] == [1500000001, 1500000002]
    assert entries[0]["evidence_ids"] == [f"custom_network:1500000001:v2:1000000004:{ak1}"]
    assert entries[1]["location_id"] == loc_id

    merged = merge_membership_maps(
        {
            (1000000004, ak1): [
                {"network_id": 42, "provider_system": "npi", "provider_id": "1000000004", "location_id": ak1}
            ]
        },
        memberships,
    )
    assert [entry["network_id"] for entry in merged[(1000000004, ak1)]] == [42, 1500000001, 1500000002]


@pytest.mark.asyncio
async def test_read_custom_network_providers_csv_only_has_contiguous_asyncpg_params():
    cn_csv = PinnedCustomNetwork(1500000002, 1, "csv_only", 2, 2, "CSV Only")
    scope = _make_custom_scope(selected=(cn_csv,))
    captured = {}

    class _FakeDriver:
        async def fetch(self, sql, *args):
            captured["sql"] = sql
            captured["args"] = args
            return [
                {
                    "total_count": 1,
                    "npi": 1000000004,
                    "display_name": "SYNTHETIC CLINIC",
                    "locations_json": [
                        {
                            "location_id": "33333333-3333-4333-8333-333333333333",
                            "location_key": "f" * 64,
                            "first_line": "100 MAIN ST",
                            "second_line": None,
                            "city_name": "AUSTIN",
                            "state_name": "TX",
                            "postal_code": "78701",
                            "country_code": "US",
                            "lat": 30.2672,
                            "long": -97.7431,
                        }
                    ],
                }
            ]

    total, providers = await read_custom_network_providers(
        _FakeDriver(), scope, CustomProvidersQuery(limit=25, offset=0)
    )
    assert total == 1
    assert len(providers) == 1
    assert len(captured["args"]) == 9
    for idx in range(1, 10):
        assert f"${idx}" in captured["sql"]
    assert "$10" not in captured["sql"]


@pytest.mark.asyncio
async def test_resolve_custom_scope_replica_lag_returns_conflict():
    manifest = _make_manifest(with_compact=True)
    lag_driver = _FakeResolveDriver([], rev=4)

    with pytest.raises(SanicException) as lag_err:
        await resolve_custom_network_read_scope(
            lag_driver,
            manifest,
            client_id="client-alpha",
            requested_custom_ids=(1500000001,),
            client_revision=5,
        )
    assert lag_err.value.status_code == 409


def test_custom_csv_geog_query_uses_direct_geog_column():
    geog_query = NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql=custom_csv_projected_relation_sql(include_geog=True),
        geo_precision_clause="",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        address_has_geog=True,
    )
    assert _nearby_geography(geog_query) == "a.geog"


def _make_csv_geog_query() -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql=custom_csv_projected_relation_sql(include_geog=True),
        geo_precision_clause="",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        address_has_geog=True,
    )


def test_mixed_custom_scope_bypasses_compact_list_shortcuts():
    manifest = _make_manifest(with_compact=True)
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 50, 10, "Alpha Custom")
    custom_scope = _make_custom_scope(selected=(cn1,))

    with network_address_read_scope(
        manifest,
        (100, 1500000001),
        access_scope_sha256="f" * 64,
        custom_scope=custom_scope,
    ) as scope:
        assert scoped_address_insurance_predicate() == "TRUE"
        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        list_rel = custom_list_address_relation_sql(scope, std_rel)
        is_idx, resolved_idx = _provider_indexed_location_address(scope, list_rel, "mrf", "78701", False)
        assert is_idx is False
        assert resolved_idx == list_rel
        stats_sql, count_rel, _ = _provider_network_count_plan(
            scope, list_rel, {"state": "TX"}, ["c.type = 'primary'"], taxonomy_filter_count=0
        )
        assert stats_sql is None
        assert count_rel == list_rel
        assert _provider_plain_network_page(scope, {}, ["c.type = 'primary'"], "mrf", 25, is_plain=True) is None
        assert is_scoped_address_relation(custom_csv_projected_relation_sql(include_geog=True)) is True


def test_mixed_custom_scope_lateral_columns_and_po_prefilter():
    manifest = _make_manifest(with_compact=True)
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 50, 10, "Alpha Custom")
    custom_scope = _make_custom_scope(selected=(cn1,))
    geog_query = _make_csv_geog_query()

    with network_address_read_scope(
        manifest,
        (100, 1500000001),
        access_scope_sha256="f" * 64,
        custom_scope=custom_scope,
    ):
        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        lateral = _hydrated_address_lateral_sql(
            NearbySqlQuery(
                taxonomy_conditions="",
                extra_clause="",
                ilike_clause="",
                use_taxonomy_filter=False,
                primary_only=False,
                address_table_sql=std_rel,
                geo_precision_clause="",
                geo_type_clause="",
                extra_geo_branches=(geog_query,),
            ),
            "\n       AND a.location_key = page_geo._geo_address_location_key",
        )
        assert "SELECT a.*" not in lateral
        assert 'a."location_key"' in lateral
        assert 'a."geog"' not in lateral

        po_arm_query = NearbySqlQuery(
            taxonomy_conditions="",
            extra_clause="",
            ilike_clause="",
            use_taxonomy_filter=False,
            primary_only=False,
            address_table_sql=std_rel,
            geo_precision_clause="",
            geo_type_clause="",
            po_evidence_prefilter=PoEvidencePrefilter(
                evidence_npis_sql="SELECT 1000000004::bigint AS npi",
                npi_lookup_predicate_sql="a.npi = _pk.npi",
            ),
            extra_geo_branches=(geog_query,),
        )
        assert "SELECT 1000000004::bigint AS npi" in _combined_eligible_geo_cte(po_arm_query)


@pytest.mark.asyncio
async def test_custom_catalog_parses_json_aliases_and_enforces_ownership():
    class _CatalogDriver:
        async def fetchval(self, sql, *args):
            return True if "to_regclass" in sql else None

        async def fetch(self, sql, *args):
            if "FROM custom_networks.custom_network\n" in sql or "custom_network_version" not in sql:
                return []
            return [
                {
                    "network_id": 1500000001,
                    "display_name": "Alpha Preferred",
                    "aliases": '["Preferred","Tier 1"]',
                    "address_mode": "db_plus_csv",
                    "active_version": 1,
                    "archived": False,
                    "member_count": 10,
                    "location_count": 8,
                    "type1_count": 2,
                    "type2_count": 8,
                    "updated_at": None,
                }
            ]

    cat_items = await fetch_custom_catalog_items(_CatalogDriver(), "client-alpha")
    assert cat_items[0]["aliases"] == ["Preferred", "Tier 1"]
    with pytest.raises(NotFound):
        await matched_custom_network_ids_for_npi(
            _CatalogDriver(), "client-beta", 1000000004, [1500000001], require_owned=True
        )


def test_sa_named_sql_compiles_typed_binds_cleanly_on_asyncpg_dialect():
    from sqlalchemy import text as sa_text
    from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

    from api.custom_network_catalog_read import (
        _OFFICE_LEVEL_PAGE_SQL,
        _PROVIDER_LEVEL_PAGE_SQL,
        _matched_custom_office_networks_sql,
    )
    from api.custom_network_read_scope import _to_sa_named_sql

    dialect = PGDialect_asyncpg()
    sample_queries = [
        (
            "SELECT DISTINCT m.npi FROM custom_networks.custom_network_member AS m "
            "JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version) "
            "ON m.network_id = sel.network_id AND m.version = sel.version "
            "WHERE m.npi = ANY($3::bigint[]) AND ($4::double precision IS NULL OR $4::double precision > 0)",
            ([1500000001], [1], [1000000004], 15.0),
        ),
        (_matched_custom_office_networks_sql(), ([1500000001], "client-alpha", 1000000004)),
        (_PROVIDER_LEVEL_PAGE_SQL, ([1500000001], [1], None, 25, 0)),
        (
            _OFFICE_LEVEL_PAGE_SQL.format(union_sql="SELECT 1::bigint AS npi WHERE $1::bigint IS NULL"),
            (None, None, None, None, None, 25, 0),
        ),
    ]
    for pg_sql, args in sample_queries:
        named_sql, params = _to_sa_named_sql(pg_sql, args)
        compiled = sa_text(named_sql).compile(dialect=dialect)
        compiled_str = str(compiled)
        assert ":_p" not in compiled_str
        assert "$1" in compiled_str
        assert set(compiled.params) <= set(params)


@pytest.mark.asyncio
async def test_network_stats_page_handles_list_return_from_read_network_stats(monkeypatch):
    from api.endpoint import network_catalog as cat_ep
    from process import network_stats_read
    from process.network_stats_read import NetworkStatsQuery

    manifest = _make_manifest(with_compact=True)
    std_entry = {"network_id": 100, "summary": {"total_npi_count": 10}}

    async def _fake_read_stats(*_args, **_kwargs):
        return [std_entry]

    monkeypatch.setattr(network_stats_read, "read_network_stats", _fake_read_stats)
    page = await cat_ep._read_network_stats_page(
        _FakeResolveDriver([]),
        NetworkStatsQuery(network_ids=(100,)),
        (),
        "client-alpha",
        manifest,
    )
    assert page["items"] == [std_entry]
    assert page["generation"] == "101"


def _sample_fhir_catalog_fixture() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Return a synthetic fhir-plans-v1 catalog page and raw custom catalog row."""
    base_page = {
        "generation": "101",
        "approved_custom_revision": "7",
        "view": "fhir-plans-v1",
        "metadata_generation": "a" * 64,
        "metadata_approved_revision": "7",
        "continuation_scope_sha256": "b" * 64,
        "total": 1,
        "offset": 0,
        "limit": 25,
        "next_offset": None,
        "items": ({"network_id": 100, "display_name": "Standard Net"},),
    }
    raw_custom_items = [
        {
            "network_id": 1500000001,
            "display_name": "Custom Alpha",
            "aliases": ["Alpha"],
            "archived": False,
            "revision": 2,
            "directory_available": True,
            "priceable": False,
            "benefit_codes": None,
            "companies": [],
            "source_bindings": [],
        }
    ]
    return base_page, raw_custom_items


@pytest.mark.asyncio
async def test_fhir_catalog_list_merges_custom_with_fhir_plans_shape(monkeypatch):
    """Ensure fhir-plans-v1 catalog pages append custom items with exact nested envelope keys."""
    from api.endpoint import network_catalog as cat_ep
    from process.registry_fhir_catalog_read import FHIRCatalogQuery

    base_page, raw_custom_items = _sample_fhir_catalog_fixture()

    async def _fake_read_fhir(*_args, **_kwargs):
        return base_page

    async def _fake_custom_items(*_args, **_kwargs):
        return raw_custom_items

    monkeypatch.setattr(cat_ep, "read_fhir_catalog", _fake_read_fhir)
    monkeypatch.setattr("api.custom_network_read_scope.fetch_custom_catalog_items", _fake_custom_items)
    selector = cat_ep.FHIRCatalogSelection(FHIRCatalogQuery(limit=25, offset=0))
    merged = await cat_ep._read_fhir_catalog_page(object(), selector, (), {}, "client-alpha", None)
    assert "has_more" not in merged and merged["total"] == 2 and merged["next_offset"] is None
    expected_keys = {
        "network_id",
        "display_name",
        "aliases",
        "archived",
        "revision",
        "directory_available",
        "priceable",
        "benefit_codes",
        "matching_relationships",
        "source_bindings",
    }
    custom_item = merged["items"][1]
    assert set(custom_item) == expected_keys
    assert custom_item["matching_relationships"]["limit"] == 5 and custom_item["source_bindings"]["limit"] == 5
    filtered = await cat_ep._read_fhir_catalog_page(
        object(),
        cat_ep.FHIRCatalogSelection(FHIRCatalogQuery(limit=25, offset=0, state=("TX",))),
        (),
        {},
        "client-alpha",
        None,
    )
    assert filtered["total"] == 1


@pytest.mark.asyncio
async def test_pure_po_plus_custom_enforces_geo_probe_and_list_unified_detection():
    from api.network_provider_only_npi import (
        PO_FALLBACK_ROW_FLAG,
        _merge_custom_db_rows,
        prepare_nearby_po_filters,
        resolve_list_po_address_table,
    )
    from api.network_provider_only_scope import NetworkProviderOnlyScope, ProviderOnlyLocationPolicy

    manifest = _make_manifest(with_compact=True)
    po_scope = NetworkProviderOnlyScope(
        pure_po_network_ids=(500,),
        mixed_network_ids=(),
        office_network_ids=(),
        schema_name=manifest.schema_name,
        base_schema="mrf",
        base_table="entity_address_unified",
        custom_schema=None,
        custom_table=None,
        location_policy=ProviderOnlyLocationPolicy(),
    )
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 50, 10, "Custom A")
    custom_scope = _make_custom_scope(selected=(cn1,))

    extra_filters: list[str] = []
    plan_sql, _search = prepare_nearby_po_filters(
        po_scope, extra_filters, None, SimpleNamespace(table_sql="mrf.provider_geo_search")
    )
    assert plan_sql is None
    assert len(extra_filters) == 1
    assert "EXISTS" in extra_filters[0] and "_po_pure_network_ids" in extra_filters[0]

    with network_address_read_scope(
        manifest,
        (500, 1500000001),
        access_scope_sha256="f" * 64,
        provider_only=po_scope,
        custom_scope=custom_scope,
    ) as scope:
        list_rel = resolve_list_po_address_table(
            scope, "mrf.entity_address_unified", is_list_unified=True, list_unified_cols={"inferred_npi"}
        )
        assert is_scoped_address_relation(list_rel) is True

    merged = _merge_custom_db_rows(
        [{"location_key": "a" * 64, PO_FALLBACK_ROW_FLAG: True}],
        [{"location_key": "a" * 64}],
    )
    assert PO_FALLBACK_ROW_FLAG not in merged[0]


@pytest.mark.asyncio
async def test_custom_providers_empty_page_total_gist_and_page_wide_dedupe():
    from api.endpoint.network_providers import _merge_provider_entries

    cn_csv = PinnedCustomNetwork(1500000002, 1, "csv_only", 2, 2, "CSV Only")
    scope = _make_custom_scope(selected=(cn_csv,))
    captured = {}

    class _EmptyPageDriver:
        async def fetch(self, sql, *args):
            captured["sql"] = sql
            return [{"total_count": 12, "npi": None, "display_name": None, "locations_json": []}]

    total, providers = await read_custom_network_providers(
        _EmptyPageDriver(), scope, CustomProvidersQuery(limit=25, offset=100)
    )
    assert total == 12
    assert providers == []
    assert "ST_DWithin(\n                   l.geog," in captured["sql"]
    assert "OR address_key = $2::uuid" not in captured["sql"]
    assert "ROW_NUMBER() OVER (PARTITION BY fo.npi ORDER BY fo.location_id ASC)" in captured["sql"]

    shared_loc = {"location_id": "11111111-1111-4111-8111-111111111111", "location_key": "a" * 64}
    merged_entries = _merge_provider_entries(
        [{"provider_system": "npi", "provider_id": "1000000001", "npi": 1000000001, "locations": [shared_loc]}],
        [{"provider_system": "npi", "provider_id": "1000000002", "npi": 1000000002, "locations": [shared_loc]}],
    )
    assert len(merged_entries) == 1
    assert merged_entries[0]["provider_id"] == "1000000001"


@pytest.mark.asyncio
async def test_private_csv_office_blocks_unrelated_db_network_and_office_only_sql():
    ak_public = "11111111-1111-4111-8111-111111111111"
    ak_private = "99999999-9999-4999-8999-999999999999"
    ak_payer_only = "77777777-7777-4777-8777-777777777777"
    loc_private = "88888888-8888-4888-8888-888888888888"
    cn_db = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 10, 0, "DB Net")
    cn_csv = PinnedCustomNetwork(1500000002, 1, "csv_only", 5, 5, "CSV Net")
    custom_scope = _make_custom_scope(selected=(cn_db, cn_csv))
    recorded_base_sqls: list[str] = []

    class _PrivateOfficeSession:
        async def fetch(self, sql, *args):
            if "custom_network_member" in sql:
                return [{"npi": 1000000004, "network_id": 1500000001, "version": 2}]
            if "custom_network_location" in sql:
                return [
                    {
                        "npi": 1000000004,
                        "address_key": ak_private,
                        "network_id": 1500000002,
                        "version": 1,
                        "location_id": loc_private,
                        "origin": "csv_geocoded",
                    }
                ]
            recorded_base_sqls.append(sql)
            return [{"npi": 1000000004, "address_key": ak_public}]

    memberships = await fetch_custom_npi_memberships_map(
        _PrivateOfficeSession(),
        custom_scope,
        {(1000000004, ak_public): 1, (1000000004, ak_private): 1, (1000000004, ak_payer_only): 1},
    )
    assert [entry["network_id"] for entry in memberships[(1000000004, ak_public)]] == [1500000001]
    assert [entry["network_id"] for entry in memberships[(1000000004, ak_private)]] == [1500000002]
    assert (1000000004, ak_payer_only) not in memberships
    assert recorded_base_sqls and "entity_address_unified" in recorded_base_sqls[0]

    captured_sqls = []

    class _OfficeOnlyDriver:
        async def fetchval(self, sql, *args):
            return True if "to_regclass" in sql else None

        async def fetch(self, sql, *args):
            captured_sqls.append(sql)
            return [{"network_id": 1500000001}]

    matched = await matched_custom_network_ids_for_npi(
        _OfficeOnlyDriver(), "client-alpha", 1000000004, [1500000001], office_only=True
    )
    assert matched == [1500000001]
    assert "custom_network_location" in captured_sqls[-1]
    assert "entity_address_unified" in captured_sqls[-1]


@pytest.mark.asyncio
async def test_batch_cache_headers_and_scoped_member_resolution(monkeypatch):
    """Cover batch cache header selection and combined provider-only/custom member resolution."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from api.custom_network_read_scope import (
        CUSTOM_CLIENT_ID_HEADER,
        custom_batch_cache_headers,
        resolve_scoped_batch_member_npis,
    )

    assert custom_batch_cache_headers(SimpleNamespace(headers={}), None) is None
    assert custom_batch_cache_headers(SimpleNamespace(headers={CUSTOM_CLIENT_ID_HEADER: "c1"}), None) == {
        "Cache-Control": "private, no-store"
    }
    assert custom_batch_cache_headers(SimpleNamespace(headers={}), object()) == {"Cache-Control": "private, no-store"}

    assert await resolve_scoped_batch_member_npis(None, None, [1000000004], {}) == set()
    scope_both = SimpleNamespace(
        has_provider_only=True,
        has_custom_networks=True,
        provider_only=object(),
        custom_scope=object(),
    )
    monkeypatch.setattr("db.connection.current_session", lambda: (_ for _ in ()).throw(RuntimeError("no session")))
    assert await resolve_scoped_batch_member_npis(None, scope_both, [1000000004], {1000000004: {}}) == set()
    monkeypatch.setattr("db.connection.current_session", lambda: object())
    monkeypatch.setattr(
        "api.network_provider_only_scope.resolve_point_provider_only_npis",
        AsyncMock(return_value={1000000004, 1000000099}),
    )
    monkeypatch.setattr(
        "api.custom_network_read_scope.fetch_custom_member_npis",
        AsyncMock(return_value={1000000005, 1000000099}),
    )
    resolved = await resolve_scoped_batch_member_npis(
        None, scope_both, [1000000004, 1000000005, 1000000099], {1000000004: {}, 1000000005: {}}
    )
    assert resolved == {1000000004, 1000000005}
    scope_custom_only = SimpleNamespace(has_provider_only=False, has_custom_networks=True, custom_scope=object())
    assert await resolve_scoped_batch_member_npis(object(), scope_custom_only, [1000000005], {1000000005: {}}) == {
        1000000005
    }
    scope_po_only = SimpleNamespace(has_provider_only=True, has_custom_networks=False, provider_only=object())
    assert await resolve_scoped_batch_member_npis(object(), scope_po_only, [1000000004], {1000000004: {}}) == {
        1000000004
    }


def test_matched_office_sql_uses_runtime_or_manifest_schema(monkeypatch):
    """Ensure office-membership SQL dynamically quotes runtime or manifest base relations."""
    from api.custom_network_catalog_read import _matched_custom_office_networks_sql

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "alt_runtime")
    env_sql = _matched_custom_office_networks_sql()
    assert 'FROM ONLY "alt_runtime"."entity_address_unified" AS a' in env_sql
    assert "FROM mrf.entity_address_unified" not in env_sql

    flat_manifest = SimpleNamespace(schema_name="serving_flat", compact_layout=None)
    assert 'FROM ONLY "serving_flat"."entity_address_unified" AS a' in _matched_custom_office_networks_sql(
        flat_manifest
    )

    compact_manifest = SimpleNamespace(
        compact_layout=SimpleNamespace(
            base=SimpleNamespace(schema_name="s_base", table_name="addr_base"),
            custom=SimpleNamespace(schema_name="s_cust", table_name="addr_shadow"),
        )
    )
    compact_sql = _matched_custom_office_networks_sql(compact_manifest)
    assert 'FROM ONLY "s_base"."addr_base" AS a' in compact_sql
    assert 'ONLY "s_cust"."addr_shadow" AS _sh' in compact_sql


@pytest.mark.asyncio
async def test_unfiltered_scope_holds_reader_and_detects_pruned_version(monkeypatch):
    """Hold db.reader_session open across unfiltered hydration and return 409 if pruned."""
    from contextlib import asynccontextmanager

    from api.network_address_scope import _bind_unfiltered_custom_scope

    cn_active = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 5, 3, "Alpha")
    unf_scope = _make_custom_scope(unfiltered=(cn_active,))
    reader_state = {"open": False, "entered": 0}

    class _ReaderSession:
        def __init__(self, count_val: int):
            self.count_val = count_val

        async def fetchval(self, _sql, *_args):
            return self.count_val

    @asynccontextmanager
    async def _fake_reader_session(count_val: int = 1):
        reader_state["open"] = True
        reader_state["entered"] += 1
        try:
            yield _ReaderSession(count_val)
        finally:
            reader_state["open"] = False

    monkeypatch.setattr("api.control_auth.require_control_auth", lambda _req: None)
    monkeypatch.setattr(
        "api.custom_network_read_scope.resolve_custom_network_read_scope",
        lambda *_a, **_kw: _async_return(unf_scope),
    )
    monkeypatch.setattr("db.connection.db.reader_session", lambda: _fake_reader_session(1))

    req_with_none = SimpleNamespace(
        headers={CUSTOM_CLIENT_ID_HEADER: "client-alpha"}, ctx=SimpleNamespace(sa_session=None)
    )
    async with _bind_unfiltered_custom_scope(req_with_none) as bound_scope:
        assert bound_scope is unf_scope
        assert reader_state["open"] is True
        assert req_with_none.ctx.sa_session is not None
    assert reader_state["open"] is False
    assert req_with_none.ctx.sa_session is None

    monkeypatch.setattr("db.connection.db.reader_session", lambda: _fake_reader_session(0))
    req_pruned = SimpleNamespace(headers={CUSTOM_CLIENT_ID_HEADER: "client-alpha"}, ctx=SimpleNamespace())
    with pytest.raises(SanicException) as conflict_err:
        async with _bind_unfiltered_custom_scope(req_pruned):
            assert hasattr(req_pruned.ctx, "sa_session")
    assert conflict_err.value.status_code == 409
    assert not hasattr(req_pruned.ctx, "sa_session")


async def _async_return(val):
    return val


@pytest.mark.asyncio
async def test_managed_detail_rejects_excluded_custom_networks(monkeypatch):
    """Ensure policy exclusions deny custom-only and mixed managed selections."""
    from api.provider_detail_network_read import _selected_networks, managed_provider_network_read_scope
    from process.registry_network_catalog_read import RegistryNetworkCatalogError

    manifest = _make_manifest(with_compact=True)

    class _FailIfQueriedDriver:
        async def fetchval(self, *_args):
            raise AssertionError("Excluded selector must be rejected before SQL")

    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
        await _selected_networks(_FailIfQueriedDriver(), (1500000001,), manifest, (1500000001,), "mrf", None)
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
        await _selected_networks(_FailIfQueriedDriver(), (100, 1500000001), manifest, (1500000001,), "mrf", None)

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _fake_snapshot(_session, _gen, _schema):
        yield manifest, SimpleNamespace(schema_name="mrf")

    monkeypatch.setattr("api.provider_detail_network_read._read_driver", lambda _s: _async_return(object()))
    monkeypatch.setattr("api.provider_detail_network_read.api_catalog_read_snapshot", _fake_snapshot)
    monkeypatch.setattr(
        "api.provider_detail_network_read._selected_networks",
        lambda *_a: _async_return((1500000001,)),
    )
    fake_session = SimpleNamespace(get_transaction=lambda: object())
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
        async with managed_provider_network_read_scope(
            fake_session,
            selector=(1500000001,),
            network_generation=manifest.generation_id,
            excluded_network_ids=(1500000001,),
            access_scope_sha256="a" * 64,
        ):
            pytest.fail("Expected managed_provider_network_read_scope to deny excluded custom network")


@pytest.mark.asyncio
async def test_unfiltered_scope_filters_excluded_custom_networks():
    """Ensure unfiltered custom scope omits policy-excluded custom network IDs."""
    network_entries = [
        {
            "network_id": 1500000001,
            "display_name": "Allowed Net",
            "address_mode": "db_plus_csv",
            "active_version": 2,
            "member_count": 10,
            "location_count": 4,
        },
        {
            "network_id": 1500000002,
            "display_name": "Excluded Net",
            "address_mode": "csv_only",
            "active_version": 1,
            "member_count": 5,
            "location_count": 5,
        },
    ]
    driver = _FakeResolveDriver(network_entries)
    filtered_scope = await resolve_custom_network_read_scope(
        driver,
        None,
        client_id="client-alpha",
        unfiltered=True,
        excluded_network_ids=(1500000002,),
    )
    assert filtered_scope is not None
    assert [net.network_id for net in filtered_scope.unfiltered_networks] == [1500000001]
    assert (
        await resolve_custom_network_read_scope(
            driver,
            None,
            client_id="client-alpha",
            unfiltered=True,
            excluded_network_ids=(1500000001, 1500000002),
        )
        is None
    )


def test_mixed_custom_list_plain_page():
    """Verify mixed standard+custom list_providers uses top-K UNION and indexed hydration."""
    manifest = _make_manifest(with_compact=True)
    cn1 = PinnedCustomNetwork(1500000001, 2, "db_plus_csv", 50, 10, "Alpha Custom")
    cn2 = PinnedCustomNetwork(1500000002, 1, "csv_only", 20, 20, "Beta Custom")
    custom_scope = _make_custom_scope(selected=(cn1, cn2))

    with network_address_read_scope(
        manifest,
        (100, 1500000001, 1500000002),
        access_scope_sha256="f" * 64,
        custom_scope=custom_scope,
    ) as scope:
        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        list_rel = custom_list_address_relation_sql(scope, std_rel)
        plan = _provider_plain_network_page(
            scope,
            {"state": "MI"},
            ["c.type IN ('primary', 'secondary', 'practice', 'site')", "state_name = :state"],
            "mrf",
            25,
            is_plain=True,
            taxonomy_page=("", "prior_cte AS (SELECT 1)"),
            address_source=(f"{list_rel} as c", True),
        )
        assert plan is not None
        keys, fallback, wrap_page, hydration_source = plan
        assert keys == "prior_cte AS (SELECT 1)"
        assert fallback is None
        sql = wrap_page("unused_fallback")
        assert "network_geo_search" in sql
        assert "custom_network_member" in sql
        assert "custom_network_location" in sql
        assert "LIMIT (CAST(:limit AS bigint) + CAST(:start AS bigint))" in sql
        assert "ORDER BY npi LIMIT :limit OFFSET :start" in sql
        hyd_rel = hydration_source.split(" as c", 1)[0].strip()
        assert is_scoped_address_relation(hyd_rel) is True


def test_mixed_custom_list_zip_fallback():
    """Verify zip-filtered and unmatched-source branches in mixed list planner."""
    manifest = _make_manifest(with_compact=True)
    cn_csv = PinnedCustomNetwork(1500000002, 1, "csv_only", 20, 20, "Beta Custom")
    custom_scope = _make_custom_scope(selected=(cn_csv,))

    with network_address_read_scope(
        manifest,
        (100, 1500000002),
        access_scope_sha256="f" * 64,
        custom_scope=custom_scope,
    ) as scope:
        std_rel = scoped_address_relation_sql("mrf.entity_address_unified")
        list_rel = custom_list_address_relation_sql(scope, std_rel, has_inferred_npi=False)
        zip_plan = _provider_plain_network_page(
            scope,
            {"zip_code": "49503"},
            ["c.type = 'primary'", "c.zip5 = :zip5"],
            "mrf",
            25,
            is_plain=True,
            taxonomy_page=("JOIN q ON TRUE", None),
            address_source=(f"{list_rel} as c\n    JOIN q ON TRUE", False),
        )
        assert zip_plan is not None
        zip_sql = zip_plan[2]("unused")
        assert 'network_geo_search" AS c' not in zip_sql
        assert "projected.location_key=office.location_key" in zip_sql
        assert "custom_network_member" not in zip_sql
        assert "custom_network_location" in zip_sql
        assert "JOIN q ON TRUE" in zip_plan[3]

        no_match_plan = _provider_plain_network_page(
            scope, {}, [], "mrf", 25, is_plain=True, address_source=("unmatched_alias_only", True)
        )
        assert no_match_plan is not None
        assert no_match_plan[3].endswith(" as c")


def test_mixed_custom_list_scope_guards():
    """Verify blocked filters, db-only custom scope, and pure-custom guard."""
    manifest = _make_manifest(with_compact=True)
    cn_csv = PinnedCustomNetwork(1500000002, 1, "csv_only", 20, 20, "Beta Custom")
    custom_scope = _make_custom_scope(selected=(cn_csv,))

    with network_address_read_scope(
        manifest,
        (100, 1500000002),
        access_scope_sha256="f" * 64,
        custom_scope=custom_scope,
    ) as scope:
        blocked = _provider_plain_network_page(
            scope,
            {"npi": "1234567890"},
            ["c.type = 'primary'"],
            "mrf",
            25,
            is_plain=True,
            address_source=("x as c", True),
        )
        assert blocked is None

    db_only_net = PinnedCustomNetwork(1500000003, 1, "db_plus_csv", 5, 0, "DB Only")
    with network_address_read_scope(
        manifest,
        (100, 1500000003),
        access_scope_sha256="f" * 64,
        custom_scope=_make_custom_scope(selected=(db_only_net,)),
    ) as db_only_scope:
        db_only_plan = _provider_plain_network_page(
            db_only_scope,
            {},
            ["c.type = 'primary'"],
            "mrf",
            25,
            is_plain=True,
            address_source=("(SELECT 1) as c", True),
        )
        assert db_only_plan is not None
        assert "custom_network_location" not in db_only_plan[2]("unused")

    with network_address_read_scope(
        manifest, (1500000002,), access_scope_sha256="f" * 64, custom_scope=custom_scope
    ) as pure_custom_scope:
        assert (
            _provider_plain_network_page(
                pure_custom_scope,
                {"state": "MI"},
                ["c.type = 'primary'"],
                "mrf",
                25,
                is_plain=True,
                address_source=("(SELECT 1) as c", True),
            )
            is None
        )
