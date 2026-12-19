# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Verify NPI range sharding and partial-refresh SQL helpers preserve parity."""

from __future__ import annotations

import importlib
from unittest.mock import AsyncMock

import pytest

from process import entity_address_partial_projection as partial_projection
from process import entity_address_source_sharding as source_sharding

native = importlib.import_module("process.entity_address_unified")


def test_live_source_filter_sql_handles_empty_and_selected_sources():
    """Live source filter returns empty SQL without sources and keeps sibling fences when scoped."""
    assert source_sharding.live_source_filter_sql(native, "mrf", "live") == ""
    assert source_sharding.live_source_filter_sql(native, "mrf", "live", source_ids=[]) == ""

    scoped_sql = source_sharding.live_source_filter_sql(native, "mrf", "live", source_ids=["payer_a"])
    assert "COALESCE(CARDINALITY(live.source_record_ids), 0) > 0" in scoped_sql
    assert "JOIN mrf.provider_directory_source AS sibling_source" in scoped_sql
    assert "matched_sibling.source_id" in scoped_sql
    assert "selected_source.source_id = ANY(ARRAY['payer_a']::varchar[])" in scoped_sql


def test_prepare_affected_live_locations_sql_reuses_context_npi_relation():
    """Affected live-location SQL uses UNION ALL, unknown-group gating, and indexed NPI context."""
    fallback_sql = source_sharding.prepare_affected_live_locations_sql(
        native,
        "mrf",
        live_table="entity_address_unified",
        affected_group_table="stage_pd_groups",
        replacement_lookup_table="stage_lookup",
        affected_location_table="stage_live_locs",
    )
    assert "SELECT DISTINCT affected.entity_npi FROM mrf.stage_pd_groups AS affected" in fallback_sql
    assert "UNION ALL" in fallback_sql
    assert "AND live.entity_type = 'npi'" in fallback_sql
    assert "AND EXISTS (SELECT 1 FROM affected_unknown_groups LIMIT 1)" in fallback_sql

    active_proj = partial_projection._Projection(
        '"mrf"."proj"',
        '"mrf"."scope"',
        '"mrf"."ctx_npi"',
        ("payer_a",),
        "run_1",
        context_relation='"mrf"."ctx_npi"',
        context_group_table="stage_pd_groups",
    )
    token = partial_projection._ACTIVE.set(active_proj)
    try:
        assert partial_projection.context_npi_relation(None) is None
        assert partial_projection.context_npi_relation("other_groups") is None
        assert partial_projection.context_npi_relation("stage_pd_groups") == '"mrf"."ctx_npi"'
        indexed_sql = source_sharding.prepare_affected_live_locations_sql(
            native,
            "mrf",
            live_table="entity_address_unified",
            affected_group_table="stage_pd_groups",
            replacement_lookup_table="stage_lookup",
            affected_location_table="stage_live_locs",
        )
        assert 'SELECT npi AS entity_npi FROM "mrf"."ctx_npi" WHERE npi IS NOT NULL' in indexed_sql
    finally:
        partial_projection._ACTIVE.reset(token)


def test_expand_overlay_shards_covers_cached_and_uncached_variants():
    """Overlay sharding splits cached, uncached-group, and uncached-run queries into disjoint bounds."""
    ranges = [(1000000000, 1500000000), (1500000000, 2000000000)]
    sample_sql = "SELECT 1 FROM unrelated"
    assert partial_projection.expand_overlay_shards(sample_sql, []) == [sample_sql]
    assert partial_projection.expand_overlay_shards(sample_sql, ranges) == [sample_sql]

    cached_with_context = (
        "WITH current_overlay AS (SELECT * FROM proj AS overlay "
        "WHERE overlay.npi >= 1000000000 AND overlay.npi <= 9999999999 "
        "UNION ALL (WITH affected_npis AS MATERIALIZED ("
        "SELECT npi AS entity_npi FROM ctx_npi WHERE npi IS NOT NULL ORDER BY npi) SELECT * FROM ov)) "
        "SELECT 'provider_directory_fhir'::varchar AS address_source FROM current_overlay AS overlay"
    )
    shards_ctx = partial_projection.expand_overlay_shards(cached_with_context, ranges)
    assert len(shards_ctx) == 2
    assert "overlay.npi >= 1000000000 AND overlay.npi < 1500000000" in shards_ctx[0]
    assert "WHERE npi IS NOT NULL AND npi >= 1000000000 AND npi < 1500000000 ORDER BY npi" in shards_ctx[0]

    cached_with_groups = cached_with_context.replace(
        "SELECT npi AS entity_npi FROM ctx_npi WHERE npi IS NOT NULL ORDER BY npi",
        "SELECT DISTINCT entity_npi FROM grp WHERE entity_npi IS NOT NULL ORDER BY entity_npi",
    )
    shards_grp = partial_projection.expand_overlay_shards(cached_with_groups, ranges)
    assert "WHERE entity_npi IS NOT NULL AND entity_npi >= 1500000000 AND entity_npi < 2000000000" in shards_grp[1]

    cached_only = (
        "WITH current_overlay AS (SELECT * FROM proj AS overlay "
        "WHERE overlay.npi >= 1000000000 AND overlay.npi <= 9999999999) "
        "SELECT 'provider_directory_fhir'::varchar AS address_source FROM current_overlay AS overlay"
    )
    shards_only = partial_projection.expand_overlay_shards(cached_only, ranges)
    assert len(shards_only) == 2
    assert "overlay.npi >= 1500000000 AND overlay.npi < 2000000000" in shards_only[1]

    uncached_group = (
        "WITH affected_npis AS MATERIALIZED (SELECT DISTINCT affected.entity_npi FROM mrf.grp AS affected "
        "WHERE affected.entity_npi IS NOT NULL) "
        "SELECT 'provider_directory_fhir'::varchar AS address_source FROM current_overlay AS overlay"
    )
    shards_uncached_grp = source_sharding.expand_source_shards(uncached_group, [], ranges)
    assert len(shards_uncached_grp) == 2
    assert "affected.entity_npi >= 1000000000 AND affected.entity_npi < 1500000000" in shards_uncached_grp[0]

    uncached_full = (
        "WITH current_overlay AS MATERIALIZED (SELECT * FROM mrf.provider_directory_address_overlay AS overlay "
        "JOIN dataset ON TRUE WHERE overlay.last_seen_run_id = dataset.run_id) "
        "SELECT 'provider_directory_fhir'::varchar AS address_source FROM current_overlay AS overlay"
    )
    shards_uncached_full = source_sharding.expand_source_shards(uncached_full, [], ranges)
    assert len(shards_uncached_full) == 2
    assert (
        "WHERE overlay.npi >= 1000000000 AND overlay.npi < 1500000000 AND overlay.last_seen_run_id"
        in shards_uncached_full[0]
    )


def test_expand_source_shards_narrows_prefiltered_and_cms_npd_queries():
    """Standard NPI sources and CMS NPD push shard bounds into both source aliases and group subqueries."""
    ranges = [(1000000000, 1500000000), (1500000000, 2000000000)]
    specs = source_sharding.source_shard_specs(native, "mrf", ranges, [], [], [], ranges)
    cms_query = (
        "SELECT 'cms_npd'::varchar AS address_source FROM mrf.cms_npd_address AS c "
        "JOIN (SELECT DISTINCT entity_npi FROM mrf.grp WHERE entity_npi IS NOT NULL) AS affected_npi "
        "ON affected_npi.entity_npi = c.npi WHERE c.npi IS NOT NULL"
    )
    expanded = source_sharding.expand_source_shards(cms_query, specs)
    assert len(expanded) == 2
    assert "AND c.npi >= 1000000000" in expanded[0]
    assert "AND entity_npi >= 1000000000" in expanded[0]

    mrf_query = "SELECT 'mrf'::varchar AS address_source FROM mrf.mrf_address AS a WHERE a.npi IS NOT NULL"
    assert source_sharding.expand_source_shards(mrf_query, specs) == [mrf_query]

    facility_query = "SELECT 'facility'::varchar AS address_source FROM mrf.facility_anchor AS fa"
    assert source_sharding.expand_source_shards(facility_query, specs) == [facility_query]


def _sample_sharding_inputs() -> tuple[list[str], dict[str, bool]]:
    """Build synthetic source queries and relation availability flags."""
    base_queries = [
        "SELECT 'nppes'::varchar AS address_source FROM mrf.npi_address AS a WHERE a.npi IS NOT NULL",
        "SELECT 'cms_npd'::varchar AS address_source FROM mrf.cms_npd_address AS c WHERE c.npi IS NOT NULL",
        "WITH current_overlay AS MATERIALIZED (SELECT * FROM ov WHERE overlay.last_seen_run_id = dataset.run_id) "
        "SELECT 'provider_directory_fhir'::varchar AS address_source FROM current_overlay AS overlay",
    ]
    available_by_relation = {
        "npi_address": True,
        "cms_npd_address": True,
        "provider_directory_address_overlay": True,
    }
    return base_queries, available_by_relation


@pytest.mark.asyncio
async def test_maybe_shard_source_selects_skips_when_disabled_or_empty(monkeypatch):
    """Source sharding preserves unsharded queries when disabled, limited, or empty."""
    base_queries, available_by_relation = _sample_sharding_inputs()
    for shards, limit, is_partial, group_table in (
        (1, None, False, None),
        (4, 100, False, None),
        (4, None, True, None),
    ):
        assert (
            await source_sharding.maybe_shard_source_selects(
                native,
                "mrf",
                base_queries,
                available_by_relation,
                source_table_shards=shards,
                test_limit_per_source=limit,
                partial_source_refresh=is_partial,
                affected_group_table=group_table,
            )
            == base_queries
        )

    monkeypatch.setattr(native, "_npi_table_ranges", AsyncMock(return_value=[]))
    assert (
        await source_sharding.maybe_shard_source_selects(
            native,
            "mrf",
            base_queries,
            available_by_relation,
            source_table_shards=4,
            test_limit_per_source=None,
            partial_source_refresh=True,
            affected_group_table="stage_pd_groups",
        )
        == base_queries
    )


@pytest.mark.asyncio
async def test_maybe_shard_source_selects_expands_partial_and_full_ranges(monkeypatch):
    """Source sharding expands eligible NPI and overlay queries in both partial and full modes."""
    base_queries, available_by_relation = _sample_sharding_inputs()
    sample_ranges = [(1000000000, 1500000000), (1500000000, 2000000000)]
    monkeypatch.setattr(native, "_npi_table_ranges", AsyncMock(return_value=sample_ranges))
    monkeypatch.setattr(partial_projection, "_has_npi_index", AsyncMock(return_value=True))

    partial_sharded = await source_sharding.maybe_shard_source_selects(
        native,
        "mrf",
        base_queries,
        available_by_relation,
        source_table_shards=2,
        test_limit_per_source=None,
        partial_source_refresh=True,
        affected_group_table="stage_pd_groups",
    )
    assert len(partial_sharded) == 6

    full_sharded = await source_sharding.maybe_shard_source_selects(
        native,
        "mrf",
        base_queries,
        available_by_relation,
        source_table_shards=2,
        test_limit_per_source=None,
        partial_source_refresh=False,
        affected_group_table=None,
    )
    assert len(full_sharded) == 6


@pytest.mark.asyncio
async def test_full_overlay_scans_each_indexed_range_before_dataset_joins(monkeypatch):
    """Only unfiltered, indexed, full projection can read one range before checking membership."""
    available = dict.fromkeys(native.PROVIDER_DIRECTORY_DATASET_FENCE_TABLES, True)
    ranges = [(1000000000, 1500000000), (1500000000, 2000000000)]
    monkeypatch.setattr(native, "_npi_table_ranges", AsyncMock(return_value=ranges))
    index_check = AsyncMock(return_value=True)
    monkeypatch.setattr(partial_projection, "_has_npi_index", index_check)

    async def render(**filters):
        (unsharded,) = native._current_provider_directory_source_selects(
            "sample", available, [], has_compatibility_data=True, **filters
        )
        shards = await source_sharding.maybe_shard_source_selects(
            native,
            "sample",
            [unsharded],
            available,
            source_table_shards=2,
            test_limit_per_source=None,
            partial_source_refresh=False,
            affected_group_table=None,
        )
        return unsharded, shards

    table = "sample.provider_directory_address_overlay"
    unsharded, shards = await render()
    for (low, high), query in zip(ranges, shards, strict=True):
        bounded = f"(SELECT * FROM {table} AS overlay_rows WHERE npi >= {low} AND npi < {high} OFFSET 0)"
        assert query.count(bounded) == 1
        assert query.replace(f" WHERE npi >= {low} AND npi < {high} OFFSET 0", "") == unsharded
        assert "overlay.last_seen_run_id = dataset.run_id" in query
        assert "dataset_resource.resource_id = overlay.resource_id OFFSET 0)" in query
        assert "overlay.member_record_ids IS NOT NULL AND EXISTS (" in query
        assert "dataset_resource.resource_id = ANY(ARRAY(" in query

    for filters in ({"source_ids": ["WHERE source.endpoint_id IS NOT NULL"]}, {"run_id": "selected"}):
        unsharded, shards = await render(**filters)
        assert all("AS overlay_rows WHERE" not in query for query in shards)
        assert shards == partial_projection.expand_overlay_shards(unsharded, ranges)

    preparation = native.candidate_preparation
    inputs = preparation.ProviderDirectoryAddressPreparationInput((), "candidate_overlay", 1)
    with monkeypatch.context() as patch:
        patch.setattr(preparation, "current", lambda: inputs)
        unsharded, shards = await render()
        assert "FROM sample.candidate_overlay AS overlay" in unsharded
        assert all("AS overlay_rows WHERE" not in query for query in shards)

    index_check.return_value = False
    unsharded, shards = await render()
    assert shards == [unsharded]


@pytest.mark.asyncio
async def test_optional_npi_ranges_keep_shards_on_issued_npis(monkeypatch):
    """A stray NPI above the issued range gets one tail shard instead of stretching every shard."""
    stretched = native._integer_ranges(1003000126, 9999999999, 4)
    monkeypatch.setattr(native, "_npi_table_ranges", AsyncMock(return_value=stretched))
    ranges = await source_sharding._optional_npi_ranges(native, "mrf", "overlay", 4, is_enabled=True)
    assert ranges == [*native._integer_ranges(1003000126, 1999999999, 3), (2000000000, 10000000000)]
    assert [low for low, _high in ranges[1:]] == [high for _low, high in ranges[:-1]]

    issued_only = native._integer_ranges(1003000126, 1992999031, 4)
    monkeypatch.setattr(native, "_npi_table_ranges", AsyncMock(return_value=issued_only))
    assert await source_sharding._optional_npi_ranges(native, "mrf", "overlay", 4, is_enabled=True) == issued_only


def test_scoped_full_overlay_source_sql_routes_each_dataset_to_single_table():
    """Scoped full overlay emits inline VALUES, lazy CASE dispatch, and per-shard distinct-NPI context."""
    preparation = native.candidate_preparation
    available_relation_map = {
        "npi": True,
        "npi_address": True,
        "provider_directory_source": True,
        "provider_directory_endpoint_dataset": True,
        "provider_directory_dataset_resource": True,
        "provider_directory_address_overlay": True,
        "provider_directory_address_overlay.member_record_ids": True,
    }
    empty_sql = preparation.scoped_full_overlay_source_sql(native, "mrf", available_relation_map, ())
    assert "WHERE FALSE" in empty_sql
    assert native._uses_provider_directory_overlay("mrf", [empty_sql]) is True

    single_scope = (
        preparation.ActiveOverlayScopeRow("src_a", "ds_1", "run-:foo", "mrf"),
        preparation.ActiveOverlayScopeRow("src_b", "ds_2", "run_2", "mrf"),
    )
    single_sql = preparation.scoped_full_overlay_source_sql(native, "mrf", available_relation_map, single_scope)
    assert "VALUES" in single_sql
    assert "('run-' || chr(58) || 'foo')::varchar" in single_sql
    assert "(CASE " not in single_sql
    assert 'FROM "mrf"."provider_directory_dataset_resource" AS dataset_resource' in single_sql
    assert "overlay.member_record_ids IS NOT NULL" in single_sql
    assert "shard_npis AS MATERIALIZED" in single_sql
    assert "shard_npi_context AS MATERIALIZED" in single_sql
    assert "JOIN shard_npi_context AS ctx" in single_sql
    assert "LEFT JOIN shard_npi_context AS ctx" not in single_sql
    assert "FROM mrf.provider_directory_address_overlay AS overlay" in single_sql
    assert native._uses_provider_directory_overlay("mrf", [single_sql]) is True
    assert single_sql.index("overlay.npi BETWEEN 1000000000 AND 9999999999") < single_sql.index(
        '"mrf"."provider_directory_dataset_resource"'
    )

    multi_scope = (
        preparation.ActiveOverlayScopeRow("src_a", "ds_1", "run_1", "mrf"),
        preparation.ActiveOverlayScopeRow("src_a2", "ds_1b", "run_1b", "mrf"),
        preparation.ActiveOverlayScopeRow("src_b", "ds_2", "run_2", "EditionB"),
        preparation.ActiveOverlayScopeRow("src_c", "ds_3", "run_3", "edition_c"),
        preparation.ActiveOverlayScopeRow("src_d", "ds_4", "run_4", "edition_c"),
    )
    multi_sql = preparation.scoped_full_overlay_source_sql(
        native, "mrf", available_relation_map, multi_scope, has_member_record_ids=False
    )
    assert "(CASE " in multi_sql
    assert (
        'WHEN scope.dataset_id = \'ds_2\' THEN EXISTS (SELECT 1 FROM "EditionB"."provider_directory_dataset_resource"'
        in multi_sql
    )
    assert (
        "WHEN scope.dataset_id IN ('ds_3', 'ds_4') THEN EXISTS (SELECT 1 FROM \"edition_c\".\"provider_directory_dataset_resource\""
        in multi_sql
    )
    assert 'ELSE EXISTS (SELECT 1 FROM "mrf"."provider_directory_dataset_resource"' in multi_sql
    assert "WHEN scope.dataset_id = 'ds_1b'" not in multi_sql
    assert "member_record_ids" not in multi_sql


def test_expand_overlay_ctid_shards_ignores_marker_inside_string_literal():
    """Literal marker text inside a quoted ID must never be mutated into a shard predicate."""
    marker = native.candidate_preparation.FULL_OVERLAY_CTID_MARKER
    sql_with_literal = f"VALUES ('{marker}')"
    assert partial_projection.expand_overlay_ctid_shards(sql_with_literal, [(0, 1), (1, None)]) == [sql_with_literal]


@pytest.mark.asyncio
async def test_scoped_full_overlay_uses_disjoint_ctid_shards_without_npi_index(monkeypatch):
    """Scoped full-refresh overlay splits by disjoint ctid block ranges with an open-ended tail shard."""
    preparation = native.candidate_preparation
    available_relation_map = {
        "npi": False,
        "npi_address": False,
        "provider_directory_source": True,
        "provider_directory_endpoint_dataset": True,
        "provider_directory_dataset_resource": True,
        "provider_directory_address_overlay": True,
        "provider_directory_address_overlay.member_record_ids": True,
    }
    scope = (preparation.ActiveOverlayScopeRow("src_a", "ds_1", "run_1", "edition_a"),)
    with preparation.bind_active_overlay_scope(scope):
        unsharded = native._provider_directory_partial_overlay_source_select("mrf", available_relation_map)
    assert preparation.FULL_OVERLAY_CTID_MARKER in unsharded

    index_check = AsyncMock(return_value=False)
    monkeypatch.setattr(partial_projection, "_has_npi_index", index_check)
    monkeypatch.setattr(
        native.preparation_admission,
        "read_first",
        AsyncMock(return_value=type("Row", (), {"_mapping": {"pages": 10}})()),
    )
    shards = await source_sharding.maybe_shard_source_selects(
        native,
        "mrf",
        [unsharded],
        available_relation_map,
        source_table_shards=3,
        test_limit_per_source=None,
        partial_source_refresh=False,
        affected_group_table=None,
    )
    index_check.assert_not_called()
    assert len(shards) == 3
    assert "AND overlay.ctid >= '(0,0)'::tid AND overlay.ctid < '(4,0)'::tid" in shards[0]
    assert "AND overlay.ctid >= '(4,0)'::tid AND overlay.ctid < '(7,0)'::tid" in shards[1]
    assert "AND overlay.ctid >= '(7,0)'::tid" in shards[2]
    assert "AND overlay.ctid <" not in shards[2]
    assert all(preparation.FULL_OVERLAY_CTID_MARKER not in shard for shard in shards)
    assert all("AS overlay_rows WHERE" not in shard for shard in shards)

    monkeypatch.setattr(
        native.preparation_admission,
        "read_first",
        AsyncMock(return_value=type("Row", (), {"_mapping": {"pages": 2}})()),
    )
    capped = await source_sharding._overlay_ctid_ranges(native, "mrf", "provider_directory_address_overlay", 8)
    assert capped == [(0, 1), (1, None)]

    monkeypatch.setattr(
        native.preparation_admission,
        "read_first",
        AsyncMock(return_value=type("Row", (), {"_mapping": {"pages": 0}})()),
    )
    empty = await source_sharding._overlay_ctid_ranges(native, "mrf", "provider_directory_address_overlay", 4)
    assert empty == []
