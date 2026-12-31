# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit, PostgreSQL parity, and EXPLAIN plan-regression tests for P0.1-P0.4 geo optimizations."""

from __future__ import annotations

import json
import os
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.address_score_filter import network_geo_score_filter_sql
from api.network_provider_only_npi import _build_po_branch_query
from api.network_provider_only_scope import (
    NetworkProviderOnlyScope,
    provider_only_evidence_probe_sql,
    spatial_eligible_po_npis_ctes_sql,
)
from api.npi_address_score_helpers import _projection_facility_ownership_guard_sql
from api.provider_geo_network_perf_sql import (
    COMBINED_NAME_PROBE_GATE_SQL,
    _extract_network_score_or_clause,
    _extract_site_ownership_guard,
    combined_name_probe_ctes_sql,
    combined_po_probed_evidence_prefilter,
    optimize_network_geo_scan,
    render_isolated_deferred_count_sql,
    render_isolated_network_count_sql,
    wrap_isolated_network_candidates,
)
from api.provider_geo_sql import (
    NearbySqlQuery,
    PoBboxPrefilter,
    _combined_eligible_geo_cte,
    _eligible_geo_cte_sql,
    _po_bbox_keys_cte,
    _try_combined_po_name_probe_batch,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
    build_nearby_page_edge_sql,
    nearby_effective_score_expr_sql,
    resolved_page_total,
)

_TEST_DSN = os.environ.get("NETWORK_REGISTRY_TEST_DSN") or os.environ.get("TEST_DATABASE_URL")


def _network_nearby(
    network_ids: tuple[int, ...] = (100, 200),
    *,
    extra_clause: str = "",
    geo_type_clause: str = "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
    use_office_identity: bool = False,
    ilike_clause: str = "",
    name_has_trigram: bool = True,
) -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause=extra_clause,
        ilike_clause=ilike_clause,
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause=geo_type_clause,
        search_table_sql='(SELECT * FROM ONLY "cand"."network_geo_search" WHERE canonical_network_ids && CAST(:_canonical_network_ids AS INTEGER[]))',
        search_has_network_scores=True,
        search_network_ids=network_ids,
        use_office_identity=use_office_identity,
        name_has_trigram=name_has_trigram,
    )


def _po_scope(
    *,
    office_ids: tuple[int, ...] = (100, 300),
    pure_po_ids: tuple[int, ...] = (200,),
    mixed_ids: tuple[int, ...] = (300,),
    is_factored: bool = True,
    with_custom: bool = True,
) -> NetworkProviderOnlyScope:
    return NetworkProviderOnlyScope(
        schema_name="cand_1",
        office_network_ids=office_ids,
        pure_po_network_ids=pure_po_ids,
        mixed_network_ids=mixed_ids,
        base_schema="mrf",
        base_table="entity_address_unified_retained_1",
        custom_schema="cand_1" if with_custom else None,
        custom_table="network_custom_address" if with_custom else None,
        is_factored_membership=is_factored,
        has_bbox_indexes=True,
        has_npi_score_index=True,
        has_npi_index=True,
        has_provider_c_set_index=True,
    )


def _walk_plan_nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = [node]
    for child in node.get("Plans") or ():
        nodes.extend(_walk_plan_nodes(child))
    return nodes


def test_extract_helpers_and_non_network_passthrough():
    """Verify non-network passthrough and clean fallback on unbalanced or mismatched clauses."""
    plain = NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="",
        geo_type_clause="",
    )
    plan = optimize_network_geo_scan(
        plain, from_sql="mrf.entity_address_unified AS a", where_sql="TRUE", default_score_expr=None
    )
    assert not plan.uses_lateral_scores and not plan.needs_candidate_isolation
    assert _extract_site_ownership_guard("a.type = 'site'")[1] is None
    assert _extract_site_ownership_guard("(COALESCE(a.type, '') <> 'site' OR NOT EXISTS (SELECT 1")[1] is None
    assert (
        _extract_site_ownership_guard("(COALESCE(a.type, '') <> 'site' OR NOT EXISTS (SELECT 'it''s ok'))")[1] is None
    )
    assert _extract_network_score_or_clause("(a.max_network_score >= 45 AND (bad_expr))")[0] is None
    assert (
        _extract_network_score_or_clause(
            "(a.max_network_score >= 45 AND (COALESCE(a.network_scores[public.idx(a.canonical_network_ids, 10)], -1) >= 40))"
        )[0]
        is None
    )
    assert _extract_network_score_or_clause("(a.max_network_score >= 45 AND (SELECT 1")[0] is None
    assert _extract_network_score_or_clause("(a.max_network_score >= 45 AND (a.x = 1) AND extra)")[0] is None
    assert (
        _extract_network_score_or_clause(
            "(a.max_network_score >= 45 AND (COALESCE(a.network_scores[public.idx(a.canonical_network_ids, 0)], -1) >= 45))"
        )[0]
        is None
    )


def test_optimize_network_geo_scan_single_and_multi():
    """Verify single-network scalar scoring vs 49-network lateral scoring and site guard isolation."""
    guard = _projection_facility_ownership_guard_sql("a", "mrf.entity_address_unified", is_site_only=True)
    one_filter = f"({network_geo_score_filter_sql('a', 45, [100])} AND {guard})"
    one_nearby = _network_nearby((100,), extra_clause=f"\n AND {one_filter}")
    one_plan = optimize_network_geo_scan(
        one_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {one_filter}",
        default_score_expr=nearby_effective_score_expr_sql(one_nearby, alias="a"),
        isolate_ownership=True,
    )
    assert not one_plan.uses_lateral_scores and one_plan.needs_candidate_isolation
    assert one_plan.site_ownership_guard_sql == guard and "a.confidence_score" in (one_plan.score_expr or "")

    forty_nine_ids = tuple(range(1000, 1049))
    f49 = f"({network_geo_score_filter_sql('a', 45, forty_nine_ids)} AND {guard})"
    n49 = _network_nearby(forty_nine_ids, extra_clause=f"\n AND {f49}")
    p49 = optimize_network_geo_scan(
        n49,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {f49}",
        default_score_expr=nearby_effective_score_expr_sql(n49, alias="a"),
        isolate_ownership=True,
    )
    assert p49.uses_lateral_scores and p49.needs_candidate_isolation
    assert "OPERATOR(public.&) ARRAY[" in p49.from_sql and "a.max_network_score >= 45" in p49.where_sql
    assert "_ns._ns_hits < 49" in p49.where_sql and "_ns._ns_max" in (p49.score_expr or "")
    assert "facility_anchor" not in p49.where_sql


def test_optimize_network_geo_scan_distinct_and_no_site():
    """Verify distinct filter vs order sets, order-only lateral, and structural site-guard omission."""
    guard = _projection_facility_ownership_guard_sql("a", "mrf.entity_address_unified", is_site_only=True)
    filter_ids = (1000, 1001, 1002, 1003, 9999)
    office_ids = (1000, 1001, 1002, 1003)
    diff_filter = f"({network_geo_score_filter_sql('a', 45, filter_ids)} AND {guard})"
    diff_nearby = _network_nearby(office_ids, extra_clause=f"\n AND {diff_filter}")
    diff_plan = optimize_network_geo_scan(
        diff_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {diff_filter}",
        default_score_expr=nearby_effective_score_expr_sql(diff_nearby, alias="a"),
        isolate_ownership=True,
    )
    assert diff_plan.uses_lateral_scores and "_ns_f_hits < 5" in diff_plan.where_sql
    assert "_ns_o_hits < 4" in (diff_plan.score_expr or "") and "FILTER (WHERE _in_o)" in diff_plan.from_sql

    disjoint_nearby = _network_nearby((700, 701))
    disjoint_plan = optimize_network_geo_scan(
        disjoint_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {network_geo_score_filter_sql('a', 45, [100, 101])}",
        default_score_expr=nearby_effective_score_expr_sql(disjoint_nearby, alias="a"),
    )
    assert "FILTER (WHERE _in_f)" in disjoint_plan.from_sql and "FILTER (WHERE _in_o)" in disjoint_plan.from_sql

    one_order_nearby = _network_nearby((100,))
    one_order_plan = optimize_network_geo_scan(
        one_order_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {network_geo_score_filter_sql('a', 45, [100, 200])}",
        default_score_expr=nearby_effective_score_expr_sql(one_order_nearby, alias="a"),
    )
    assert "_ns._ns_hits < 2" in one_order_plan.where_sql and "a.confidence_score" in (one_order_plan.score_expr or "")


def test_optimize_network_geo_scan_order_only_and_no_site():
    """Verify min_score=0 order-only lateral scoring and structural omission of site ownership guard."""
    guard = _projection_facility_ownership_guard_sql("a", "mrf.entity_address_unified", is_site_only=True)
    zero_filter = f"(TRUE AND {guard})"
    zero_nearby = _network_nearby((100, 200), extra_clause=f"\n AND {zero_filter}")
    zero_plan = optimize_network_geo_scan(
        zero_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {zero_filter}",
        default_score_expr=nearby_effective_score_expr_sql(zero_nearby, alias="a"),
        isolate_ownership=True,
    )
    assert zero_plan.uses_lateral_scores and zero_plan.needs_candidate_isolation
    assert "_ns._ns_hits < 2" in (zero_plan.score_expr or "")

    no_site_nearby = _network_nearby((100, 200), geo_type_clause="AND a.type IN ('primary', 'secondary')")
    no_site_plan = optimize_network_geo_scan(
        no_site_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {zero_filter}",
        default_score_expr=nearby_effective_score_expr_sql(no_site_nearby, alias="a"),
        isolate_ownership=True,
    )
    assert no_site_plan.site_ownership_guard_sql is None and not no_site_plan.needs_candidate_isolation


def test_wrap_isolated_network_candidates_variants():
    """Verify candidate CTE wrapping across office identity and calibrated score variants."""
    guard = _projection_facility_ownership_guard_sql("a", "mrf.entity_address_unified", is_site_only=True)
    score_filter = f"({network_geo_score_filter_sql('a', 45, [100, 200])} AND {guard})"
    office_nearby = _network_nearby((100, 200), extra_clause=f"\n AND {score_filter}", use_office_identity=True)
    plan = optimize_network_geo_scan(
        office_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {score_filter}",
        default_score_expr=nearby_effective_score_expr_sql(office_nearby, alias="a"),
        isolate_ownership=True,
    )
    ctes, npi_col, from_sql, where_sql, score_expr, cal_expr = wrap_isolated_network_candidates(
        preceding_ctes="",
        relation_name="native_eligible_geo",
        npi_column="a.npi",
        geography="a.geo",
        row_keys=("location_key",),
        use_office_identity=True,
        calibrated_score_expr="a.confidence_score",
        plan=plan,
    )
    assert "_native_eligible_geo_candidates AS MATERIALIZED (" in ctes
    assert "a.office_key" in ctes and "a.confidence_score" in ctes
    assert npi_col == "a.npi" and from_sql == "_native_eligible_geo_candidates AS a"
    assert where_sql == guard and score_expr == "a._geo_cand_score" and cal_expr == "a.confidence_score"

    _, _, _, _, _, cal_eq = wrap_isolated_network_candidates(
        preceding_ctes="",
        relation_name="r1",
        npi_column="a.npi",
        geography="a.geo",
        row_keys=("location_key",),
        use_office_identity=False,
        calibrated_score_expr=plan.score_expr,
        plan=plan,
    )
    assert cal_eq == "a._geo_cand_score"
    ctes_cust, _, _, _, _, cal_cust = wrap_isolated_network_candidates(
        preceding_ctes="",
        relation_name="r2",
        npi_column="a.npi",
        geography="a.geo",
        row_keys=("location_key",),
        use_office_identity=False,
        calibrated_score_expr="a.custom_score",
        plan=plan,
    )
    assert "a.custom_score AS _geo_cand_cal_score" in ctes_cust and cal_cust == "a._geo_cand_cal_score"


def test_isolated_count_and_geo_builders_wiring():
    """Verify eligible, count, page, and page_edge builders wire P0.1 lateral and P0.2 isolation."""
    guard = _projection_facility_ownership_guard_sql("a", "mrf.entity_address_unified", is_site_only=True)
    score_filter = f"({network_geo_score_filter_sql('a', 45, [100, 200])} AND {guard})"
    office_nearby = _network_nearby((100, 200), extra_clause=f"\n AND {score_filter}", use_office_identity=True)
    plan = optimize_network_geo_scan(
        office_nearby,
        from_sql="net AS a",
        where_sql=f"ST_DWithin(a.geo, :c, 1000) AND {score_filter}",
        default_score_expr=nearby_effective_score_expr_sql(office_nearby, alias="a"),
        isolate_ownership=True,
    )
    count_sql = render_isolated_network_count_sql(
        plan=plan, total_expr="COUNT(*)", use_office_identity=True, id_col="office_key", shares_col="shares_office"
    )
    assert "_count_candidates AS MATERIALIZED (" in count_sql and "a.shares_office" in count_sql and guard in count_sql
    def_count_sql = render_isolated_deferred_count_sql(
        plan=plan, id_col="address_key", plan_check="", provider_check="TRUE", primary_check=""
    )
    assert "_count_candidates AS MATERIALIZED (" in def_count_sql and "nearby_npis AS MATERIALIZED (" in def_count_sql

    elig = _eligible_geo_cte_sql(
        office_nearby,
        npi_column="a.npi",
        geo_source="net AS a",
        filters=f"\n AND {score_filter}",
        radius=":radius * 1609.34",
        preceding_ctes="",
    )
    assert "_native_eligible_geo_candidates AS MATERIALIZED (" in elig and "OPERATOR(public.&)" in elig
    edge_sql = build_nearby_page_edge_sql(office_nearby, include_cursor=False)
    assert "OPERATOR(public.&)" in edge_sql and "_candidates" not in edge_sql
    page_sql = build_native_nearby_sql(office_nearby, use_search_page=True)
    assert "OPERATOR(public.&)" in page_sql and "_candidates" not in page_sql
    full_count_sql = build_native_nearby_count_sql(office_nearby)
    assert "_count_candidates AS MATERIALIZED (" in full_count_sql and "OPERATOR(public.&)" in full_count_sql


def test_combined_po_name_probe_builders():
    """Verify P0.3 probed evidence prefilter selection and shared name-probe CTE generation."""
    po_scope = _po_scope()
    po_branch = NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="\n AND a.confidence_score >= 85",
        ilike_clause=" AND d.name ILIKE :q",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        po_spatial_scope=po_scope,
        name_has_trigram=True,
    )
    probed = combined_po_probed_evidence_prefilter(po_branch)
    assert probed is not None and "unnest(CAST(:_probe_matched_npis AS bigint[]))" in probed.evidence_npis_sql
    assert "confidence_score >= 45" in probed.npi_lookup_predicate_sql

    plain_po = replace(po_branch, extra_clause="", po_spatial_scope=replace(po_scope, has_npi_score_index=False))
    probed_plain = combined_po_probed_evidence_prefilter(plain_po)
    assert probed_plain is not None and probed_plain.npi_lookup_predicate_sql == "a.npi = _pk.npi"

    assert combined_po_probed_evidence_prefilter(replace(po_branch, search_table_sql="proj")) is None
    assert combined_po_probed_evidence_prefilter(replace(po_branch, po_spatial_scope=None)) is None
    no_idx_scope = replace(po_scope, has_npi_score_index=False, has_npi_index=False)
    assert combined_po_probed_evidence_prefilter(replace(po_branch, po_spatial_scope=no_idx_scope)) is None

    probe_ctes = combined_name_probe_ctes_sql(" AND d.name ILIKE :q")
    assert "_combined_name_probe AS MATERIALIZED (" in probe_ctes and "LIMIT 5001" in probe_ctes


def test_po_bbox_hits_and_spatial_reuse_builders():
    """Verify P0.4 single-scan _po_bbox_hits, pure-PO exclusion, COLLATE C, and redundant probe removal."""
    po_scope = _po_scope()
    bbox_pref = PoBboxPrefilter(
        physical_base_sql='ONLY "mrf"."entity_address_unified_retained_1"',
        evidence_probe_sql="EXISTS (SELECT 1)",
        confidence_predicate_sql="b.confidence_score >= 45",
        evidence_relation_sql='ONLY "cand_1"."network_provider_only_evidence"',
        network_ids_expr_sql="CAST(:_po_pure_network_ids AS integer[]) || CAST(:_po_mixed_network_ids AS integer[])",
    )
    hits_sql = _po_bbox_keys_cte(bbox_pref, use_combined_name_probe=True)
    assert "_po_bbox_scan AS MATERIALIZED (" in hits_sql
    assert "_po_bbox_ev AS MATERIALIZED (" in hits_sql
    assert "WHEN _po.provider_id ~ '^[0-9]{10}$' THEN _po.provider_id::bigint" in hits_sql
    assert "END AS npi" in hits_sql
    assert "_po.provider_id ~ '^[0-9]{10}$'" in hits_sql
    assert "_po_bbox_hits AS MATERIALIZED (" in hits_sql
    assert "JOIN _po_bbox_ev AS _pe ON _pe.npi = b.npi" in hits_sql
    assert "lpad(" not in hits_sql
    assert "SELECT DISTINCT npi, address_key FROM _po_bbox_hits" in hits_sql
    assert COMBINED_NAME_PROBE_GATE_SQL in hits_sql

    probe_only_sql = _po_bbox_keys_cte(
        PoBboxPrefilter(
            physical_base_sql='ONLY "mrf"."entity_address_unified_retained_1"',
            evidence_probe_sql="EXISTS (SELECT 1)",
            confidence_predicate_sql="b.confidence_score >= 45",
        )
    )
    assert "_po_bbox_scan AS MATERIALIZED (" in probe_only_sql
    assert "FROM _po_bbox_scan AS b" in probe_only_sql
    assert "WHERE EXISTS (SELECT 1)" in probe_only_sql

    spatial_sql = spatial_eligible_po_npis_ctes_sql(
        po_scope, spatial_cte_name="native_eligible_geo", hits_cte_name="_po_bbox_hits"
    )
    assert "_po_spatial_pure_npis AS MATERIALIZED (" in spatial_sql
    assert "NOT IN (SELECT npi FROM _po_spatial_pure_npis)" in spatial_sql
    assert "JOIN _po_bbox_hits _h ON _h.npi = _sn.npi" in spatial_sql
    assert "network_provider_only_evidence" not in spatial_sql
    assert 'COLLATE "C" = \'npi\' COLLATE "C"' in spatial_sql
    assert "_po_spatial_used_sets AS MATERIALIZED (" in spatial_sql
    assert "_po_spatial_matched_sets AS MATERIALIZED (" in spatial_sql
    assert "_po_spatial_mixed_sets" not in spatial_sql

    flat_sql = spatial_eligible_po_npis_ctes_sql(
        _po_scope(is_factored=False), spatial_cte_name="native_eligible_geo", hits_cte_name="_po_bbox_hits"
    )
    assert "JOIN _po_bbox_hits _h ON _h.npi = _sn.npi" in flat_sql and "network_provider_only_evidence" not in flat_sql


def test_po_branch_query_strips_redundant_evidence_probe():
    """Verify bbox prefilter removes the redundant PO evidence probe from branch extra_clause."""
    po_scope = _po_scope()
    ctx = SimpleNamespace(
        po_scope=po_scope,
        provider_search=None,
        unified_cols={
            "lat",
            "long",
            "npi",
            "address_key",
            "address_precision",
            "type",
            "confidence_score",
            "global_logit",
        },
        score_and_geo=(45, True, 32.7767, -96.797, 10.0),
        query_flags=(False, False, False, True),
        taxonomy_conditions="",
        ilike_clause="",
        base_extra_filters=[],
    )
    probe_clause = provider_only_evidence_probe_sql(po_scope, npi_expr="a.npi")
    built_po = _build_po_branch_query(
        ctx,
        "mrf.entity_address_unified",
        f"\n          AND a.confidence_score >= 45\n          AND {probe_clause}",
        None,
        build_nearby_query=lambda tax, extra, ilike, **_kw: NearbySqlQuery(
            tax,
            extra,
            ilike,
            False,
            False,
            "mrf.entity_address_unified",
            "AND COALESCE(a.address_precision, '') <> 'city_zip'",
            "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        ),
        exact_geo_precision=lambda _t: "AND COALESCE(a.address_precision, '') <> 'city_zip'",
    )
    assert built_po.po_bbox_prefilter is not None
    assert built_po.po_bbox_prefilter.evidence_relation_sql == po_scope.evidence_relation_sql
    assert probe_clause not in built_po.extra_clause


@pytest.mark.asyncio
async def test_try_combined_po_name_probe_batch_and_resolved_page_total():
    """Verify P0.3 name-probe batch short-circuit, bounded execution, over-cap fallback, and empty total."""
    assert resolved_page_total(None, [], has_cursor=False) == 0
    assert resolved_page_total(None, [], has_cursor=True) is None
    assert resolved_page_total(None, None, has_cursor=False) is None
    assert resolved_page_total(42, [], has_cursor=True) == 42

    po_scope = _po_scope()
    ilike = " AND d.provider_last_name_legal_name ILIKE :q_pat"
    po_branch = NearbySqlQuery(
        "",
        "\n AND a.confidence_score >= 45",
        ilike,
        False,
        False,
        "mrf.entity_address_unified",
        "AND COALESCE(a.address_precision, '') <> 'city_zip'",
        "AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        po_spatial_scope=po_scope,
        name_has_trigram=True,
    )
    combined = replace(_network_nearby((100, 300), ilike_clause=ilike), combined_po_branch=po_branch)

    zero_conn = SimpleNamespace(all=AsyncMock(return_value=[]))
    assert await _try_combined_po_name_probe_batch(zero_conn, combined, "", {"q_pat": "%ZZ%"}, {}, {}) == []
    assert zero_conn.all.await_count == 1

    executed_queries: list[str] = []

    async def _bounded_all(stmt, **kwargs):
        sql = str(stmt)
        executed_queries.append(sql)
        if "LIMIT :_name_probe_limit" in sql:
            return [(1000000002,)]
        assert kwargs["_probe_matched_npis"] == [1000000002]
        return ["row-ok"]

    bounded_conn = SimpleNamespace(all=_bounded_all)
    probe_reply = await _try_combined_po_name_probe_batch(bounded_conn, combined, "", {"q_pat": "%BRAVO%"}, {}, {})
    assert probe_reply == ["row-ok"] and len(executed_queries) == 2
    assert "a.npi = ANY(CAST(:_probe_matched_npis AS bigint[]))" in executed_queries[1]
    assert "unnest(CAST(:_probe_matched_npis AS bigint[]))" in executed_queries[1]

    over_conn = SimpleNamespace(all=AsyncMock(return_value=[(i,) for i in range(5001)]))
    assert await _try_combined_po_name_probe_batch(over_conn, combined, "", {"q_pat": "%A%"}, {}, {}) is None


def _p01_parity_seed_rows() -> list[tuple[Any, ...]]:
    return [
        (1, [100], [80], 50, 80),
        (2, [100, 200], [30, 85], 40, 85),
        (3, [100, 200, 300], [44, 45, 46], 20, 46),
        (4, [100, 200], [-4, -2], 10, 0),
        (5, [100], [-4], 10, 0),
        (6, [999], [95], 70, 95),
        (7, [100, 200], None, 65, 65),
        (8, [100, 200], [], 65, 65),
        (9, [100, 200, 300], [75], 55, 75),
        (10, None, [88], 55, 88),
        (11, list(range(1000, 1050)), [10 + (i % 90) for i in range(50)], 50, 99),
        (12, [1048], [91], 50, 91),
        (13, [100, 100, 200], [40, 88, 25], 30, 88),
    ]


def _p01_parity_cases() -> list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...]]]:
    return [
        ((100,), (100,), (0, 45, 85)),
        ((100, 200), (100, 200), (0, 20, 44, 45, 46, 85, 100)),
        ((100, 200, 300), (100, 200), (0, 44, 45, 46)),
        ((100, 200), (200, 300), (0, 45)),
        ((100, 200), (100,), (0, 45)),
        (tuple(range(1000, 1049)), tuple(range(1000, 1049)), (0, 45, 90)),
    ]


@pytest.mark.asyncio
@pytest.mark.skipif(not _TEST_DSN, reason="requires NETWORK_REGISTRY_TEST_DSN or TEST_DATABASE_URL")
async def test_p01_lateral_network_scoring_exact_postgres_parity():
    """Prove exact EXCEPT ALL parity between legacy OR/GREATEST and P0.1 lateral scoring on PostgreSQL."""
    assert _TEST_DSN is not None
    conn = await asyncpg.connect(_TEST_DSN)
    try:
        async with conn.transaction():
            await conn.execute("CREATE EXTENSION IF NOT EXISTS intarray WITH SCHEMA public")
            await conn.execute(
                """
                CREATE TEMP TABLE _p01_rows (
                    id integer PRIMARY KEY,
                    canonical_network_ids integer[],
                    network_scores smallint[],
                    confidence_score smallint,
                    max_network_score smallint
                )
                """
            )
            await conn.executemany("INSERT INTO _p01_rows VALUES ($1, $2, $3, $4, $5)", _p01_parity_seed_rows())
            await conn.execute(
                "INSERT INTO _p01_rows VALUES (14, ARRAY[100]::integer[], '[0:1]={99,50}'::smallint[], 30, 99)"
            )
            for f_ids, o_ids, floors in _p01_parity_cases():
                for floor in floors:
                    legacy_filter = network_geo_score_filter_sql("a", floor, f_ids, has_network_scores=True)
                    nearby = _network_nearby(o_ids)
                    legacy_order = nearby_effective_score_expr_sql(nearby, alias="a")
                    assert legacy_order is not None
                    plan = optimize_network_geo_scan(
                        nearby, from_sql="_p01_rows AS a", where_sql=legacy_filter, default_score_expr=legacy_order
                    )
                    legacy_sql = (
                        f"SELECT a.id, ({legacy_order})::integer AS sc FROM _p01_rows AS a WHERE {legacy_filter}"
                    )
                    new_sql = (
                        f"SELECT a.id, ({plan.score_expr})::integer AS sc FROM {plan.from_sql} WHERE {plan.where_sql}"
                    )
                    diff_a = await conn.fetch(f"({legacy_sql}) EXCEPT ALL ({new_sql})")
                    diff_b = await conn.fetch(f"({new_sql}) EXCEPT ALL ({legacy_sql})")
                    assert diff_a == [] and diff_b == []
    finally:
        await conn.close()


async def _seed_combined_po_explain_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    await conn.execute("CREATE EXTENSION IF NOT EXISTS intarray WITH SCHEMA public")
    await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    await conn.execute(
        f"""
        CREATE TABLE "{schema}".npi (
            npi bigint PRIMARY KEY, entity_type_code smallint, provider_last_name_legal_name text
        );
        CREATE TABLE "{schema}".entity_address_unified (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, entity_type text, row_origin text,
            address_key uuid, type varchar(16), address_precision varchar(16), lat numeric, long numeric,
            confidence_score smallint, taxonomy_array integer[]
        );
        CREATE TABLE "{schema}".network_geo_search (
            location_key text PRIMARY KEY, npi bigint, address_key uuid, type varchar(16), address_precision varchar(16),
            lat numeric, long numeric, confidence_score smallint, max_network_score smallint,
            canonical_network_ids integer[], network_scores smallint[], entity_type_code smallint,
            npi_exists boolean, zip5_valid boolean, geo geography(Point, 4326)
        );
        CREATE TABLE "{schema}".network_provider_only_evidence (
            network_id integer NOT NULL, provider_system text NOT NULL, provider_id text NOT NULL, evidence_id text NOT NULL,
            PRIMARY KEY (network_id, provider_system, provider_id, evidence_id)
        );
        CREATE TABLE "{schema}".network_office_membership (
            provider_system text NOT NULL, provider_id text NOT NULL, location_id text NOT NULL, network_set_id integer NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id, network_set_id)
        );
        CREATE INDEX network_office_membership_provider_c_set_idx
            ON "{schema}".network_office_membership (provider_system COLLATE "C", provider_id COLLATE "C", network_set_id);
        CREATE TABLE "{schema}".network_set_dict (network_set_id integer PRIMARY KEY, network_ids integer[] NOT NULL);
        INSERT INTO "{schema}".npi VALUES
            (1000000001, 1, 'ALPHA'), (1000000002, 1, 'BRAVO'), (1000000003, 1, 'CHARLIE'), (1000000004, 1, 'DELTA');
        INSERT INTO "{schema}".entity_address_unified VALUES
            ('loc-1', 1000000001, NULL, 'npi', 'base', '00000000-0000-0000-0000-000000000001', 'primary', 'street', 41.88, -87.62, 85, ARRAY[1]),
            ('loc-1-fac', 1000000001, NULL, 'facility_anchor', 'base', '00000000-0000-0000-0000-000000000001', 'site', 'street', 41.88, -87.62, 99, ARRAY[1]),
            ('loc-2', 1000000002, NULL, 'npi', 'base', '00000000-0000-0000-0000-000000000002', 'primary', 'street', 41.881, -87.621, 80, ARRAY[1]),
            ('loc-3', 1000000003, NULL, 'npi', 'base', '00000000-0000-0000-0000-000000000003', 'primary', 'street', 41.882, -87.622, 80, ARRAY[1]),
            ('loc-4', 1000000004, NULL, 'npi', 'base', '00000000-0000-0000-0000-000000000004', 'primary', 'street', 41.883, -87.623, 80, ARRAY[1]);
        INSERT INTO "{schema}".network_geo_search VALUES
            ('loc-1', 1000000001, '00000000-0000-0000-0000-000000000001', 'primary', 'street', 41.88, -87.62, 85, 85, ARRAY[100, 300], ARRAY[85, 80]::smallint[], 1, true, true, Geography(ST_MakePoint(-87.62, 41.88))),
            ('loc-1-fac', 1000000001, '00000000-0000-0000-0000-000000000001', 'site', 'street', 41.88, -87.62, 99, 99, ARRAY[100, 300], ARRAY[99, 99]::smallint[], 1, true, true, Geography(ST_MakePoint(-87.62, 41.88)));
        INSERT INTO "{schema}".network_provider_only_evidence VALUES
            (300, 'npi', '1000000002', 'ev-2a'), (300, 'npi', '1000000002', 'ev-2b'),
            (300, 'npi', '1000000003', 'ev-3'), (200, 'npi', '1000000004', 'ev-4'), (300, 'npi', '1000000004', 'ev-4m');
        INSERT INTO "{schema}".network_set_dict VALUES (1, ARRAY[300]), (2, ARRAY[999]);
        INSERT INTO "{schema}".network_office_membership VALUES ('npi', '1000000003', 'off-3', 1), ('npi', '1000000004', 'off-4', 1);
        """
    )


def _build_combined_po_explain_query(schema: str, ilike_clause: str) -> NearbySqlQuery:
    guard = _projection_facility_ownership_guard_sql("a", f'"{schema}".entity_address_unified', is_site_only=True)
    score_filter = f"({network_geo_score_filter_sql('a', 45, [100, 200, 300])} AND {guard})"
    po_scope = NetworkProviderOnlyScope(
        schema_name=schema,
        office_network_ids=(100, 300),
        pure_po_network_ids=(200,),
        mixed_network_ids=(300,),
        base_schema=schema,
        base_table="entity_address_unified",
        is_factored_membership=True,
        has_bbox_indexes=True,
        has_provider_c_set_index=True,
    )
    bbox_pref = PoBboxPrefilter(
        physical_base_sql=f'ONLY "{schema}"."entity_address_unified"',
        evidence_probe_sql="TRUE",
        confidence_predicate_sql="b.confidence_score >= 45",
        evidence_relation_sql=po_scope.evidence_relation_sql,
        network_ids_expr_sql="CAST(:_po_pure_network_ids AS integer[]) || CAST(:_po_mixed_network_ids AS integer[])",
    )
    po_branch = NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="\n          AND a.confidence_score >= 45",
        ilike_clause=ilike_clause,
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql=f'"{schema}".entity_address_unified',
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        po_spatial_scope=po_scope,
        po_bbox_prefilter=bbox_pref,
        name_has_trigram=True,
    )
    return NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause=f"\n          AND {score_filter}",
        ilike_clause=ilike_clause,
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql=f'"{schema}".entity_address_unified',
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql=f'(SELECT * FROM ONLY "{schema}"."network_geo_search" WHERE canonical_network_ids && CAST(:_po_office_network_ids AS INTEGER[]))',
        search_has_network_scores=True,
        search_network_ids=(100, 300),
        search_has_npi_exists=True,
        search_has_zip5_valid=True,
        combined_po_branch=po_branch,
        name_has_trigram=True,
    )


async def _fetch_explain_nodes(session: Any, sql_stmt: str, param_map: dict[str, Any]) -> list[dict[str, Any]]:
    raw_plan = (await session.execute(text(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql_stmt}"), param_map)).scalar_one()
    plan_doc = json.loads(raw_plan) if isinstance(raw_plan, str) else raw_plan
    return _walk_plan_nodes(plan_doc[0]["Plan"])


async def _assert_unfiltered_combined_po_explain(session: Any, schema: str, query_param_map: dict[str, Any]) -> None:
    unfiltered_cte = _combined_eligible_geo_cte(_build_combined_po_explain_query(schema, ""), spatial_first=True)
    unfiltered_sql = (
        f"WITH {unfiltered_cte} SELECT npi_code, _geo_address_location_key, _geo_arm "
        "FROM native_eligible_geo ORDER BY npi_code"
    ).replace("mrf.npi", f'"{schema}".npi')
    matched_records = (await session.execute(text(unfiltered_sql), query_param_map)).all()
    assert [(rec[0], rec[1], rec[2]) for rec in matched_records] == [
        (1000000001, "loc-1", 0),
        (1000000002, "loc-2", 1),
        (1000000004, "loc-4", 1),
    ]
    plan_nodes = await _fetch_explain_nodes(session, unfiltered_sql, query_param_map)
    ev_scans = [node for node in plan_nodes if node.get("Relation Name") == "network_provider_only_evidence"]
    assert len(ev_scans) == 1
    cand_ctes = [node for node in plan_nodes if node.get("Subplan Name") == "CTE _native_eligible_geo_candidates"]
    assert len(cand_ctes) == 1
    cand_subplans = [
        node for node in _walk_plan_nodes(cand_ctes[0]) if str(node.get("Subplan Name") or "").startswith("SubPlan")
    ]
    assert cand_subplans == []


async def _assert_empty_name_zero_loops(session: Any, schema: str, query_param_map: dict[str, Any]) -> None:
    empty_ilike = " AND d.provider_last_name_legal_name ILIKE :q_pat"
    empty_count_sql = build_native_nearby_count_sql(_build_combined_po_explain_query(schema, empty_ilike)).replace(
        "mrf.npi", f'"{schema}".npi'
    )
    empty_param_map = {**query_param_map, "q_pat": "%ZZQXVWK%"}
    assert (await session.execute(text(empty_count_sql), empty_param_map)).scalar_one() == 0
    empty_nodes = await _fetch_explain_nodes(session, empty_count_sql, empty_param_map)
    for relation in (
        "network_geo_search",
        "entity_address_unified",
        "network_provider_only_evidence",
        "network_office_membership",
    ):
        rel_loops = sum(
            int(node.get("Actual Loops") or 0) for node in empty_nodes if node.get("Relation Name") == relation
        )
        assert rel_loops == 0
    assert (await session.execute(text(empty_count_sql), {**query_param_map, "q_pat": "%BRAVO%"})).scalar_one() == 1


@pytest.mark.asyncio
@pytest.mark.skipif(not _TEST_DSN, reason="requires NETWORK_REGISTRY_TEST_DSN or TEST_DATABASE_URL")
async def test_combined_po_explain_and_empty_name_zero_loops():
    """Verify P0.2 subplan-free candidates, P0.3 zero-loop empty name short-circuit, and P0.4 single evidence scan."""
    assert _TEST_DSN is not None
    schema = "test_p02_p04_geo_perf"
    query_param_map: dict[str, Any] = {
        "in_lat": 41.88,
        "in_long": -87.62,
        "radius": 10.0,
        "_po_office_network_ids": [100, 300],
        "_po_pure_network_ids": [200],
        "_po_mixed_network_ids": [300],
        "_po_bbox_min_lat": 41.7,
        "_po_bbox_max_lat": 42.0,
        "_po_bbox_min_long": -87.8,
        "_po_bbox_max_long": -87.4,
    }
    conn = await asyncpg.connect(_TEST_DSN)
    try:
        await _seed_combined_po_explain_schema(conn, schema)
        engine = create_async_engine(_TEST_DSN.replace("postgresql://", "postgresql+asyncpg://", 1))
        try:
            async with async_sessionmaker(engine)() as session:
                await _assert_unfiltered_combined_po_explain(session, schema, query_param_map)
                await _assert_empty_name_zero_loops(session, schema, query_param_map)
        finally:
            await engine.dispose()
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
