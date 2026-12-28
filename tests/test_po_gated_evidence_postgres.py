# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and arm-pruning checks for the gated evidence-first provider-only geo branch."""

from __future__ import annotations

import os
from dataclasses import replace
from typing import Any

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.network_provider_only_scope import (
    NetworkProviderOnlyScope,
    provider_only_evidence_npi_rows_sql,
    provider_only_evidence_npis_sql,
    pure_provider_only_npi_probe_sql,
)
from api.provider_geo_sql import (
    NearbySqlQuery,
    PoEvidencePrefilter,
    _combined_po_geo_body,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
)
from tests.test_provider_geo_network_perf_sql import (
    _fetch_explain_nodes,
    _seed_combined_po_explain_schema,
    _walk_plan_nodes,
)

_TEST_DSN = os.environ.get("NETWORK_REGISTRY_TEST_DSN") or os.environ.get("TEST_DATABASE_URL")
_SCHEMA = "test_po_gated_evidence_geo"
_PARAMS: dict[str, Any] = {
    "in_lat": 41.88,
    "in_long": -87.62,
    "radius": 50.0,
    "_po_pure_network_ids": [200],
    "_po_mixed_network_ids": [300],
    "_resolved_taxonomy_codes": ["208D00000X"],
    "_resolved_taxonomy_int_codes": [1],
}


def _po_scope() -> NetworkProviderOnlyScope:
    return NetworkProviderOnlyScope(
        schema_name=_SCHEMA,
        office_network_ids=(100, 300),
        pure_po_network_ids=(200,),
        mixed_network_ids=(300,),
        base_schema=_SCHEMA,
        base_table="entity_address_unified",
        is_factored_membership=True,
        has_provider_c_set_index=True,
    )


def _po_branch(prefilter: PoEvidencePrefilter | None) -> NearbySqlQuery:
    return NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause="\n          AND d.entity_type_code = 1\n          AND (a.confidence_score IS NULL OR a.confidence_score >= 45)",
        ilike_clause="",
        use_taxonomy_filter=True,
        primary_only=True,
        address_table_sql=f'"{_SCHEMA}".entity_address_unified',
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        po_spatial_scope=_po_scope(),
        po_evidence_prefilter=prefilter,
        use_resolved_taxonomy_arrays=True,
    )


def _gated_prefilter(*, narrowed_cap: int, raw_cap: int) -> PoEvidencePrefilter:
    scope = _po_scope()
    return PoEvidencePrefilter(
        evidence_npis_sql=provider_only_evidence_npis_sql(scope),
        npi_lookup_predicate_sql="a.npi = _pk.npi",
        narrowed_cap=narrowed_cap,
        raw_rows_sql=provider_only_evidence_npi_rows_sql(scope),
        raw_cap=raw_cap,
    )


def _po_sql(branch: NearbySqlQuery) -> str:
    body = _combined_po_geo_body(branch, ("location_key",), "_geo_address_location_key")
    return (
        f"WITH _po_eligible_geo AS MATERIALIZED ({body}) "
        "SELECT npi_code, _geo_address_location_key, cursor_distance_meters FROM _po_eligible_geo "
        "ORDER BY cursor_distance_meters, npi_code, _geo_address_location_key"
    ).replace("mrf.npi", f'"{_SCHEMA}".npi')


def _cte_loops(plan_nodes: list[dict[str, Any]], cte_name: str, relation: str) -> int:
    ctes = [node for node in plan_nodes if node.get("Subplan Name") == f"CTE {cte_name}"]
    assert len(ctes) == 1, f"expected one CTE {cte_name}"
    return sum(
        int(node.get("Actual Loops") or 0)
        for node in _walk_plan_nodes(ctes[0])
        if node.get("Relation Name") == relation
    )


async def _seed(conn: asyncpg.Connection) -> None:
    await _seed_combined_po_explain_schema(conn, _SCHEMA)
    await conn.execute(
        f"""
        CREATE TABLE "{_SCHEMA}".npi_taxonomy (
            npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text
        );
        INSERT INTO "{_SCHEMA}".npi_taxonomy VALUES
            (1000000001, '208D00000X', 'Y'), (1000000002, '208D00000X', 'Y'),
            (1000000003, '208D00000X', 'Y'), (1000000004, '208D00000X', 'Y');
        """
    )


async def _assert_gated_arm(session: Any, arm: str, caps: tuple[int, int], native_rows: list[Any]) -> None:
    narrowed_cap, raw_cap = caps
    gated_sql = _po_sql(_po_branch(_gated_prefilter(narrowed_cap=narrowed_cap, raw_cap=raw_cap)))
    assert (await session.execute(text(gated_sql), _PARAMS)).all() == native_rows, arm
    plan_nodes = await _fetch_explain_nodes(session, gated_sql, _PARAMS)
    evidence_loops = _cte_loops(plan_nodes, "_po_ev_eligible_geo", "entity_address_unified")
    spatial_loops = _cte_loops(plan_nodes, "_po_sp_eligible_geo", "entity_address_unified")
    is_evidence_arm = arm == "evidence"
    assert (evidence_loops > 0) is is_evidence_arm and (spatial_loops > 0) is not is_evidence_arm, (
        arm,
        evidence_loops,
        spatial_loops,
    )
    if arm == "raw-overflow":
        assert _cte_loops(plan_nodes, "_po_ev_candidates", "npi_taxonomy") == 0, "raw overflow still narrowed"


@pytest.mark.asyncio
@pytest.mark.skipif(not _TEST_DSN, reason="requires NETWORK_REGISTRY_TEST_DSN or TEST_DATABASE_URL")
async def test_gated_po_evidence_arms_match_spatial_and_prune_unused_arm():
    """Evidence arm, narrowed overflow, and raw overflow return the spatial rows; the unchosen arm does no scans."""
    assert _TEST_DSN is not None
    conn = await asyncpg.connect(_TEST_DSN)
    engine = create_async_engine(_TEST_DSN.replace("postgresql://", "postgresql+asyncpg://", 1))
    try:
        await _seed(conn)
        async with async_sessionmaker(engine)() as session:
            native_rows = (await session.execute(text(_po_sql(_po_branch(None))), _PARAMS)).all()
            assert [(rec[0], rec[1]) for rec in native_rows] == [(1000000002, "loc-2"), (1000000004, "loc-4")]
            for arm, caps in (("evidence", (10, 100)), ("narrowed-overflow", (0, 100)), ("raw-overflow", (10, 1))):
                await _assert_gated_arm(session, arm, caps, native_rows)
    finally:
        await engine.dispose()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA}" CASCADE')
        await conn.close()


def test_gated_po_sql_skips_raw_cap_when_ungated():
    """Ungated evidence prefilters keep the original evidence CTE without raw/narrowed caps."""
    scope = _po_scope()
    ungated = replace(
        _gated_prefilter(narrowed_cap=10, raw_cap=100), narrowed_cap=None, raw_cap=None, raw_rows_sql=None
    )
    assert scope.evidence_relation_sql in ungated.evidence_npis_sql
    sql = _po_sql(_po_branch(ungated))
    assert "_po_ev_raw" not in sql and "_po_ev_candidates_count" not in sql and "_po_sp_eligible_geo" not in sql


def _pure_po_scope() -> NetworkProviderOnlyScope:
    return NetworkProviderOnlyScope(
        schema_name=_SCHEMA,
        office_network_ids=(),
        pure_po_network_ids=(200,),
        mixed_network_ids=(),
        base_schema=_SCHEMA,
        base_table="entity_address_unified",
        is_factored_membership=True,
        has_provider_c_set_index=True,
    )


def _pure_po_query(prefilter: PoEvidencePrefilter | None) -> NearbySqlQuery:
    probe = pure_provider_only_npi_probe_sql(_pure_po_scope(), npi_expr="a.npi")
    extra_probe = "" if prefilter is not None else f"\n          AND {probe}"
    return NearbySqlQuery(
        taxonomy_conditions="",
        extra_clause=(
            f"\n          AND d.entity_type_code = 1"
            f"\n          AND (a.confidence_score IS NULL OR a.confidence_score >= 45){extra_probe}"
        ),
        ilike_clause="",
        use_taxonomy_filter=True,
        primary_only=True,
        address_table_sql=f'"{_SCHEMA}".entity_address_unified',
        geo_precision_clause="AND COALESCE(a.address_precision, '') <> 'city_zip'",
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        po_evidence_prefilter=prefilter,
        use_resolved_taxonomy_arrays=True,
        include_total=True,
    )


def _pure_gated_prefilter(*, narrowed_cap: int, raw_cap: int) -> PoEvidencePrefilter:
    scope = _pure_po_scope()
    probe = pure_provider_only_npi_probe_sql(scope, npi_expr="a.npi")
    return PoEvidencePrefilter(
        evidence_npis_sql=provider_only_evidence_npis_sql(scope),
        npi_lookup_predicate_sql="a.npi = _pk.npi",
        npi_filter_sql="\n       AND d.entity_type_code = 1",
        narrowed_cap=narrowed_cap,
        raw_rows_sql=provider_only_evidence_npi_rows_sql(scope),
        raw_cap=raw_cap,
        spatial_fallback_probe_sql=f"\n          AND {probe}",
    )


def _rewrite_test_tables(sql: str) -> str:
    return (
        sql.replace("mrf.npi_taxonomy", f'"{_SCHEMA}".npi_taxonomy')
        .replace("mrf.nucc_taxonomy", f'"{_SCHEMA}".nucc_taxonomy')
        .replace("mrf.npi", f'"{_SCHEMA}".npi')
    )


async def _assert_pure_gated_arm(
    session: Any, arm: str, caps: tuple[int, int], expected_keys: list[tuple[int, str]], expected_total: int
) -> None:
    narrowed_cap, raw_cap = caps
    query = _pure_po_query(_pure_gated_prefilter(narrowed_cap=narrowed_cap, raw_cap=raw_cap))
    page_sql = _rewrite_test_tables(build_native_nearby_sql(query))
    count_sql = _rewrite_test_tables(build_native_nearby_count_sql(query))
    page_params_by_name = {**_PARAMS, "limit": 10}
    page_records = (await session.execute(text(page_sql), page_params_by_name)).mappings().all()
    assert [(int(rec["npi_code"]), str(rec["address_key"])) for rec in page_records] == expected_keys, arm
    assert int(page_records[0]["_geo_total"]) == expected_total, arm
    assert int((await session.execute(text(count_sql), _PARAMS)).scalar_one()) == expected_total, arm

    plan_nodes = await _fetch_explain_nodes(session, count_sql, _PARAMS)
    evidence_loops = _cte_loops(plan_nodes, "_po_ev_eligible_geo", "entity_address_unified")
    spatial_loops = _cte_loops(plan_nodes, "_po_sp_eligible_geo", "entity_address_unified")
    is_evidence_arm = arm == "evidence"
    assert (evidence_loops > 0) is is_evidence_arm and (spatial_loops > 0) is not is_evidence_arm, arm
    assert _cte_loops(plan_nodes, "_po_ev_eligible_geo", "network_provider_only_evidence") == 0
    if arm == "raw-overflow":
        assert _cte_loops(plan_nodes, "_po_ev_candidates", "npi_taxonomy") == 0


@pytest.mark.asyncio
@pytest.mark.skipif(not _TEST_DSN, reason="requires NETWORK_REGISTRY_TEST_DSN or TEST_DATABASE_URL")
async def test_pure_po_gated_evidence_page_count_and_arm_pruning():
    """Pure-PO gated page/count queries match native spatial rows, avoid redundant evidence probes, and prune unused arms."""
    assert _TEST_DSN is not None
    conn = await asyncpg.connect(_TEST_DSN)
    engine = create_async_engine(_TEST_DSN.replace("postgresql://", "postgresql+asyncpg://", 1))
    try:
        await _seed(conn)
        await conn.execute(
            f'CREATE TABLE "{_SCHEMA}".nucc_taxonomy (code text, display_name text); '
            f"INSERT INTO \"{_SCHEMA}\".nucc_taxonomy VALUES ('208D00000X', 'General Practice');"
        )
        async with async_sessionmaker(engine)() as session:
            native_query = replace(_pure_po_query(None), include_total=False)
            native_page = (
                (
                    await session.execute(
                        text(_rewrite_test_tables(build_native_nearby_sql(native_query))), {**_PARAMS, "limit": 10}
                    )
                )
                .mappings()
                .all()
            )
            expected_keys = [(int(rec["npi_code"]), str(rec["address_key"])) for rec in native_page]
            expected_total = int(
                (
                    await session.execute(
                        text(_rewrite_test_tables(build_native_nearby_count_sql(native_query))), _PARAMS
                    )
                ).scalar_one()
            )
            assert expected_keys == [(1000000004, "00000000-0000-0000-0000-000000000004")] and expected_total == 1
            for arm, caps in (("evidence", (10, 100)), ("narrowed-overflow", (0, 100)), ("raw-overflow", (10, 0))):
                await _assert_pure_gated_arm(session, arm, caps, expected_keys, expected_total)
    finally:
        await engine.dispose()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA}" CASCADE')
        await conn.close()
