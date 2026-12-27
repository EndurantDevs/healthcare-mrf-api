# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused PostgreSQL and native-planner tests for lean office-map candidate planning."""

from __future__ import annotations

import os
from uuid import uuid4

import asyncpg
import pytest

from api import npi_address_site_collapse as collapse_py
from api import npi_address_site_collapse_native as collapse_native
from process import geo_search_office_key as gok
from process import network_geo_search_office as ngs_office
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _seed_coalesce_tables(
    conn: asyncpg.Connection, schema: str
) -> tuple[CompactNetworkLayout, str, str, tuple[str, str, str, str]]:
    """Create minimal base, custom, sites, and cand_aks tables covering direct, inferred, and shadowing rows."""
    base_rel, custom_rel = f"{schema}.base", f"{schema}.custom"
    sites_rel, cand_aks_rel = f"{schema}.sites", f"{schema}.cand_aks"
    await conn.execute(
        f"CREATE UNLOGGED TABLE {base_rel} (location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, "
        "premise_key uuid, address_key uuid, type text, address_precision text, confidence_score smallint, row_origin text)"
    )
    await conn.execute(
        f"CREATE UNLOGGED TABLE {custom_rel} (location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, "
        "premise_key uuid, address_key uuid, type text, address_precision text, confidence_score smallint)"
    )
    pk1 = "00000000-0000-4000-8000-000000000001"
    pk2 = "00000000-0000-4000-8000-000000000002"
    ak1 = "10000000-0000-4000-8000-000000000001"
    ak2 = "10000000-0000-4000-8000-000000000002"
    ak3 = "10000000-0000-4000-8000-000000000003"
    await conn.executemany(
        f"INSERT INTO {base_rel} VALUES ($1,$2,$3,$4::uuid,$5::uuid,$6,$7,$8,$9)",
        [
            ("lk-direct", 1001, 9999, pk1, ak1, "primary", "street", 80, "base"),
            ("lk-inferred", None, 1001, pk1, ak2, "practice", "street", 70, "base"),
            ("lk-both-null", None, None, pk1, ak3, "primary", "street", 70, "base"),
            ("lk-shadowed", 1001, None, pk2, ak1, "primary", "street", 60, "base"),
            ("lk-null-prem", 1001, None, None, ak3, "primary", "street", 60, "base"),
        ],
    )
    await conn.execute(
        f"INSERT INTO {custom_rel} VALUES ('lk-shadowed', NULL, 1001, NULL, '{ak1}'::uuid, 'practice', 'street', 90)"
    )
    await conn.execute(f"CREATE UNLOGGED TABLE {sites_rel} AS SELECT 1001::bigint AS npi, '{pk1}'::uuid AS premise_key")
    await conn.execute(f"INSERT INTO {sites_rel} VALUES (1001, '{pk2}'::uuid)")
    await conn.execute(
        f"CREATE UNLOGGED TABLE {cand_aks_rel} AS "
        f"SELECT 1001::bigint AS npi, unnest(ARRAY['{ak1}','{ak2}','{ak3}']::uuid[]) AS address_key"
    )
    art_id = uuid4()
    art_schema = "network_candidate_" + art_id.hex
    layout = CompactNetworkLayout(
        CompactAddressRelation(schema, "network_slice_ref"),
        CompactAddressRelation(schema, "base"),
        (CompactEdgeArtifact(str(art_id), art_schema),),
        custom=CompactAddressRelation(schema, "custom"),
    )
    return layout, sites_rel, cand_aks_rel, (pk2, ak1, ak2, ak3)


@pytest.mark.asyncio
async def test_coalesced_source_arms_and_conflict_probe_preserve_shadowing_and_inferred_npi():
    """Verify COALESCE(npi, inferred_npi) preserves direct, inferred, shadowing, and NULL-premise semantics."""
    conn = await asyncpg.connect(_test_dsn())
    schema = f"_office_coal_{uuid4().hex[:12]}"
    try:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(f"CREATE SCHEMA {schema}")
            layout, sites_rel, cand_aks_rel, (pk2, ak1, _ak2, ak3) = await _seed_coalesce_tables(conn, schema)
            base_cols = frozenset({"premise_key", "inferred_npi", "confidence_score", "row_origin"})
            custom_cols = frozenset({"premise_key", "inferred_npi", "confidence_score"})
            src_sql = ngs_office._effective_address_source_sql(
                layout, base_cols, custom_cols, candidate_sites_relation=sites_rel
            )
            src_rows = await conn.fetch(src_sql)
            assert len(src_rows) == 3
            by_lk = {entry["location_key"]: dict(entry) for entry in src_rows}
            assert set(by_lk) == {"lk-direct", "lk-inferred", "lk-shadowed"}
            assert by_lk["lk-direct"]["npi"] == 1001 and by_lk["lk-direct"]["is_inferred_npi"] is False
            assert by_lk["lk-inferred"]["npi"] == 1001 and by_lk["lk-inferred"]["is_inferred_npi"] is True
            assert by_lk["lk-shadowed"]["is_inferred_npi"] is True and str(by_lk["lk-shadowed"]["premise_key"]) == pk2

            probe_sql = ngs_office._effective_conflict_probe_sql(
                layout, base_cols, custom_cols, candidate_aks_relation=cand_aks_rel
            )
            conflicts = await conn.fetch(
                f"SELECT npi, address_key::text AS address_key FROM ({probe_sql}) AS probe GROUP BY npi, address_key "
                'HAVING bool_or(premise_key IS NULL) OR min(premise_key::text COLLATE "C") <> max(premise_key::text COLLATE "C")'
            )
            assert {entry["address_key"] for entry in conflicts} == {ak1, ak3}
        finally:
            await tx.rollback()
    finally:
        await conn.close()


def _candidate_tuple(
    npi: int,
    premise_key: str,
    address_key: str,
    location_key: str,
    first_line: str,
    second_line: str,
    addr_type: str = "primary",
) -> tuple:
    return (
        npi,
        premise_key,
        address_key,
        location_key,
        "npi",
        addr_type,
        "street",
        first_line,
        second_line,
        f"{first_line} Austin TX",
        80,
        80,
        2,
        2,
        1,
        1,
        1,
        False,
        False,
        False,
        True,
    )


async def _seed_lean_candidates(conn: asyncpg.Connection, schema: str) -> str:
    """Create indexed lean candidate rows with one oversized site exceeding the small page limit."""
    cand_rel = f"{schema}.candidates"
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {cand_rel} (
            npi bigint NOT NULL, premise_key uuid NOT NULL, address_key uuid NOT NULL, location_key text NOT NULL,
            entity_type text, type text, address_precision text, first_line text, second_line text,
            formatted_address text, confidence_score smallint, effective_score smallint, source_count integer,
            distinct_payer_count integer, distinct_fhir_payer_count integer, srid_count integer, ak_srid_count integer,
            is_pmb boolean, is_inferred_npi boolean, has_conflicting_premise boolean, is_visible_eligible boolean
        )"""
    )
    pk_big = "00000000-0000-4000-8000-000000000010"
    pk_next = "00000000-0000-4000-8000-000000000020"
    sample_rows = [
        _candidate_tuple(
            1001,
            pk_big,
            f"10000000-0000-4000-8000-{idx:012x}",
            f"lk-big-{idx}",
            "100 Main St" if idx != 4 else "100 Main Street",
            f"Ste {idx}" if idx <= 2 else ("Ste 9" if idx == 3 else "Suite 9"),
        )
        for idx in range(1, 5)
    ] + [
        _candidate_tuple(1002, pk_next, "20000000-0000-4000-8000-000000000001", "lk-n1", "200 Oak Ave", "Ste 2"),
        _candidate_tuple(
            1002, pk_next, "20000000-0000-4000-8000-000000000002", "lk-n2", "200 Oak Avenue", "Suite 2", "practice"
        ),
    ]
    placeholders = ",".join(f"${idx}" for idx in range(1, 22))
    await conn.executemany(f"INSERT INTO {cand_rel} VALUES ({placeholders})", sample_rows)
    await conn.execute(f"CREATE INDEX ON {cand_rel} (npi, premise_key, address_key, location_key)")
    await conn.execute(f"ANALYZE {cand_rel}")
    return cand_rel


@pytest.mark.asyncio
async def test_stream_plan_lean_columns_preserves_index_order_and_oversized_site(monkeypatch):
    """Verify lean text UUID select uses table-qualified ORDER BY and handles oversized single sites."""
    conn = await asyncpg.connect(_test_dsn())
    schema = f"_office_lean_{uuid4().hex[:12]}"
    try:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(f"CREATE SCHEMA {schema}")
            cand_rel = await _seed_lean_candidates(conn, schema)
            await conn.execute("SET LOCAL enable_seqscan = off")
            select_expr = ", ".join(ngs_office._CANDIDATE_SELECT_COLUMNS)
            plan_rows = await conn.fetch(
                f"EXPLAIN SELECT {select_expr} FROM {cand_rel} AS c "
                "ORDER BY c.npi, c.premise_key, c.address_key, c.location_key LIMIT 2"
            )
            plan_text = "\n".join(entry[0] for entry in plan_rows)
            assert "Index Scan" in plan_text

            await conn.execute(gok.create_office_map_table_sql(f"{schema}.office_map"))
            monkeypatch.setattr(gok, "_CANDIDATE_FETCH_LIMIT", 2)
            summary = await gok.stream_plan_office_map_from_candidates(
                conn,
                schema_name=schema,
                office_map_table_name="office_map",
                candidates_relation=cand_rel,
                projection_name="test_lean",
                candidate_columns=ngs_office._CANDIDATE_SELECT_COLUMNS,
            )
            assert summary.candidate_site_count == 2
            mapped = await conn.fetch(
                f"SELECT npi, address_key::text, office_key::text, office_location_keys "
                f"FROM {schema}.office_map ORDER BY npi, address_key"
            )
            assert [entry["npi"] for entry in mapped] == [1001, 1001, 1002, 1002]
            assert mapped[0]["office_key"] == mapped[1]["office_key"]
            assert mapped[2]["office_key"] == mapped[3]["office_key"]
        finally:
            await tx.rollback()
    finally:
        await conn.close()


def test_parallel_native_site_collapse_matches_python_above_thresholds(monkeypatch):
    """Verify native Rust parallel cache+group execution matches Python above both thresholds."""
    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "rust")
    if collapse_native._resolve_native_site_collapse_planner() is None:
        pytest.skip("Native ptg2_address_canon extension is unavailable")
    site_entries = []
    for idx in range(300):
        street_num = 100 + idx
        ak_a = f"10000000-0000-4000-8000-{idx * 2:012x}"
        ak_b = f"10000000-0000-4000-8000-{idx * 2 + 1:012x}"
        pk = f"00000000-0000-4000-8000-{idx:012x}"
        shared_by_field = {
            "npi": 2000 + idx,
            "address_precision": "street",
            "location_status": "unknown",
            "source_count": 2,
            "distinct_payer_count": 1,
            "distinct_fhir_payer_count": 1,
            "address_score": 80,
            "confidence_score": 80,
            "is_pmb": False,
            "_is_inferred_npi": False,
            "formatted_address": f"{street_num} Main St Austin TX",
        }
        should_collapse = idx % 2 == 0
        first_by_field = {
            **shared_by_field,
            "address_key": ak_a,
            "premise_key": pk,
            "address_site_key": pk,
            "first_line": f"{street_num} Main St",
            "second_line": f"Ste {idx + 1}",
        }
        second_by_field = {
            **shared_by_field,
            "address_key": ak_b,
            "premise_key": pk,
            "address_site_key": pk,
            "first_line": f"{street_num} Main Street",
            "second_line": f"Suite {idx + 1}" if should_collapse else f"Suite {idx + 2}",
        }
        site_entries.append((f"{2000 + idx}:{pk}", [(0, first_by_field, ak_a, pk), (1, second_by_field, ak_b, pk)]))

    native_results = collapse_native.plan_multi_site_groups(
        site_entries, {}, allow_specificity_fold=True, python_site_planner=collapse_py._plan_site_group_python
    )
    python_results = [
        collapse_py._plan_site_group_python(group, allow_specificity_fold=True, extra_ambiguity_group=())
        for _, group in site_entries
    ]
    assert native_results == python_results
    assert any(len(clusters) == 1 for clusters in native_results)
    assert any(len(clusters) == 2 for clusters in native_results)


def test_plan_normalizes_raw_uuid_dicts():
    """Verify raw dicts containing address_site_key and UUID objects are still normalized."""
    from uuid import UUID

    pk = UUID("00000000-0000-4000-8000-000000000099")
    ak_a = UUID("10000000-0000-4000-8000-000000000001")
    ak_b = UUID("10000000-0000-4000-8000-000000000002")
    raw_rows = [
        {
            "npi": 9001,
            "address_key": ak_a,
            "premise_key": pk,
            "address_site_key": pk,
            "location_key": "lk-a",
            "first_line": "500 Pine St",
            "second_line": "Ste 3",
            "address_precision": "street",
            "address_score": 80,
            "source_count": 2,
            "distinct_payer_count": 1,
        },
        {
            "npi": 9001,
            "address_key": ak_b,
            "premise_key": pk,
            "address_site_key": pk,
            "location_key": "lk-b",
            "first_line": "500 Pine Street",
            "second_line": "Suite 3",
            "address_precision": "street",
            "address_score": 80,
            "source_count": 2,
            "distinct_payer_count": 1,
        },
    ]
    planned = gok.plan_geo_office_keys({(9001, str(pk)): raw_rows})
    assert planned.merged_cluster_count == 1
    assert planned.mapped_identity_count == 2
