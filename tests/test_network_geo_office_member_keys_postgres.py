# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for narrow filtered member_keys in network_geo_search_office."""

from __future__ import annotations

import os
from unittest.mock import patch
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_compact_preparation as compact_prep
from process import network_geo_search_office as ngs_office
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    assert dsn is not None
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _seed_nullable_staged_fixture(conn: asyncpg.Connection, schema: str) -> tuple[str, str]:
    staged = f'"{schema}".network_geo_search_staged'
    office_map = f'"{schema}".{ngs_office.OFFICE_MAP_TABLE}'
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {staged} (
            npi bigint,
            address_key uuid,
            _office_premise_key uuid,
            location_key text,
            type text,
            address_precision text,
            max_network_score smallint
        )"""
    )
    ak_two_plus_null = UUID("00000000-0000-0000-0000-000000000101")
    ak_one_plus_null = UUID("00000000-0000-0000-0000-000000000102")
    ak_dup_same_key = UUID("00000000-0000-0000-0000-000000000103")
    ak_two_nulls = UUID("00000000-0000-0000-0000-000000000104")
    ak_singleton = UUID("00000000-0000-0000-0000-000000000105")
    premise = UUID("00000000-0000-0000-0000-000000000201")
    staged_rows = [
        (1001, ak_two_plus_null, premise, "lk_b", "primary", "rooftop", 80),
        (1001, ak_two_plus_null, premise, "lk_a", "primary", "rooftop", 10),
        (1001, ak_two_plus_null, premise, None, "primary", "rooftop", 10),
        (1002, ak_one_plus_null, premise, "lk_only", "primary", "rooftop", 80),
        (1002, ak_one_plus_null, premise, None, "primary", "rooftop", 80),
        (1003, ak_dup_same_key, premise, "lk_dup", "primary", "rooftop", 80),
        (1003, ak_dup_same_key, premise, "lk_dup", "primary", "rooftop", 80),
        (1004, ak_two_nulls, premise, None, "primary", "rooftop", 80),
        (1004, ak_two_nulls, premise, None, "primary", "rooftop", 80),
        (1005, ak_singleton, premise, "lk_single", "primary", "rooftop", 80),
    ]
    await conn.executemany(f"INSERT INTO {staged} VALUES ($1, $2, $3, $4, $5, $6, $7)", staged_rows)
    await conn.execute(ngs_office.create_office_map_table_sql(office_map))
    return staged, office_map


async def _seed_planned_cluster_fixture(conn: asyncpg.Connection, schema: str) -> tuple[str, CompactNetworkLayout]:
    base_rel = f'"{schema}".entity_address_unified'
    staged = f'"{schema}".network_geo_search_staged'
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {base_rel} (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint,
            premise_key uuid, address_key uuid, type text, address_precision text,
            first_line text, second_line text, confidence_score smallint,
            source_count integer DEFAULT 1, distinct_payer_count integer DEFAULT 1,
            distinct_fhir_payer_count integer DEFAULT 0, source_record_ids text[],
            is_pmb boolean DEFAULT false, row_origin text DEFAULT 'base'
        )"""
    )
    await conn.execute(
        f"""CREATE UNLOGGED TABLE {staged} (
            npi bigint, address_key uuid, _office_premise_key uuid, location_key text,
            type text, address_precision text, max_network_score smallint,
            lat double precision DEFAULT 30.0, long double precision DEFAULT -97.0,
            confidence_score smallint DEFAULT 80, source_count integer DEFAULT 1,
            _loo_distinct_payer_count integer DEFAULT 1
        )"""
    )
    premise = UUID("00000000-0000-0000-0000-000000000301")
    ak_m1 = premise
    ak_m2 = UUID("00000000-0000-0000-0000-000000000312")
    ak_u1 = UUID("00000000-0000-0000-0000-000000000321")
    ak_u2 = UUID("00000000-0000-0000-0000-000000000322")
    base_entries = [
        ("lk_m1", 2001, None, premise, ak_m1, "primary", "street", "100 Main St", "", 80),
        ("lk_m1_hid", 2001, None, premise, ak_m1, "primary", "street", "100 Main St", "", 10),
        ("lk_m2", 2001, None, premise, ak_m2, "primary", "street", "100 Main St", "Suite 100", 80),
        ("lk_u1", 2002, None, premise, ak_u1, "primary", "street", "100 Main St", "Ste 100", 80),
        ("lk_u2", 2002, None, premise, ak_u2, "primary", "street", "100 Main St", "Ste 200", 80),
    ]
    await conn.executemany(
        f"INSERT INTO {base_rel} (location_key,npi,inferred_npi,premise_key,address_key,type,"
        "address_precision,first_line,second_line,confidence_score) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        base_entries,
    )
    staged_entries = [
        (2001, ak_m1, premise, "lk_m1", "primary", "street", 80),
        (2001, ak_m1, premise, "lk_m1_hid", "primary", "street", 10),
        (2001, ak_m2, premise, "lk_m2", "primary", "street", 80),
        (2002, ak_u1, premise, "lk_u1", "primary", "street", 80),
        (2002, ak_u2, premise, "lk_u2", "primary", "street", 80),
    ]
    await conn.executemany(
        f"INSERT INTO {staged} (npi,address_key,_office_premise_key,location_key,type,"
        "address_precision,max_network_score) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        staged_entries,
    )
    layout = CompactNetworkLayout(
        CompactAddressRelation(schema, "network_slice_ref"),
        CompactAddressRelation(schema, "entity_address_unified"),
        (),
    )
    return staged, layout


@pytest.mark.asyncio
async def test_member_keys_preserves_nullable_duplicate_and_hidden_row_parity():
    """Verify fallback member_keys handles NULL location_keys, identical duplicates, and hidden low-score rows."""
    conn = await asyncpg.connect(_test_dsn())
    schema = f"mk_null_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged, office_map = await _seed_nullable_staged_fixture(conn, schema)
        async with conn.transaction():
            await ngs_office._finalize_and_validate_office_map(conn, schema, office_map, staged, has_staged_flags=False)
        mapped_rows = await conn.fetch(
            f"SELECT npi, address_key, office_key, office_location_keys FROM {office_map} ORDER BY npi"
        )
        assert len(mapped_rows) == 1
        assert mapped_rows[0]["npi"] == 1001
        assert mapped_rows[0]["office_location_keys"] == ["lk_a", "lk_b"]
        for temp_name in (ngs_office._OFFICE_UNMAPPED_TABLE, ngs_office._OFFICE_MEMBER_KEYS_TABLE):
            assert await conn.fetchval("SELECT to_regclass($1) IS NULL", f'"{schema}".{temp_name}')
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_member_keys_integrity_checks_fall_back_to_staged_on_mismatch():
    """Verify total count, per-identity count, and coverage mismatches fall back cleanly to staged_table."""
    conn = await asyncpg.connect(_test_dsn())
    schema = f"mk_fb_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged, office_map = await _seed_nullable_staged_fixture(conn, schema)
        unmapped_rel = f'"{schema}".{ngs_office._OFFICE_UNMAPPED_TABLE}'
        member_keys_rel = f'"{schema}".{ngs_office._OFFICE_MEMBER_KEYS_TABLE}'
        flags_sql = ngs_office.fused_staged_flags_sql(
            staged, None, premise_column=ngs_office.OFFICE_STAGED_PREMISE_COLUMN
        )
        await conn.execute(f"CREATE UNLOGGED TABLE {unmapped_rel} AS {flags_sql}")
        await ngs_office._materialize_member_keys(conn, staged, unmapped_rel, member_keys_rel)

        async def _resolve() -> str:
            return await ngs_office._resolve_verified_member_keys_source(
                conn, office_map, staged, unmapped_rel, member_keys_rel
            )

        assert await _resolve() == member_keys_rel

        # Total-count mismatch falls back to staged_table.
        await conn.execute(f"DELETE FROM {member_keys_rel} WHERE ctid = (SELECT ctid FROM {member_keys_rel} LIMIT 1)")
        assert await _resolve() == staged

        # Swapping a row across identities preserves total count but fails per-identity verification.
        await ngs_office._materialize_member_keys(conn, staged, unmapped_rel, member_keys_rel)
        ak_1001 = UUID("00000000-0000-0000-0000-000000000101")
        await conn.execute(
            f"DELETE FROM {member_keys_rel} WHERE ctid = (SELECT ctid FROM {member_keys_rel} WHERE npi = 1002 LIMIT 1)"
        )
        await conn.execute(f"INSERT INTO {member_keys_rel} VALUES ($1, $2, 'lk_extra')", 1001, ak_1001)
        assert await _resolve() == staged

        # Uncovered office_map identity falls back to staged_table.
        await ngs_office._materialize_member_keys(conn, staged, unmapped_rel, member_keys_rel)
        uncovered_ak = UUID("00000000-0000-0000-0000-000000000105")
        await conn.execute(
            f"INSERT INTO {office_map} VALUES ($1, $2, $2, ARRAY['lk_single', 'lk_other']::text[])", 1005, uncovered_ak
        )
        assert await _resolve() == staged
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_member_keys_fast_path_used_for_planned_clusters_with_hidden_rows():
    """Verify has_staged_flags=True selects member_keys_rel and matches forced staged_table bit-for-bit."""
    conn = await asyncpg.connect(_test_dsn())
    schema = f"mk_plan_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged, layout = await _seed_planned_cluster_fixture(conn, schema)
        resolved_sources: list[str] = []
        orig_resolver = ngs_office._resolve_verified_member_keys_source

        async def _spy_resolver(connection, office_map, staged_table, unmapped_rel, member_keys_rel):
            chosen = await orig_resolver(connection, office_map, staged_table, unmapped_rel, member_keys_rel)
            resolved_sources.append(chosen)
            return chosen

        with patch.object(ngs_office, "_resolve_verified_member_keys_source", new=_spy_resolver):
            async with conn.transaction():
                office_map = await ngs_office.build_network_geo_office_map(
                    conn,
                    schema,
                    staged,
                    layout,
                    loo_scores_table=None,
                    loo_plan=None,
                    has_carried_loo=False,
                    has_staged_premise_key=True,
                )
        expected_member_keys = ngs_office._stage_rel(schema, ngs_office._OFFICE_MEMBER_KEYS_TABLE)
        assert resolved_sources == [expected_member_keys]
        fast_entries = await conn.fetch(
            f"SELECT npi, address_key, office_key, office_location_keys FROM {office_map} ORDER BY npi, address_key"
        )
        assert [entry["npi"] for entry in fast_entries] == [2001, 2001]
        assert all(entry["office_location_keys"] == ["lk_m1", "lk_m1_hid", "lk_m2"] for entry in fast_entries)

        async def _force_staged(_conn, _office_map, staged_table, _unmapped_rel, _member_keys_rel):
            return staged_table

        with patch.object(ngs_office, "_resolve_verified_member_keys_source", new=_force_staged):
            async with conn.transaction():
                await ngs_office.build_network_geo_office_map(
                    conn,
                    schema,
                    staged,
                    layout,
                    loo_scores_table=None,
                    loo_plan=None,
                    has_carried_loo=False,
                    has_staged_premise_key=True,
                )
        forced_entries = await conn.fetch(
            f"SELECT npi, address_key, office_key, office_location_keys FROM {office_map} ORDER BY npi, address_key"
        )
        assert [dict(entry) for entry in fast_entries] == [dict(entry) for entry in forced_entries]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_member_keys_registered_in_stage_cleanup_and_build_without_premise():
    """Verify member_keys is tracked in stage/unfinished cleanup lists and cleaned up after build."""
    assert ngs_office._OFFICE_MEMBER_KEYS_TABLE in ngs_office.OFFICE_STAGE_TABLES
    assert ngs_office._OFFICE_MEMBER_KEYS_TABLE in compact_prep._UNFINISHED_OUTPUTS
    conn = await asyncpg.connect(_test_dsn())
    schema = f"mk_bld_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged, _office_map = await _seed_nullable_staged_fixture(conn, schema)
        layout = CompactNetworkLayout(
            CompactAddressRelation(schema, "network_slice_ref"),
            CompactAddressRelation(schema, "entity_address_unified"),
            (),
        )
        async with conn.transaction():
            office_map = await ngs_office.build_network_geo_office_map(
                conn,
                schema,
                staged,
                layout,
                loo_scores_table=None,
                loo_plan=None,
                has_carried_loo=False,
                has_staged_premise_key=False,
            )
        mapped_rows = await conn.fetch(f"SELECT npi, office_location_keys FROM {office_map}")
        assert [(entry["npi"], entry["office_location_keys"]) for entry in mapped_rows] == [(1001, ["lk_a", "lk_b"])]
        assert await conn.fetchval(
            "SELECT to_regclass($1) IS NULL", f'"{schema}".{ngs_office._OFFICE_MEMBER_KEYS_TABLE}'
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
