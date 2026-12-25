# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity, fallback, and lock-release tests for direct native network_stats."""

from __future__ import annotations

import os
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_phase_transactions as phases
from process import network_stats as stats_mod
from process import network_stats_native as stats_native
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_membership_copy import MembershipCopyTarget
from process.network_stats_contract import (
    DIM_TABLE,
    SPECIALTY_TABLE,
    STATE_SPECIALTY_TABLE,
    STATE_TABLE,
    SUMMARY_TABLE,
)
from process.network_stats_sql import US_JURISDICTION_STATE_CODES
from process.provider_quality_parts.sql_helpers import _US_STATE_NAME_TO_CODE


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not set")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _snapshot_all_five_stats_tables(conn, schema_name: str) -> dict[str, list[tuple]]:
    """Capture complete ordered rows from all five candidate network_stats tables."""
    ns = f'"{schema_name}"'
    table_orders = (
        (DIM_TABLE, "specialty_id"),
        (SUMMARY_TABLE, "network_id"),
        (STATE_TABLE, "network_id, state_code"),
        (SPECIALTY_TABLE, "network_id, specialty_id"),
        (STATE_SPECIALTY_TABLE, "network_id, state_code, specialty_id"),
    )
    snapshot_by_table: dict[str, list[tuple]] = {}
    for tbl, order_cols in table_orders:
        fetched = await conn.fetch(f"SELECT * FROM {ns}.{tbl} ORDER BY {order_cols}")
        snapshot_by_table[tbl] = [tuple(entry.values()) for entry in fetched]
    return snapshot_by_table


async def _seed_edge_case_refs(
    conn,
    schema_name: str,
    *,
    include_nucc: bool = True,
    include_npi: bool = True,
    include_npi_tax: bool = True,
) -> None:
    """Seed NUCC, NPI, and interleaved NPI-taxonomy fixtures covering NULL/whitespace edge cases."""
    ns = f'"{schema_name}"'
    if include_nucc:
        await conn.execute(
            f"""CREATE TABLE {ns}.nucc_taxonomy (
                int_code integer, code text NOT NULL, grouping text,
                classification text, specialization text, display_name text
            )"""
        )
        await conn.execute(
            f"""INSERT INTO {ns}.nucc_taxonomy VALUES
                (101, '207Q00000X', 'Allopathic & Osteopathic Physicians', 'Family Medicine', NULL, 'Family'),
                (102, '207R00000X', 'Allopathic & Osteopathic Physicians', 'Internal Medicine', NULL, 'Internal'),
                (NULL, 'NULLINT00X', 'Dental Providers', 'Dentist', NULL, 'Dentist Null Int')"""
        )
    if include_npi:
        await conn.execute(f"CREATE TABLE {ns}.npi (npi bigint, entity_type_code integer)")
        await conn.execute(
            f"""INSERT INTO {ns}.npi VALUES
                (1000000001, 1), (1000000002, 2), (1000000003, 3),
                (1000000004, NULL), (1000000005, 1), (0, 1), (NULL, 1)"""
        )
    if include_npi_tax:
        await conn.execute(
            f"""CREATE TABLE {ns}.npi_taxonomy (
                npi bigint,
                healthcare_provider_taxonomy_code text,
                healthcare_provider_primary_taxonomy_switch text
            )"""
        )
        await conn.execute(
            f"""INSERT INTO {ns}.npi_taxonomy VALUES
                (1000000001, ' 207Q00000X ', ' y '),
                (1000000002, 'NULLINT00X', 'Y'),
                (1000000001, '207R00000X', 'N'),
                (1000000001, '207Q00000X', NULL),
                (1000000003, '207Q00000X', 'Y'),
                (1000000004, '207R00000X', 'Y'),
                (1000000005, '888', 'Y'),
                (1000000005, 'UNKNOWN00X', 'Y'),
                (1000000099, '207Q00000X', 'Y'),
                (NULL, '207Q00000X', 'Y'),
                (1000000002, NULL, 'Y')"""
        )


async def _seed_edge_case_geo(conn, schema_name: str, *, include_county_col: bool) -> CompactAddressRelation | None:
    """Seed network_geo_search and optional historical base/custom county tables."""
    ns = f'"{schema_name}"'
    county_ddl = 'county_fips text COLLATE "C",' if include_county_col else ""
    await conn.execute(
        f"""CREATE TABLE {ns}.network_geo_search (
            location_key text COLLATE "C" PRIMARY KEY,
            npi bigint, inferred_npi bigint, address_key uuid,
            type text, state_name text, zip5 text, postal_code text,
            {county_ddl} taxonomy_array integer[]
        )"""
    )
    geo_cols = (
        "location_key, npi, inferred_npi, address_key, type, state_name, zip5, postal_code"
        + (", county_fips" if include_county_col else "")
        + ", taxonomy_array"
    )
    county_tokens = ("' 06037 ',", "'06037\t',", "'BAD',", "'36061',", "NULL,") if include_county_col else ("",) * 5
    await conn.execute(
        f"""INSERT INTO {ns}.network_geo_search ({geo_cols}) VALUES
            ('loc_1', 1000000001, NULL, '00000000-0000-4000-8000-000000000001'::uuid,
             'practice', 'CA', ' 90001 ', '99999', {county_tokens[0]} ARRAY[101, 0, NULL]),
            ('loc_2', 1000000002, NULL, '00000000-0000-4000-8000-000000000002'::uuid,
             'site', 'California', 'BAD', '90210', {county_tokens[1]} ARRAY[102]),
            ('loc_3', NULL, 1000000003, '00000000-0000-4000-8000-000000000003'::uuid,
             'primary', 'NY', '   ', ' 10001é', {county_tokens[2]} ARRAY[101]),
            ('loc_4', 1000000004, NULL, '00000000-0000-4000-8000-000000000004'::uuid,
             'secondary', 'ny', NULL, '1000é', {county_tokens[3]} ARRAY[102]),
            ('loc_billing', 1000000001, NULL, '00000000-0000-4000-8000-000000000005'::uuid,
             'billing', 'CA', '90002', '90002', {county_tokens[4]} ARRAY[888, 9, 100])"""
    )
    if include_county_col:
        await conn.execute(f'CREATE TABLE {ns}.base_addr (location_key text COLLATE "C")')
        return None
    await conn.execute(f'CREATE TABLE {ns}.base_addr (location_key text COLLATE "C", county_fips text)')
    await conn.execute(
        f"INSERT INTO {ns}.base_addr VALUES ('loc_1', ' 06037 '), ('loc_2', '06073'), ('loc_4', '36061')"
    )
    await conn.execute(f'CREATE TABLE {ns}.custom_addr (location_key text COLLATE "C", county_fips text)')
    await conn.execute(f"INSERT INTO {ns}.custom_addr VALUES ('loc_1', '06059'), ('loc_2', NULL)")
    return CompactAddressRelation(schema_name, "custom_addr")


async def _seed_edge_case_slices(conn, schema_name: str, cand_id: UUID, *, slice_version: int) -> None:
    """Seed v1 or v2 slice membership tables."""
    ns = f'"{schema_name}"'
    if slice_version == 2:
        await conn.execute(
            f'CREATE TABLE {ns}.network_office_dict (office_id integer PRIMARY KEY, location_key text COLLATE "C" NOT NULL)'
        )
        await conn.execute(
            f"INSERT INTO {ns}.network_office_dict VALUES (1,'loc_1'),(2,'loc_2'),(3,'loc_3'),(4,'loc_4'),(5,'loc_billing')"
        )
        await conn.execute(
            f"""CREATE TABLE {ns}.network_slice_ref (
                network_id integer NOT NULL, office_bucket integer NOT NULL,
                artifact_candidate_id uuid NOT NULL, slice_id uuid NOT NULL,
                row_count integer NOT NULL, content_sha256 text NOT NULL,
                office_ids integer[] NOT NULL
            )"""
        )
        await conn.execute(
            f"""INSERT INTO {ns}.network_slice_ref VALUES
                (10, 0, $1, $2, 2, 'a', ARRAY[1, 2]),
                (20, 0, $1, $3, 2, 'b', ARRAY[3, 4]),
                (25, 0, $1, $4, 1, 'c', ARRAY[5])""",
            cand_id,
            uuid4(),
            uuid4(),
            uuid4(),
        )
        return
    slice_ids = (uuid4(), uuid4(), uuid4())
    await conn.execute(
        f"""CREATE TABLE {ns}.network_slice_ref (
            network_id integer NOT NULL, office_bucket integer NOT NULL,
            artifact_candidate_id uuid NOT NULL, slice_id uuid NOT NULL,
            row_count integer NOT NULL, content_sha256 text NOT NULL
        )"""
    )
    await conn.execute(
        f"INSERT INTO {ns}.network_slice_ref VALUES (10,0,$1,$2,2,'a'),(20,0,$1,$3,2,'b'),(25,0,$1,$4,1,'c')",
        cand_id,
        *slice_ids,
    )
    await conn.execute(
        f'CREATE TABLE {ns}.network_office_edge (slice_id uuid NOT NULL, location_key text COLLATE "C" NOT NULL)'
    )
    await conn.execute(
        f"""INSERT INTO {ns}.network_office_edge VALUES
            ($1,'loc_1'),($1,'loc_2'),($2,'loc_3'),($2,'loc_4'),($3,'loc_billing')""",
        *slice_ids,
    )


async def _seed_edge_case_po(conn, schema_name: str) -> None:
    """Seed provider-only evidence with leading zeros, boundary digits, invalid IDs, and PO-only networks."""
    ns = f'"{schema_name}"'
    await conn.execute(
        f"""CREATE TABLE {ns}.network_provider_only_evidence (
            network_id integer NOT NULL, provider_system text COLLATE "C" NOT NULL,
            provider_id text COLLATE "C", evidence_id text COLLATE "C" NOT NULL
        )"""
    )
    await conn.execute(
        f"""INSERT INTO {ns}.network_provider_only_evidence VALUES
            (10, 'npi', '001000000001', 'e1'), (10, 'npi', '1000000001', 'e2'),
            (10, 'npi', '1000000005', 'e3'), (10, 'npi', '0', 'e4'),
            (10, 'npi', '999999999999999999', 'e5'), (10, 'npi', '0000000000000000001', 'e6'),
            (10, 'npi', ' 1000000001', 'e7'), (10, 'npi', '+1000000001', 'e8'),
            (10, 'npi', '', 'e9'), (10, 'npi', NULL, 'e10'),
            (10, 'fhir', '1000000002', 'e11'), (30, 'npi', '1000000005', 'e12'),
            (30, 'npi', '1000000099', 'e14'), (40, 'npi', 'bad_only', 'e13')"""
    )


async def _seed_edge_case_layout(
    conn, schema_name: str, cand_id: UUID, *, slice_version: int = 2, include_county_col: bool = True
) -> CompactNetworkLayout:
    """Populate geo, slice, and provider-only tables and return the bound layout."""
    custom_rel = await _seed_edge_case_geo(conn, schema_name, include_county_col=include_county_col)
    await _seed_edge_case_slices(conn, schema_name, cand_id, slice_version=slice_version)
    await _seed_edge_case_po(conn, schema_name)
    base_layout = CompactNetworkLayout(
        CompactAddressRelation(schema_name, "network_slice_ref"),
        CompactAddressRelation(schema_name, "base_addr"),
        (CompactEdgeArtifact(str(cand_id), schema_name),),
        custom_rel,
    )
    return bind_compact_slice_contract(base_layout, 2) if slice_version == 2 else base_layout


def _configure_mode_patches(ctx, mode: str, aggregator_cls) -> None:
    """Apply monkeypatch overrides selecting SQL, staged native, direct, or size-cap fallback mode."""
    if mode == "sql":
        ctx.setattr(stats_mod, "_native_stats_aggregator_cls", lambda: None)
        return
    ctx.setattr(stats_mod, "_native_stats_aggregator_cls", lambda: aggregator_cls)
    if mode in ("staged_native", "staged_native_multi"):
        ctx.setattr(stats_native, "has_direct_native_methods", lambda _cls: False)
    if mode == "direct_v1_compat":
        ctx.setattr(stats_native, "has_single_pass_native_methods", lambda _cls: False)
    if mode in ("staged_native_multi", "direct_multi"):
        ctx.setattr(stats_mod, "_NATIVE_BATCH_EDGE_BUDGET", 2)
    if mode in ("direct_single", "direct_v1_compat"):
        ctx.setattr(stats_mod, "_NATIVE_BATCH_EDGE_BUDGET", 1_000_000)
    if mode == "size_cap_fallback":
        ctx.setattr(stats_native, "_DIRECT_PO_MAX_BYTES", 0)


async def _run_variant(conn, monkeypatch, mode: str, *, slice_version: int, include_county_col: bool = True, **ref_kw):
    """Run one stats builder variant on an isolated candidate schema and snapshot all 5 tables."""
    import ptg2_address_canon

    cand_id = uuid4()
    schema_name = f"network_candidate_{cand_id.hex}"
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    try:
        await _seed_edge_case_refs(conn, schema_name, **ref_kw)
        layout = await _seed_edge_case_layout(
            conn, schema_name, cand_id, slice_version=slice_version, include_county_col=include_county_col
        )
        copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
        with monkeypatch.context() as ctx:
            _configure_mode_patches(ctx, mode, ptg2_address_canon.NetworkStatsAggregator)
            async with conn.transaction():
                await stats_mod.prepare_network_stats(conn, copy_target, layout)
        return await _snapshot_all_five_stats_tables(conn, schema_name)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


@pytest.mark.asyncio
@pytest.mark.parametrize("slice_version", [1, 2])
async def test_direct_native_five_table_parity(monkeypatch, slice_version):
    """Direct single/multi-batch, staged native, and size-cap fallback all match SQL across 5 tables."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if not stats_native.has_direct_native_methods(getattr(ptg2_address_canon, "NetworkStatsAggregator", None)):
        pytest.skip("direct NetworkStatsAggregator methods not compiled in installed wheel")
    conn = await asyncpg.connect(_test_dsn())
    try:
        sql_snap = await _run_variant(conn, monkeypatch, "sql", slice_version=slice_version)
        assert [entry[0] for entry in sql_snap[SUMMARY_TABLE]] == [10, 20, 25, 30]
        for mode in (
            "staged_native",
            "staged_native_multi",
            "direct_single",
            "direct_multi",
            "direct_v1_compat",
            "size_cap_fallback",
        ):
            observed = await _run_variant(conn, monkeypatch, mode, slice_version=slice_version)
            assert observed == sql_snap, f"mismatch for slice_v{slice_version} mode={mode}"
    finally:
        await conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ref_flags",
    [
        {"include_nucc": False, "include_npi": True, "include_npi_tax": True},
        {"include_nucc": True, "include_npi": False, "include_npi_tax": True},
        {"include_nucc": True, "include_npi": True, "include_npi_tax": False},
        {"include_nucc": False, "include_npi": False, "include_npi_tax": False},
    ],
)
async def test_direct_native_missing_refs_parity(monkeypatch, ref_flags):
    """Verify missing NUCC, NPI, or NPI-taxonomy tables preserve exact 5-table parity."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if not stats_native.has_direct_native_methods(getattr(ptg2_address_canon, "NetworkStatsAggregator", None)):
        pytest.skip("direct NetworkStatsAggregator methods not compiled in installed wheel")
    conn = await asyncpg.connect(_test_dsn())
    try:
        sql_snap = await _run_variant(conn, monkeypatch, "sql", slice_version=2, **ref_flags)
        direct_snap = await _run_variant(conn, monkeypatch, "direct_multi", slice_version=2, **ref_flags)
        assert direct_snap == sql_snap
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_direct_historical_county_and_empty_po(monkeypatch):
    """Verify historical base/custom county fallback and invalid-only PO empty candidate parity."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if not stats_native.has_direct_native_methods(getattr(ptg2_address_canon, "NetworkStatsAggregator", None)):
        pytest.skip("direct NetworkStatsAggregator methods not compiled in installed wheel")
    conn = await asyncpg.connect(_test_dsn())
    try:
        sql_hist = await _run_variant(conn, monkeypatch, "sql", slice_version=2, include_county_col=False)
        direct_hist = await _run_variant(conn, monkeypatch, "direct_multi", slice_version=2, include_county_col=False)
        assert direct_hist == sql_hist
        assert any(entry[8] > 0 for entry in direct_hist[STATE_TABLE])

        cand_id = uuid4()
        schema_name = f"network_candidate_{cand_id.hex}"
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        try:
            await _seed_edge_case_refs(conn, schema_name)
            layout = await _seed_edge_case_layout(conn, schema_name, cand_id, slice_version=2)
            await conn.execute(f'TRUNCATE "{schema_name}".network_slice_ref')
            await conn.execute(f'DELETE FROM "{schema_name}".network_provider_only_evidence WHERE network_id <> 40')
            copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
            async with conn.transaction():
                receipt = await stats_mod.prepare_network_stats(conn, copy_target, layout)
            assert receipt["counts"]["summary_rows"] == 0
            assert receipt["counts"]["specialty_dim_rows"] > 0
        finally:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_direct_releases_ref_locks_and_retries(monkeypatch):
    """Verify shared reference locks release before office streaming and phased retries clean leftover stages."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if not stats_native.has_direct_native_methods(getattr(ptg2_address_canon, "NetworkStatsAggregator", None)):
        pytest.skip("direct NetworkStatsAggregator methods not compiled in installed wheel")
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    probe = await asyncpg.connect(dsn)
    cand_id = uuid4()
    schema_name = f"network_candidate_{cand_id.hex}"
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    try:
        await _seed_edge_case_refs(conn, schema_name)
        layout = await _seed_edge_case_layout(conn, schema_name, cand_id, slice_version=2)
        copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
        orig_offices = stats_native._stream_offices_and_dict
        orig_slice = stats_native._stream_slice_batch
        lock_checks: list[str] = []
        fail_flags = [True]

        async def _hooked_offices(c, s, lay, agg, has_col):
            # NUCC lock must already be released before office streaming begins.
            async with probe.transaction():
                await probe.execute(f'LOCK TABLE ONLY "{schema_name}".nucc_taxonomy IN ACCESS EXCLUSIVE MODE NOWAIT')
            lock_checks.append("nucc")
            if fail_flags[0]:
                fail_flags[0] = False
                raise RuntimeError("injected_mid_phase_failure")
            return await orig_offices(c, s, lay, agg, has_col)

        async def _hooked_slice(c, s, lay, agg, net_range):
            # All shared reference locks (NUCC, NPI, NPI taxonomy) must be released before batch aggregation.
            async with probe.transaction():
                for ref_tbl in ("nucc_taxonomy", "npi", "npi_taxonomy"):
                    await probe.execute(f'LOCK TABLE ONLY "{schema_name}".{ref_tbl} IN ACCESS EXCLUSIVE MODE NOWAIT')
            lock_checks.append("all_refs")
            return await orig_slice(c, s, lay, agg, net_range)

        monkeypatch.setattr(stats_native, "_stream_offices_and_dict", _hooked_offices)
        monkeypatch.setattr(stats_native, "_stream_slice_batch", _hooked_slice)
        with pytest.raises(RuntimeError, match="injected_mid_phase_failure"):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await stats_mod.prepare_network_stats(conn, copy_target, layout)

        # Direct phased retry must drop previously committed _stats_tax_map and succeed cleanly.
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            receipt = await stats_mod.prepare_network_stats(conn, copy_target, layout)
        assert lock_checks == ["nucc", "nucc", "all_refs"]
        assert receipt["counts"]["summary_rows"] == 4
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await probe.close()
        await conn.close()


def _build_state_and_fallback_rows(
    state_samples: list[str | None],
) -> tuple[list[tuple], list[tuple], list[int]]:
    """Build synthetic geo_search, office_dict, and office_id rows covering all states and fallbacks."""
    geo_records: list[tuple] = []
    dict_records: list[tuple] = []
    office_ids: list[int] = []
    for idx, raw_state in enumerate(state_samples, 1):
        loc_key = f"loc_state_{idx}"
        tax_codes = [101, 777, 777, 0] if idx == 1 else ([888] if idx == 2 else [101])
        geo_records.append(
            (
                loc_key,
                1000000001 + (idx % 4),
                None,
                UUID(int=idx),
                "practice",
                raw_state,
                "90001",
                "90001",
                "06037",
                tax_codes,
            )
        )
        dict_records.append((idx, loc_key))
        office_ids.append(idx)
    # Non-office rows (including NULL type) with unique fallback taxonomy codes must populate DIM_TABLE.
    geo_records.extend(
        [
            ("loc_null_type", 1000000001, None, UUID(int=9001), None, "CA", "90001", "90001", "06037", [999]),
            ("loc_mailing", 1000000002, None, UUID(int=9002), "mailing", "NY", "10001", "10001", "36061", [555, 888]),
        ]
    )
    return geo_records, dict_records, office_ids


async def _seed_state_and_fallback_candidate(
    conn: asyncpg.Connection, schema_name: str, cand_id: UUID, state_samples: list[str | None]
) -> None:
    """Seed one synthetic candidate with all US jurisdictions, invalid states, NULL types, and fallback codes."""
    ns = f'"{schema_name}"'
    await _seed_edge_case_refs(conn, schema_name)
    await conn.execute(
        f"""INSERT INTO {ns}.npi_taxonomy VALUES
            (1000000001, '777', '  y  '),
            (1000000002, '777', '\ty'),
            (1000000003, '888', 'Y'),
            (1000000004, '999', 'N')"""
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_geo_search (
            location_key text COLLATE "C" PRIMARY KEY,
            npi bigint, inferred_npi bigint, address_key uuid,
            type text, state_name text, zip5 text, postal_code text,
            county_fips text COLLATE "C", taxonomy_array integer[]
        )"""
    )
    geo_records, dict_records, office_ids = _build_state_and_fallback_rows(state_samples)
    geo_cols = (
        "location_key",
        "npi",
        "inferred_npi",
        "address_key",
        "type",
        "state_name",
        "zip5",
        "postal_code",
        "county_fips",
        "taxonomy_array",
    )
    await conn.copy_records_to_table(
        "network_geo_search", schema_name=schema_name, columns=geo_cols, records=geo_records
    )
    await conn.execute(f'CREATE TABLE {ns}.base_addr (location_key text COLLATE "C")')
    await conn.execute(
        f'CREATE TABLE {ns}.network_office_dict (office_id integer PRIMARY KEY, location_key text COLLATE "C" NOT NULL)'
    )
    await conn.copy_records_to_table(
        "network_office_dict", schema_name=schema_name, columns=("office_id", "location_key"), records=dict_records
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_slice_ref (
            network_id integer NOT NULL, office_bucket integer NOT NULL,
            artifact_candidate_id uuid NOT NULL, slice_id uuid NOT NULL,
            row_count integer NOT NULL, content_sha256 text NOT NULL,
            office_ids integer[] NOT NULL
        )"""
    )
    await conn.execute(
        f"INSERT INTO {ns}.network_slice_ref VALUES (10, 0, $1, $2, $3, 'a', $4)",
        cand_id,
        uuid4(),
        len(office_ids),
        office_ids,
    )


async def _run_state_and_fallback_case(
    conn: asyncpg.Connection, monkeypatch, mode: str, agg_cls, state_samples: list[str | None]
) -> dict[str, list[tuple]]:
    """Run stats preparation in one mode on a fresh state/fallback candidate and return all 5 tables."""
    cand_id = uuid4()
    schema_name = f"network_candidate_{cand_id.hex}"
    ns = f'"{schema_name}"'
    await conn.execute(f"CREATE SCHEMA {ns}")
    try:
        await _seed_state_and_fallback_candidate(conn, schema_name, cand_id, state_samples)
        layout = bind_compact_slice_contract(
            CompactNetworkLayout(
                CompactAddressRelation(schema_name, "network_slice_ref"),
                CompactAddressRelation(schema_name, "base_addr"),
                (CompactEdgeArtifact(str(cand_id), schema_name),),
                None,
            ),
            2,
        )
        copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
        with monkeypatch.context() as ctx:
            _configure_mode_patches(ctx, mode, agg_cls)
            if mode == "direct_single":

                def _forbid_extra_geo_scan(_geo_table: str) -> str:
                    raise AssertionError("single-pass v2 must not run separate geo taxonomy pre-scan")

                ctx.setattr(stats_native, "geo_distinct_taxonomy_codes_sql", _forbid_extra_geo_scan)
            async with conn.transaction():
                await stats_mod.prepare_network_stats(conn, copy_target, layout)
        return await _snapshot_all_five_stats_tables(conn, schema_name)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {ns} CASCADE")


@pytest.mark.asyncio
async def test_direct_single_pass_state_and_fallback_parity(monkeypatch):
    """Verify single-pass v2 matches SQL across all US states/territories, NULL types, and fallback codes."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    agg_cls = getattr(ptg2_address_canon, "NetworkStatsAggregator", None)
    if not stats_native.has_single_pass_native_methods(agg_cls):
        pytest.skip("single-pass NetworkStatsAggregator methods not compiled in installed wheel")
    state_samples = [
        *(f" {code.lower()} " for code in US_JURISDICTION_STATE_CODES),
        *(f"  {name.title()} " for name in sorted(_US_STATE_NAME_TO_CODE)),
        "",
        "   ",
        "\tCA",
        "CA\n",
        "ZZ",
        "ON",
        "AA",
        "FM",
        "New  York",
        "Californiá",
        None,
    ]
    conn = await asyncpg.connect(_test_dsn())
    try:
        sql_snap = await _run_state_and_fallback_case(conn, monkeypatch, "sql", agg_cls, state_samples)
        direct_snap = await _run_state_and_fallback_case(conn, monkeypatch, "direct_single", agg_cls, state_samples)
        assert direct_snap == sql_snap
        assert len(direct_snap[STATE_TABLE]) == len(US_JURISDICTION_STATE_CODES)
        dim_int_codes = {entry[4] for entry in direct_snap[DIM_TABLE] if entry[4] is not None}
        assert {555, 777, 888, 999}.issubset(dim_int_codes)
    finally:
        await conn.close()
