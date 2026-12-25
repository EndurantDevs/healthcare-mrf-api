# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity, two-tier NPI scoping, and fail-closed tests for incremental network_stats."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_compact_preparation as compact_prep
from process import network_geo_search as geo_mod
from process import network_phase_transactions as phases
from process import network_serving_read as serving_read
from process import network_stats as stats_mod
from process import network_stats_delta as stats_delta
from process import network_stats_native as stats_native
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_geo_search_delta import GeoDeltaPredecessorContext
from process.network_membership_copy import MembershipCopyTarget
from process.network_stats_contract import (
    DIM_TABLE,
    SPECIALTY_TABLE,
    STATE_SPECIALTY_TABLE,
    STATE_TABLE,
    STATS_TABLE_ORDER,
    SUMMARY_TABLE,
)

_DS_ID = str(UUID(int=11))
_SCH_ID = str(UUID(int=12))
_PROD_ID = str(UUID(int=13))
_DEFAULT_GENS_BY_KEY = {"unified_address": "ua-1", "em_provider_inputs": "em-1"}


@dataclass(frozen=True, slots=True)
class _CandSpec:
    """Test candidate specification for seeding a v2 network_stats candidate schema."""

    cand_id: UUID
    schema: str
    office_rows: tuple[tuple[object, ...], ...]
    dict_rows: tuple[tuple[int, str, list[int]], ...]
    slice_rows: tuple[tuple[int, int, str, list[int]], ...]
    po_rows: tuple[tuple[int, str, str], ...] = ()
    custom_rows: tuple[tuple[str, list[int] | None], ...] | None = None


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not set")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _snapshot_five_stats(conn: asyncpg.Connection, schema: str) -> dict[str, list[tuple]]:
    ns = f'"{schema}"'
    table_orders = (
        (DIM_TABLE, "specialty_id"),
        (SUMMARY_TABLE, "network_id"),
        (STATE_TABLE, "network_id, state_code"),
        (SPECIALTY_TABLE, "network_id, specialty_id"),
        (STATE_SPECIALTY_TABLE, "network_id, state_code, specialty_id"),
    )
    out_by_table: dict[str, list[tuple]] = {}
    for tbl, order_cols in table_orders:
        fetched = await conn.fetch(f"SELECT * FROM {ns}.{tbl} ORDER BY {order_cols}")
        out_by_table[tbl] = [tuple(entry.values()) for entry in fetched]
    return out_by_table


def _slice_sha(location_keys: list[str]) -> str:
    digest = hashlib.sha256()
    for loc_key in sorted(location_keys):
        encoded = loc_key.encode("utf-8")
        digest.update(len(encoded).to_bytes(4, "big"))
        digest.update(encoded)
    return digest.hexdigest()


async def _seed_npi_tables(conn: asyncpg.Connection, ns: str, *, with_npi_indexes: bool) -> None:
    pk_clause = "PRIMARY KEY" if with_npi_indexes else ""
    await conn.execute(f"CREATE TABLE {ns}.npi (npi bigint {pk_clause}, entity_type_code integer)")
    await conn.execute(
        f"""INSERT INTO {ns}.npi VALUES
            (1000000001, 1), (1000000002, 2), (1000000003, 1),
            (1000000004, 2), (1000000005, 1), (1000000006, 2)"""
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.npi_taxonomy (
            npi bigint, healthcare_provider_taxonomy_code text,
            healthcare_provider_primary_taxonomy_switch text
        )"""
    )
    await conn.execute(
        f"""INSERT INTO {ns}.npi_taxonomy VALUES
            (1000000001, ' 207Q00000X ', ' y '), (1000000001, '207R00000X', 'N'),
            (1000000002, '207R00000X', 'Y'), (1000000002, 'NULLINT00X', 'N'),
            (1000000003, '207Q00000X', 'Y'), (1000000004, '207R00000X', NULL),
            (1000000005, 'NULLINT00X', 'N'), (1000000005, '207Q00000X', 'Y'),
            (1000000006, '207R00000X', 'N')"""
    )
    if with_npi_indexes:
        await conn.execute(f"CREATE INDEX npi_tax_idx ON {ns}.npi_taxonomy (npi)")


async def _seed_refs(conn: asyncpg.Connection, ref_schema: str, *, with_npi_indexes: bool = True) -> None:
    """Seed NUCC, NPPES, generation markers, and base_addr tables in a test reference schema."""
    ns = f'"{ref_schema}"'
    await conn.execute(f"CREATE SCHEMA {ns}")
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
    await _seed_npi_tables(conn, ns, with_npi_indexes=with_npi_indexes)
    await conn.execute(
        f"""CREATE TABLE {ns}.npi_result_generation (
            origin_lineage_id uuid, origin_generation bigint, published_at timestamptz
        )"""
    )
    await conn.execute(
        f"INSERT INTO {ns}.npi_result_generation VALUES "
        "('00000000-0000-4000-8000-000000000099'::uuid, 10, '2026-12-01T00:00:00Z')"
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.reference_family_result_generation (
            importer_id text, origin_lineage_id uuid, origin_generation bigint, published_at timestamptz
        )"""
    )
    await conn.execute(
        f"""INSERT INTO {ns}.reference_family_result_generation VALUES
            ('nucc', '00000000-0000-4000-8000-000000000088'::uuid, 5, '2026-12-01T00:00:00Z'),
            ('tiger', '00000000-0000-4000-8000-000000000077'::uuid, 2, '2026-12-01T00:00:00Z')"""
    )
    await conn.execute(f'CREATE TABLE {ns}.base_addr (location_key text COLLATE "C" PRIMARY KEY)')


async def _seed_candidate_tables(conn: asyncpg.Connection, spec: _CandSpec) -> CompactAddressRelation | None:
    ns = f'"{spec.schema}"'
    await conn.execute(f"CREATE SCHEMA {ns}")
    await conn.execute(
        f"""CREATE TABLE {ns}.network_geo_search (
            location_key text COLLATE "C" NOT NULL, npi bigint, inferred_npi bigint, address_key uuid,
            type text, state_name text, zip5 text, postal_code text,
            county_fips text COLLATE "C", taxonomy_array integer[]
        )"""
    )
    await conn.executemany(
        f"INSERT INTO {ns}.network_geo_search VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        list(spec.office_rows),
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_office_dict (
            office_id integer PRIMARY KEY, location_key text COLLATE "C" NOT NULL, network_ids integer[] NOT NULL
        )"""
    )
    await conn.executemany(f"INSERT INTO {ns}.network_office_dict VALUES ($1,$2,$3)", list(spec.dict_rows))
    await conn.execute(
        f"CREATE UNIQUE INDEX network_office_dict_location_idx ON {ns}.network_office_dict (location_key)"
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_slice_ref (
            network_id integer NOT NULL, office_bucket integer NOT NULL,
            artifact_candidate_id uuid NOT NULL, slice_id uuid NOT NULL,
            row_count integer NOT NULL, content_sha256 text NOT NULL, office_ids integer[] NOT NULL,
            PRIMARY KEY (network_id, office_bucket)
        )"""
    )
    await conn.executemany(
        f"INSERT INTO {ns}.network_slice_ref VALUES ($1,$2,$3,$4,$5,$6,$7)",
        [(net, bkt, spec.cand_id, uuid4(), len(oids), sha, oids) for net, bkt, sha, oids in spec.slice_rows],
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_provider_only_evidence (
            network_id integer NOT NULL, provider_system text NOT NULL, provider_id text NOT NULL
        )"""
    )
    if spec.po_rows:
        await conn.executemany(f"INSERT INTO {ns}.network_provider_only_evidence VALUES ($1,$2,$3)", list(spec.po_rows))
    if spec.custom_rows is None:
        return None
    await conn.execute(
        f'CREATE TABLE {ns}.custom_addr (location_key text COLLATE "C" PRIMARY KEY, taxonomy_array integer[])'
    )
    await conn.executemany(f"INSERT INTO {ns}.custom_addr VALUES ($1,$2)", list(spec.custom_rows))
    return CompactAddressRelation(spec.schema, "custom_addr")


async def _seed_candidate(
    conn: asyncpg.Connection, spec: _CandSpec, ref_schema: str
) -> tuple[MembershipCopyTarget, CompactNetworkLayout]:
    """Create and populate one isolated v2 candidate schema and return its copy target and layout."""
    custom_rel = await _seed_candidate_tables(conn, spec)
    copy_target = MembershipCopyTarget(_DS_ID, _SCH_ID, _PROD_ID, str(spec.cand_id), spec.schema)
    layout = bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(spec.schema, "network_slice_ref"),
            CompactAddressRelation(ref_schema, "base_addr"),
            (CompactEdgeArtifact(str(spec.cand_id), spec.schema),),
            custom_rel,
        ),
        2,
        has_dict_network_ids=True,
    )
    return copy_target, layout


def _base_office_rows() -> tuple[tuple[object, ...], ...]:
    office_uuids = tuple(UUID(int=200 + idx) for idx in range(1, 6))
    return (
        ("lk1", 1000000001, None, office_uuids[0], "practice", "CA", "90001", None, "06037", [101]),
        ("lk2", 1000000002, None, office_uuids[1], "site", "NY", "10001", None, "36061", [102]),
        ("lk3", None, 1000000003, office_uuids[2], "primary", "TX", "75001", None, "48113", [101, 102]),
        ("lk4", 1000000004, None, office_uuids[3], "secondary", "FL", "33101", None, "12086", [102]),
        ("lk_bill", 1000000001, None, office_uuids[4], "billing", "CA", "90002", None, "06037", [101]),
    )


def _make_base_spec(*, id_shift: int = 0) -> _CandSpec:
    cid = uuid4()
    shift = id_shift
    return _CandSpec(
        cand_id=cid,
        schema=f"network_candidate_{cid.hex}",
        office_rows=_base_office_rows(),
        dict_rows=(
            (1 + shift, "lk1", [10, 20]),
            (2 + shift, "lk2", [10, 30]),
            (3 + shift, "lk3", [20, 30]),
            (4 + shift, "lk4", [40]),
            (5 + shift, "lk_bill", [25]),
        ),
        slice_rows=(
            (10, 0, _slice_sha(["lk1", "lk2"]), [1 + shift, 2 + shift]),
            (20, 0, _slice_sha(["lk1", "lk3"]), [1 + shift, 3 + shift]),
            (25, 0, _slice_sha(["lk_bill"]), [5 + shift]),
            (30, 0, _slice_sha(["lk2", "lk3"]), [2 + shift, 3 + shift]),
            (40, 0, _slice_sha(["lk4"]), [4 + shift]),
        ),
        po_rows=(
            (10, "npi", "1000000005"),
            (20, "npi", "001000000006"),
            (20, "npi", "INVALID_NPI"),
            (50, "npi", "1000000005"),
        ),
    )


def _doc_sha(document: dict[str, object]) -> str:
    return hashlib.sha256(
        json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()


def _address_artifact(ref_schema: str, *, gen_id: int = 1) -> dict[str, object]:
    authority_by_field: dict[str, object] = {
        "local_lineage_id": str(UUID(int=98)),
        "local_generation": gen_id,
        "origin_lineage_id": str(UUID(int=99)),
        "origin_generation": gen_id,
        "published_at": "2026-10-01T00:00:00.000000+00:00",
    }
    gen_sha = _doc_sha(authority_by_field)
    doc_by_field: dict[str, object] = {
        "contract": "network_address_artifact.postgres.v1",
        "revision": 2,
        "namespace": {"name": ref_schema},
        "table": {"schema_name": ref_schema, "table_name": "entity_address_unified"},
        "retained_table": {
            "schema_name": ref_schema,
            "table_name": f"entity_address_unified_retained_{gen_sha[:12]}",
        },
        "authority": authority_by_field,
        "generation_id": gen_sha,
        "alias_generation": 0,
    }
    doc_by_field["descriptor_sha256"] = _doc_sha(doc_by_field)
    return doc_by_field


async def _register_predecessor(
    conn: asyncpg.Connection,
    ctrl_schema: str,
    spec: _CandSpec,
    stats_receipt: dict[str, object],
    extras_by_key: dict[str, object],
    address_artifact: dict[str, object],
    *,
    override_serving_by_key: dict[str, object] | None = None,
) -> None:
    ns = f'"{ctrl_schema}"'
    await conn.execute(f"CREATE SCHEMA IF NOT EXISTS {ns}")
    await conn.execute(
        f"""CREATE TABLE IF NOT EXISTS {ns}.network_membership_candidate (
            dataset_id uuid NOT NULL, schema_id uuid NOT NULL, producer_id uuid NOT NULL,
            candidate_id uuid PRIMARY KEY, schema_name text NOT NULL, state text NOT NULL,
            source_generations jsonb, validation_json jsonb
        )"""
    )
    serving_by_key: dict[str, object] = {
        "slice_contract_version": 2,
        "office_dict_network_ids": True,
        "address_artifact": address_artifact,
        "edge_artifacts": [{"candidate_id": str(spec.cand_id), "schema_name": spec.schema}],
        "network_stats": stats_receipt,
        **extras_by_key,
    }
    if override_serving_by_key:
        serving_by_key.update(override_serving_by_key)
    await conn.execute(
        f"""INSERT INTO {ns}.network_membership_candidate VALUES ($1,$2,$3,$4,$5,'published',$6::jsonb,$7::jsonb)
            ON CONFLICT (candidate_id) DO UPDATE SET validation_json = EXCLUDED.validation_json""",
        UUID(_DS_ID),
        UUID(_SCH_ID),
        UUID(_PROD_ID),
        spec.cand_id,
        spec.schema,
        json.dumps(_DEFAULT_GENS_BY_KEY),
        json.dumps({"serving_readiness": serving_by_key}),
    )


@asynccontextmanager
async def _stats_delta_env(dsn: str, *, with_npi_indexes: bool = True):
    conn = await asyncpg.connect(dsn)
    tag = uuid4().hex[:8]
    ref_schema = f"stats_d_ref_{tag}"
    ctrl_schema = f"stats_d_ctrl_{tag}"
    schema_names = [ref_schema, ctrl_schema]
    try:
        await _seed_refs(conn, ref_schema, with_npi_indexes=with_npi_indexes)
        yield conn, ref_schema, ctrl_schema, schema_names
    finally:
        for schema in reversed(schema_names):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _build_stats(
    conn: asyncpg.Connection,
    copy_target: MembershipCopyTarget,
    layout: CompactNetworkLayout,
    *,
    ctx: GeoDeltaPredecessorContext | None = None,
    extras_by_key: dict[str, object] | None = None,
) -> dict[str, object]:
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        return await stats_mod.prepare_network_stats(
            conn, copy_target, layout, predecessor_context=ctx, readiness_extras=extras_by_key
        )


def _patch_manifest(monkeypatch, pred_spec: _CandSpec):
    async def _fake_resolve(_conn, *, generation_id, control_schema):
        return SimpleNamespace(candidate_id=str(pred_spec.cand_id), schema_name=pred_spec.schema)

    monkeypatch.setattr(serving_read, "resolve_network_serving_manifest", _fake_resolve)


@pytest.mark.asyncio
async def test_stats_delta_zero_dirty_and_office_id_renumbering_parity(monkeypatch):
    """Verify zero-dirty carry-forward survives full office_id renumbering with exact 5-table parity."""
    dsn = _test_dsn()
    async with _stats_delta_env(dsn) as (conn, ref_schema, ctrl_schema, schema_names):
        pred_spec = _make_base_spec(id_shift=0)
        curr_spec = _make_base_spec(id_shift=100)
        full_spec = _make_base_spec(id_shift=200)
        schema_names.extend([pred_spec.schema, curr_spec.schema, full_spec.schema])
        pred_target, pred_layout = await _seed_candidate(conn, pred_spec, ref_schema)
        curr_target, curr_layout = await _seed_candidate(conn, curr_spec, ref_schema)
        full_target, full_layout = await _seed_candidate(conn, full_spec, ref_schema)

        pred_extras_by_key: dict[str, object] = {}
        pred_receipt = await _build_stats(conn, pred_target, pred_layout, extras_by_key=pred_extras_by_key)
        assert pred_extras_by_key["network_stats_delta_chain_depth"] == 0
        artifact = _address_artifact(ref_schema)
        await _register_predecessor(conn, ctrl_schema, pred_spec, pred_receipt, pred_extras_by_key, artifact)
        _patch_manifest(monkeypatch, pred_spec)

        ctx = GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact, ctrl_schema)
        delta_extras_by_key: dict[str, object] = {}
        await _build_stats(conn, curr_target, curr_layout, ctx=ctx, extras_by_key=delta_extras_by_key)
        await _build_stats(conn, full_target, full_layout)
        assert delta_extras_by_key["network_stats_delta_chain_depth"] == 1
        assert await _snapshot_five_stats(conn, curr_spec.schema) == await _snapshot_five_stats(conn, full_spec.schema)


def _mutated_candidate_spec(cid: UUID) -> _CandSpec:
    mutated_offices = list(_base_office_rows())
    mutated_offices[1] = ("lk2", 1000000002, None, UUID(int=202), "site", "WA", "98101", None, "53033", [101])
    # Remove deleted network 40's exclusive office lk4 from network_geo_search too.
    mutated_offices = [office for office in mutated_offices if office[0] != "lk4"]
    return _CandSpec(
        cand_id=cid,
        schema=f"network_candidate_{cid.hex}",
        office_rows=tuple(mutated_offices),
        dict_rows=(
            (11, "lk1", [10, 20, 60]),
            (12, "lk2", [10, 30]),
            (13, "lk3", [20, 30]),
            (15, "lk_bill", [25]),
        ),
        slice_rows=(
            (10, 0, _slice_sha(["lk1", "lk2"]), [11, 12]),
            (20, 0, _slice_sha(["lk1", "lk3"]), [11, 13]),
            (25, 0, _slice_sha(["lk_bill"]), [15]),
            (30, 0, _slice_sha(["lk2", "lk3"]), [12, 13]),
            (60, 0, _slice_sha(["lk1"]), [11]),
        ),
        po_rows=(
            (10, "npi", "1000000005"),
            (20, "npi", "1000000006"),
            (20, "npi", "1000000004"),
            (70, "npi", "1000000006"),
        ),
        custom_rows=(("lk2", [101]),),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("edge_budget", [125_000_000, 1])
async def test_stats_delta_single_and_multibatch_add_delete_po_custom_parity(monkeypatch, edge_budget: int):
    """Verify single- and multi-batch deltas across office, billing, add/delete, PO, and custom overrides."""
    dsn = _test_dsn()
    async with _stats_delta_env(dsn) as (conn, ref_schema, ctrl_schema, schema_names):
        pred_spec = _make_base_spec(id_shift=0)
        curr_spec = _mutated_candidate_spec(uuid4())
        full_spec = _mutated_candidate_spec(uuid4())
        schema_names.extend([pred_spec.schema, curr_spec.schema, full_spec.schema])
        pred_target, pred_layout = await _seed_candidate(conn, pred_spec, ref_schema)
        curr_target, curr_layout = await _seed_candidate(conn, curr_spec, ref_schema)
        full_target, full_layout = await _seed_candidate(conn, full_spec, ref_schema)

        pred_extras_by_key: dict[str, object] = {}
        pred_receipt = await _build_stats(conn, pred_target, pred_layout, extras_by_key=pred_extras_by_key)
        artifact = _address_artifact(ref_schema)
        await _register_predecessor(conn, ctrl_schema, pred_spec, pred_receipt, pred_extras_by_key, artifact)
        _patch_manifest(monkeypatch, pred_spec)
        monkeypatch.setattr(stats_mod, "_NATIVE_BATCH_EDGE_BUDGET", edge_budget)

        ctx = GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact, ctrl_schema)
        delta_extras_by_key: dict[str, object] = {}
        await _build_stats(conn, curr_target, curr_layout, ctx=ctx, extras_by_key=delta_extras_by_key)
        await _build_stats(conn, full_target, full_layout)
        assert delta_extras_by_key["network_stats_delta_chain_depth"] == 1
        assert await _snapshot_five_stats(conn, curr_spec.schema) == await _snapshot_five_stats(conn, full_spec.schema)


@pytest.mark.asyncio
@pytest.mark.parametrize("with_npi_indexes", [True, False])
async def test_two_tier_npi_enrichment_modes_match_sql_baseline(monkeypatch, caplog, with_npi_indexes: bool):
    """Verify Tier 1 PK probe, Tier 2 primary-only + PO non-primary split, and unindexed scan match SQL."""
    dsn = _test_dsn()
    async with _stats_delta_env(dsn, with_npi_indexes=with_npi_indexes) as (conn, ref_schema, _ctrl, schema_names):
        spec_sql, spec_t1, spec_t2 = _make_base_spec(), _make_base_spec(), _make_base_spec()
        schema_names.extend([spec_sql.schema, spec_t1.schema, spec_t2.schema])
        target_sql, layout_sql = await _seed_candidate(conn, spec_sql, ref_schema)
        target_t1, layout_t1 = await _seed_candidate(conn, spec_t1, ref_schema)
        target_t2, layout_t2 = await _seed_candidate(conn, spec_t2, ref_schema)

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(stats_mod, "_select_native_stats_aggregator", lambda _c: None)
            await _build_stats(conn, target_sql, layout_sql)
        sql_snap = await _snapshot_five_stats(conn, spec_sql.schema)

        with caplog.at_level(logging.INFO):
            await _build_stats(conn, target_t1, layout_t1)
        expected_t1_flag = "pk_probe=1" if with_npi_indexes else "pk_probe=0"
        assert any("label='stats_ref_stream'" in msg and expected_t1_flag in msg for msg in caplog.messages)
        assert await _snapshot_five_stats(conn, spec_t1.schema) == sql_snap

        caplog.clear()
        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(stats_native, "_NPI_PK_PROBE_MAX_NPIS", 2)
            with caplog.at_level(logging.INFO):
                await _build_stats(conn, target_t2, layout_t2)
        expected_t2_flag = "primary_split=1" if with_npi_indexes else "primary_split=0"
        assert any("label='stats_ref_stream'" in msg and expected_t2_flag in msg for msg in caplog.messages)
        assert await _snapshot_five_stats(conn, spec_t2.schema) == sql_snap


def _spec_for_fallback_scenario(scenario: str) -> _CandSpec:
    base_spec = _make_base_spec(id_shift=50)
    if scenario == "dirty_unknown_taxonomy":
        offices = list(base_spec.office_rows)
        offices[0] = ("lk1", 1000000001, None, UUID(int=201), "practice", "CA", "90001", None, "06037", [101, 777])
        slices = list(base_spec.slice_rows)
        slices[0] = (10, 0, "mutated_sha", [51, 52])
        return _CandSpec(
            base_spec.cand_id, base_spec.schema, tuple(offices), base_spec.dict_rows, tuple(slices), base_spec.po_rows
        )
    if scenario == "orphan_unknown_taxonomy":
        offices = [
            *base_spec.office_rows,
            ("lk_orphan", 1000000001, None, UUID(int=299), "practice", "CA", "90001", None, "06037", [888]),
        ]
        return _CandSpec(
            base_spec.cand_id,
            base_spec.schema,
            tuple(offices),
            base_spec.dict_rows,
            base_spec.slice_rows,
            base_spec.po_rows,
        )
    if scenario in ("npi_rotated_during_delta", "npi_presence_drifted_during_delta", "ratio_bailout"):
        slices = list(base_spec.slice_rows)
        slices[0] = (10, 0, "mutated_sha", [51, 52])
        return _CandSpec(
            base_spec.cand_id,
            base_spec.schema,
            base_spec.office_rows,
            base_spec.dict_rows,
            tuple(slices),
            base_spec.po_rows,
        )
    if scenario == "pred_po_table_dropped":
        po_rows = tuple(entry for entry in base_spec.po_rows if entry != (10, "npi", "1000000005"))
        return _CandSpec(
            base_spec.cand_id,
            base_spec.schema,
            base_spec.office_rows,
            base_spec.dict_rows,
            base_spec.slice_rows,
            po_rows,
        )
    return base_spec


def _patch_rotating_npi_read(monkeypatch) -> None:
    orig_read = stats_delta._read_npi_generation_key
    call_counts = [0]

    async def _rotating_read(conn, tbl):
        call_counts[0] += 1
        generation_by_key = await orig_read(conn, tbl)
        if call_counts[0] >= 2 and isinstance(generation_by_key, dict):
            return {**generation_by_key, "origin_generation": int(generation_by_key["origin_generation"]) + 1}
        return generation_by_key

    monkeypatch.setattr(stats_delta, "_read_npi_generation_key", _rotating_read)


def _patch_drifting_npi_resolver(monkeypatch) -> None:
    orig_resolve = stats_mod._resolve_reference_relation
    npi_calls = [0]

    async def _drifting_resolve(conn, lay, table_name):
        if table_name != "npi":
            return await orig_resolve(conn, lay, table_name)
        npi_calls[0] += 1
        return None if npi_calls[0] == 2 else await orig_resolve(conn, lay, table_name)

    monkeypatch.setattr(stats_mod, "_resolve_reference_relation", _drifting_resolve)


async def _inject_fallback_trigger(
    conn: asyncpg.Connection, monkeypatch, ref_schema: str, pred_schema: str, scenario: str
) -> None:
    sql_by_scenario = {
        "npi_generation_changed": f'UPDATE "{ref_schema}".npi_result_generation SET origin_generation = 11',
        "nucc_generation_changed": (
            f'UPDATE "{ref_schema}".reference_family_result_generation '
            "SET origin_generation = 6 WHERE importer_id = 'nucc'"
        ),
        "pred_relation_dropped": f'DROP TABLE "{pred_schema}".{SUMMARY_TABLE}',
        "pred_po_table_dropped": f'DROP TABLE "{pred_schema}".network_provider_only_evidence',
    }
    if scenario in sql_by_scenario:
        await conn.execute(sql_by_scenario[scenario])
        return
    if scenario == "ratio_bailout":
        monkeypatch.setattr(stats_delta, "_DIRTY_EDGE_BAILOUT_FLOOR", 0)
        monkeypatch.setattr(stats_delta, "_DIRTY_EDGE_BAILOUT_RATIO", 0.01)
        return
    if scenario == "npi_rotated_during_delta":
        _patch_rotating_npi_read(monkeypatch)
        return
    if scenario == "npi_presence_drifted_during_delta":
        _patch_drifting_npi_resolver(monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario",
    [
        "address_artifact_changed",
        "unified_address_changed",
        "npi_generation_changed",
        "npi_rotated_during_delta",
        "npi_presence_drifted_during_delta",
        "nucc_generation_changed",
        "depth_limit_reached",
        "ratio_bailout",
        "dirty_unknown_taxonomy",
        "orphan_unknown_taxonomy",
        "pred_relation_dropped",
        "pred_po_table_dropped",
    ],
)
async def test_stats_delta_fail_closed_fallbacks_produce_exact_parity(monkeypatch, scenario: str):
    """Verify every invalidation or mutation gate fails closed to depth=0 with exact full-build parity."""
    dsn = _test_dsn()
    async with _stats_delta_env(dsn) as (conn, ref_schema, ctrl_schema, schema_names):
        pred_spec = _make_base_spec(id_shift=0)
        curr_spec = _spec_for_fallback_scenario(scenario)
        full_cid = uuid4()
        full_spec = _CandSpec(
            full_cid,
            f"network_candidate_{full_cid.hex}",
            curr_spec.office_rows,
            curr_spec.dict_rows,
            curr_spec.slice_rows,
            curr_spec.po_rows,
        )
        schema_names.extend([pred_spec.schema, curr_spec.schema, full_spec.schema])
        pred_target, pred_layout = await _seed_candidate(conn, pred_spec, ref_schema)
        curr_target, curr_layout = await _seed_candidate(conn, curr_spec, ref_schema)
        full_target, full_layout = await _seed_candidate(conn, full_spec, ref_schema)

        pred_extras_by_key: dict[str, object] = {}
        pred_receipt = await _build_stats(conn, pred_target, pred_layout, extras_by_key=pred_extras_by_key)
        if scenario == "depth_limit_reached":
            pred_extras_by_key["network_stats_delta_chain_depth"] = stats_delta.STATS_DELTA_CHAIN_MAX_DEPTH
        pred_artifact = _address_artifact(ref_schema, gen_id=1)
        await _register_predecessor(conn, ctrl_schema, pred_spec, pred_receipt, pred_extras_by_key, pred_artifact)
        _patch_manifest(monkeypatch, pred_spec)
        await _inject_fallback_trigger(conn, monkeypatch, ref_schema, pred_spec.schema, scenario)

        curr_artifact = _address_artifact(ref_schema, gen_id=2 if scenario == "address_artifact_changed" else 1)
        curr_gens = (
            {"unified_address": "ua-2", "em_provider_inputs": "em-1"}
            if scenario == "unified_address_changed"
            else _DEFAULT_GENS_BY_KEY
        )
        ctx = GeoDeltaPredecessorContext(1, curr_gens, curr_artifact, ctrl_schema)
        delta_extras_by_key: dict[str, object] = {}
        await _build_stats(conn, curr_target, curr_layout, ctx=ctx, extras_by_key=delta_extras_by_key)
        await _build_stats(conn, full_target, full_layout)
        assert delta_extras_by_key["network_stats_delta_chain_depth"] == 0
        assert await _snapshot_five_stats(conn, curr_spec.schema) == await _snapshot_five_stats(conn, full_spec.schema)


def _legacy_geo_receipt_override(
    pred_spec: _CandSpec, ref_schema: str, pred_extras_by_key: dict[str, object]
) -> dict[str, object]:
    geo_doc_by_field: dict[str, object] = {
        "contract": geo_mod.CONTRACT,
        "scope": {
            "dataset_id": _DS_ID,
            "schema_id": _SCH_ID,
            "producer_id": _PROD_ID,
            "candidate_id": str(pred_spec.cand_id),
            "schema_name": pred_spec.schema,
        },
        "table_name": geo_mod.TABLE,
        "row_count": 5,
        "sources": {
            "base": {"schema_name": ref_schema, "table_name": "base_addr"},
            "custom": None,
            "ref_map": {"schema_name": pred_spec.schema, "table_name": "network_slice_ref"},
            "artifacts": [{"candidate_id": str(pred_spec.cand_id), "schema_name": pred_spec.schema}],
        },
        "indexes": [
            {"name": "network_geo_search_pkey", "definition": "CREATE UNIQUE INDEX x ON y (location_key)"},
            {"name": "network_geo_search_gn", "definition": "CREATE INDEX z ON y USING gist (geo)"},
        ],
        "provider_facts_populated": True,
        "npi_input": pred_extras_by_key["network_stats_npi_input"],
    }
    geo_doc_by_field["sha256"] = geo_mod._digest(geo_doc_by_field)
    return {
        "geo_search": geo_doc_by_field,
        "geo_search_ref_generations": {
            **pred_extras_by_key["network_stats_ref_generations"],
            "tiger": ["00000000-0000-4000-8000-000000000077", 2, "2026-12-01 00:00:00+00"],
        },
    }


@pytest.mark.asyncio
async def test_stats_delta_bootstraps_from_legacy_geo_receipt_and_ignores_tiger_bump(monkeypatch):
    """Verify legacy predecessors without network_stats_* extras bootstrap cleanly and ignore tiger bumps."""
    dsn = _test_dsn()
    async with _stats_delta_env(dsn) as (conn, ref_schema, ctrl_schema, schema_names):
        pred_spec = _make_base_spec(id_shift=0)
        curr_spec = _make_base_spec(id_shift=10)
        schema_names.extend([pred_spec.schema, curr_spec.schema])
        pred_target, pred_layout = await _seed_candidate(conn, pred_spec, ref_schema)
        curr_target, curr_layout = await _seed_candidate(conn, curr_spec, ref_schema)

        pred_extras_by_key: dict[str, object] = {}
        pred_receipt = await _build_stats(conn, pred_target, pred_layout, extras_by_key=pred_extras_by_key)
        artifact = _address_artifact(ref_schema)
        legacy_override_by_key = _legacy_geo_receipt_override(pred_spec, ref_schema, pred_extras_by_key)
        await _register_predecessor(
            conn, ctrl_schema, pred_spec, pred_receipt, {}, artifact, override_serving_by_key=legacy_override_by_key
        )
        _patch_manifest(monkeypatch, pred_spec)
        await conn.execute(
            f"""UPDATE "{ref_schema}".reference_family_result_generation
                SET origin_generation = 99 WHERE importer_id = 'tiger'"""
        )
        ctx = GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact, ctrl_schema)
        delta_extras_by_key: dict[str, object] = {}
        await _build_stats(conn, curr_target, curr_layout, ctx=ctx, extras_by_key=delta_extras_by_key)
        assert delta_extras_by_key["network_stats_delta_chain_depth"] == 1
        assert await _snapshot_five_stats(conn, curr_spec.schema) == await _snapshot_five_stats(conn, pred_spec.schema)


async def _insert_overlap_predecessor_row(
    conn: asyncpg.Connection,
    ctrl_schema: str,
    copy_target: MembershipCopyTarget,
    pred_cid: UUID,
    pred_schema: str,
    serving_by_key: dict[str, object],
) -> None:
    await conn.execute(
        f"""CREATE TABLE IF NOT EXISTS "{ctrl_schema}".network_membership_candidate (
            dataset_id uuid NOT NULL, schema_id uuid NOT NULL, producer_id uuid NOT NULL,
            candidate_id uuid PRIMARY KEY, schema_name text NOT NULL, state text NOT NULL,
            source_generations jsonb, validation_json jsonb
        )"""
    )
    await conn.execute(
        f"""INSERT INTO "{ctrl_schema}".network_membership_candidate
            VALUES ($1,$2,$3,$4,$5,'published',$6::jsonb,$7::jsonb)""",
        UUID(copy_target.dataset_id),
        UUID(copy_target.schema_id),
        UUID(copy_target.producer_id),
        pred_cid,
        pred_schema,
        json.dumps(_DEFAULT_GENS_BY_KEY),
        json.dumps({"serving_readiness": serving_by_key}),
    )


async def _clone_and_register_overlap_predecessor(
    conn: asyncpg.Connection, fx, copy_target: MembershipCopyTarget, offices, artifact: dict[str, object]
) -> tuple[UUID, str]:
    """Clone current candidate tables into a published predecessor schema for overlapped delta testing."""
    pred_cid = uuid4()
    pred_schema = f"network_candidate_{pred_cid.hex}"
    await conn.execute(
        f'ALTER TABLE "{fx.cand_schema}".network_slice_ref '
        "ADD COLUMN IF NOT EXISTS content_sha256 text NOT NULL DEFAULT 'overlap_sha_v2'"
    )
    await conn.execute(f'CREATE SCHEMA "{pred_schema}"')
    for tbl in ("network_geo_search", "network_office_dict", "network_slice_ref", *STATS_TABLE_ORDER):
        await conn.execute(f'CREATE TABLE "{pred_schema}".{tbl} AS SELECT * FROM "{fx.cand_schema}".{tbl}')
    pred_target = MembershipCopyTarget(
        copy_target.dataset_id, copy_target.schema_id, copy_target.producer_id, str(pred_cid), pred_schema
    )
    pred_layout = bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(pred_schema, "network_slice_ref"),
            offices.physical_base,
            (CompactEdgeArtifact(str(pred_cid), pred_schema),),
            None,
        ),
        2,
        has_dict_network_ids=True,
    )
    pred_extras_by_key: dict[str, object] = {}
    pred_stats_receipt = await _build_stats(conn, pred_target, pred_layout, extras_by_key=pred_extras_by_key)
    serving_by_key = {
        "slice_contract_version": 2,
        "office_dict_network_ids": True,
        "address_artifact": artifact,
        "edge_artifacts": [{"candidate_id": str(pred_cid), "schema_name": pred_schema}],
        "network_stats": pred_stats_receipt,
        **pred_extras_by_key,
    }
    await _insert_overlap_predecessor_row(conn, fx.ctrl_schema, copy_target, pred_cid, pred_schema, serving_by_key)
    return pred_cid, pred_schema


async def _seed_overlap_ref_generations(conn: asyncpg.Connection, base_schema: str) -> None:
    await conn.execute(
        f"""CREATE TABLE "{base_schema}".npi_result_generation (
                origin_lineage_id uuid, origin_generation bigint, published_at timestamptz
            );
            INSERT INTO "{base_schema}".npi_result_generation VALUES
                ('00000000-0000-4000-8000-000000000099'::uuid, 10, '2026-12-01T00:00:00Z');
            CREATE TABLE "{base_schema}".reference_family_result_generation (
                importer_id text, origin_lineage_id uuid, origin_generation bigint, published_at timestamptz
            );
            INSERT INTO "{base_schema}".reference_family_result_generation VALUES
                ('nucc', '00000000-0000-4000-8000-000000000088'::uuid, 5, '2026-12-01T00:00:00Z');"""
    )


def _install_finalize_tracker(monkeypatch, pool_metrics_by_name: dict[str, int]) -> tuple[list[bool], list[int]]:
    orig_finalize = stats_mod.finalize_network_stats
    prebuilt_flags: list[bool] = []
    opened_counts: list[int] = []

    async def _tracked_finalize(connection, target, layout, *, is_overlapped=False, has_prebuilt_indexes=False):
        prebuilt_flags.append(has_prebuilt_indexes)
        opened_counts.append(pool_metrics_by_name["opened"])
        return await orig_finalize(
            connection, target, layout, is_overlapped=is_overlapped, has_prebuilt_indexes=has_prebuilt_indexes
        )

    monkeypatch.setattr(stats_mod, "finalize_network_stats", _tracked_finalize)
    return prebuilt_flags, opened_counts


async def _prepare_overlap_baseline_and_predecessor(
    conn: asyncpg.Connection, monkeypatch, fx, overlap_inputs, artifact: dict[str, object]
) -> tuple[dict[str, object], dict[str, tuple[int, str]], UUID, str]:
    copy_target, offices, slices, candidate_by_field = overlap_inputs

    async def _fake_artifacts(*_args, **_kwargs):
        return [{"candidate_id": fx.cand_id, "schema_name": fx.cand_schema}]

    monkeypatch.setattr(compact_prep, "capture_compact_edge_artifacts", _fake_artifacts)
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        _, _seq_geo, seq_stats = await compact_prep._prepare_address_search(
            conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field, address_artifact=artifact
        )
    seq_stats_snap = await _snapshot_five_stats(conn, fx.cand_schema)
    pred_cid, pred_schema = await _clone_and_register_overlap_predecessor(conn, fx, copy_target, offices, artifact)
    return seq_stats, seq_stats_snap, pred_cid, pred_schema


@pytest.mark.asyncio
async def test_stats_delta_overlapped_reuses_single_geo_pool(monkeypatch):
    """Verify overlapped incremental stats activates delta at depth=1, reuses one pool, and prebuilds indexes."""
    from tests.test_network_geo_gist_siglen_and_stats_index_overlap_postgres import _tracked_overlap_pool_factory
    from tests.test_network_publication_parallel_and_memory_postgres import (
        _independent_overlap_inputs,
        _seed_network_stats_reference_tables,
        _wave_fixture,
    )

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        await _seed_overlap_ref_generations(conn, fx.base_schema)
        overlap_inputs = _independent_overlap_inputs(fx)
        copy_target, offices, slices, candidate_by_field = overlap_inputs
        artifact = _address_artifact(fx.base_schema)
        pred_schema: str | None = None
        try:
            seq_stats, seq_stats_snap, pred_cid, pred_schema = await _prepare_overlap_baseline_and_predecessor(
                conn, monkeypatch, fx, overlap_inputs, artifact
            )
            _patch_manifest(monkeypatch, SimpleNamespace(cand_id=pred_cid, schema=pred_schema))
            delta_candidate_by_field = {
                **candidate_by_field,
                "expected_head": 1,
                "source_generations": {**candidate_by_field["source_generations"], **_DEFAULT_GENS_BY_KEY},
            }
            pool_factory, pool_metrics_by_name = _tracked_overlap_pool_factory(dsn)
            prebuilt_flags, opened_counts = _install_finalize_tracker(monkeypatch, pool_metrics_by_name)
            delta_extras_by_key: dict[str, object] = {}
            with phases.network_worker_pool_factory(pool_factory):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    _, par_geo, par_stats = await compact_prep._prepare_address_search(
                        conn,
                        copy_target,
                        offices,
                        slices,
                        fx.ctrl_schema,
                        candidate=delta_candidate_by_field,
                        address_artifact=artifact,
                        geo_readiness_extras=delta_extras_by_key,
                    )
            assert prebuilt_flags == [True] and pool_metrics_by_name["peak"] == 1
            assert pool_metrics_by_name["opened"] == opened_counts[0]
            assert delta_extras_by_key["network_stats_delta_chain_depth"] == 1
            assert par_geo is not None and par_stats is not None and par_stats["sha256"] == seq_stats["sha256"]
            assert await _snapshot_five_stats(conn, fx.cand_schema) == seq_stats_snap
        finally:
            if pred_schema is not None:
                await conn.execute(f'DROP SCHEMA IF EXISTS "{pred_schema}" CASCADE')
