# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic PostgreSQL proof for per-network generation carry-forward, catalog retention, and speed."""

from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from db.registry_fhir_catalog import table_sql
from process import registry_fhir_catalog_validation as catalog_validation
from process.network_address_projection import PinnedAddressSource
from process.network_compact_layout import CompactAddressRelation
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_SET_DICT_TABLE,
    copy_factored_sets_to_temp,
    create_factored_stage_tables,
)
from process.network_fhir_typed_mapping import BINDING_COLUMNS
from process.network_provider_only_projection import TABLE_NAME as PO_TABLE
from process.network_stats_contract import SUMMARY_TABLE as STATS_SUMMARY_TABLE
from process.registry_network_preservation import (
    apply_network_generation_preservation,
    drop_network_preservation_stage,
    fill_network_preservation_addresses,
    preserve_disappeared_catalog_networks,
)
from process.registry_network_preservation_policy import (
    SUMMARY_KEY,
    NetworkPreservationPolicy,
    network_preservation_sha256,
)
from process.registry_source_recipe_composition import RegistrySourceRecipeStage
from process.registry_source_selection_receipt import _registered_source_rows
from process.registry_typed_source_stage import TypedOfficeMatches


def _test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _loc_key(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


def _office_uuid(label: str) -> UUID:
    return UUID(hashlib.md5(label.encode()).hexdigest())


async def _create_control_schema(connection, control_schema: str, *, archived_ids: tuple[int, ...] = ()) -> None:
    await connection.execute(f'CREATE SCHEMA "{control_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_candidate(
          candidate_id uuid PRIMARY KEY,
          schema_name text NOT NULL,
          source_generations jsonb NOT NULL DEFAULT '{{}}'::jsonb,
          validation_json jsonb NOT NULL DEFAULT '{{}}'::jsonb
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".registry_approved_record(
          approved_revision bigint NOT NULL,
          record_kind text NOT NULL,
          record_key text NOT NULL,
          record_revision bigint NOT NULL DEFAULT 1,
          record_json jsonb NOT NULL,
          PRIMARY KEY (approved_revision, record_kind, record_key)
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".registry_fhir_catalog_snapshot(
          metadata_generation text PRIMARY KEY,
          schema_name text NOT NULL,
          published_at timestamptz,
          custody_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
          accounting_json jsonb NOT NULL DEFAULT '{{}}'::jsonb
        )"""
    )
    await connection.execute(
        f'CREATE TABLE "{control_schema}".network_registry_identity(network_id integer PRIMARY KEY)'
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".retained_addresses(
          location_key varchar(64) PRIMARY KEY,
          entity_type text NOT NULL,
          entity_id text NOT NULL,
          postal_address text
        )"""
    )
    for archived_id in archived_ids:
        await connection.execute(
            f'INSERT INTO "{control_schema}".registry_approved_record(approved_revision, record_kind, record_key, record_json) '
            "VALUES (1, 'network', $1, '{\"archived\":true}'::jsonb)",
            str(archived_id),
        )


async def _create_factored_predecessor_tables(connection, prev_schema: str) -> None:
    await connection.execute(f'CREATE SCHEMA "{prev_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".{FACTORED_SET_DICT_TABLE}(
          network_set_id integer PRIMARY KEY, network_ids integer[] NOT NULL
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".{FACTORED_MEMBERSHIP_TABLE}(
          provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
          network_set_id integer NOT NULL, membership_rows integer NOT NULL,
          PRIMARY KEY (provider_system, provider_id, location_id, network_set_id)
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".provider_location_binding(
          provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
          location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL,
          PRIMARY KEY (provider_system, provider_id, location_id)
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".{PO_TABLE}(
          network_id integer NOT NULL, provider_system text NOT NULL,
          provider_id text NOT NULL, evidence_id text NOT NULL,
          PRIMARY KEY (network_id, provider_system, provider_id, evidence_id)
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".{STATS_SUMMARY_TABLE}(
          network_id integer PRIMARY KEY, total_npi_count integer NOT NULL,
          office_npi_count integer NOT NULL, provider_only_npi_count integer NOT NULL,
          unique_location_count integer NOT NULL
        )"""
    )


def _pack_factored_records(office_entries):
    set_id_by_key: dict[tuple[int, ...], int] = {}
    mem_tuples = []
    seen_offices: set[tuple[str, str, UUID]] = set()
    binding_tuples = []
    for prov_sys, prov_id, loc_id, net_ids, row_count, lkey in office_entries:
        sorted_net_ids = tuple(sorted(net_ids))
        set_id = set_id_by_key.get(sorted_net_ids)
        if set_id is None:
            set_id = len(set_id_by_key) + 1
            set_id_by_key[sorted_net_ids] = set_id
        mem_tuples.append((prov_sys, prov_id, loc_id, set_id, row_count))
        office_key = (prov_sys, prov_id, loc_id)
        if office_key not in seen_offices:
            seen_offices.add(office_key)
            binding_tuples.append((prov_sys, prov_id, loc_id, lkey, prov_sys, prov_id))
    dict_tuples = [(set_id, list(net_key)) for net_key, set_id in set_id_by_key.items()]
    return dict_tuples, mem_tuples, binding_tuples


async def _create_factored_predecessor(connection, prev_schema: str, office_entries, po_entries, stats_entries) -> None:
    await _create_factored_predecessor_tables(connection, prev_schema)
    dict_tuples, mem_tuples, binding_tuples = _pack_factored_records(office_entries)
    if dict_tuples:
        await connection.copy_records_to_table(
            FACTORED_SET_DICT_TABLE,
            schema_name=prev_schema,
            columns=("network_set_id", "network_ids"),
            records=dict_tuples,
        )
    if mem_tuples:
        await connection.copy_records_to_table(
            FACTORED_MEMBERSHIP_TABLE,
            schema_name=prev_schema,
            columns=("provider_system", "provider_id", "location_id", "network_set_id", "membership_rows"),
            records=mem_tuples,
        )
    if binding_tuples:
        await connection.copy_records_to_table(
            "provider_location_binding", schema_name=prev_schema, columns=BINDING_COLUMNS, records=binding_tuples
        )
    if po_entries:
        await connection.copy_records_to_table(
            PO_TABLE,
            schema_name=prev_schema,
            columns=("network_id", "provider_system", "provider_id", "evidence_id"),
            records=po_entries,
        )
    if stats_entries:
        await connection.copy_records_to_table(
            STATS_SUMMARY_TABLE,
            schema_name=prev_schema,
            columns=(
                "network_id",
                "total_npi_count",
                "office_npi_count",
                "provider_only_npi_count",
                "unique_location_count",
            ),
            records=stats_entries,
        )
    await connection.execute(
        f'CREATE INDEX network_set_dict_network_ids_idx ON "{prev_schema}".{FACTORED_SET_DICT_TABLE} USING gin (network_ids)'
    )
    await connection.execute(
        f'CREATE INDEX network_office_membership_set_provider_idx ON "{prev_schema}".{FACTORED_MEMBERSHIP_TABLE}'
        "(network_set_id, provider_system, provider_id)"
    )


async def _create_stage_temp_tables(
    connection, mem_stage: str, sets_stage: str, bindings_stage: str, po_stage: str
) -> None:
    await create_factored_stage_tables(connection, mem_stage, sets_stage)
    await connection.execute(
        f'CREATE TEMP TABLE "{bindings_stage}"(provider_system text NOT NULL, provider_id text NOT NULL,'
        "location_id uuid NOT NULL, location_key varchar(64) NOT NULL, entity_type text NOT NULL,"
        "entity_id text NOT NULL) ON COMMIT DROP"
    )
    await connection.execute(
        f'CREATE TEMP TABLE "{po_stage}"(network_id integer NOT NULL, provider_system text NOT NULL,'
        "provider_id text NOT NULL, evidence_id text NOT NULL) ON COMMIT DROP"
    )


async def _stage_candidate_factored(
    connection, address_source: PinnedAddressSource, office_entries, po_entries
) -> RegistrySourceRecipeStage:
    import ptg2_address_canon as native

    stage_hex = uuid4().hex
    mem_stage, sets_stage = f"registry_factored_membership_{stage_hex}", f"registry_factored_sets_{stage_hex}"
    bindings_stage, po_stage = f"registry_bindings_{stage_hex}", f"registry_stage_po_{stage_hex}"
    await _create_stage_temp_tables(connection, mem_stage, sets_stage, bindings_stage, po_stage)
    interner = native.FactoredNetworkSetInterner()
    mem_tuples, binding_tuples = [], []
    seen_offices: set[tuple[str, str, UUID]] = set()
    total_rows = 0
    for prov_sys, prov_id, loc_id, net_ids, row_count, lkey in office_entries:
        mem_tuples.append((prov_sys, prov_id, loc_id, interner.intern(sorted(net_ids)), row_count))
        total_rows += row_count
        if (prov_sys, prov_id, loc_id) not in seen_offices:
            seen_offices.add((prov_sys, prov_id, loc_id))
            binding_tuples.append((prov_sys, prov_id, loc_id, lkey, prov_sys, prov_id))
    await copy_factored_sets_to_temp(connection, sets_stage, interner)
    if mem_tuples:
        await connection.copy_records_to_table(
            mem_stage,
            schema_name="pg_temp",
            columns=("provider_system", "provider_id", "location_id", "network_set_id", "membership_rows"),
            records=mem_tuples,
        )
    if binding_tuples:
        await connection.copy_records_to_table(
            bindings_stage, schema_name="pg_temp", columns=BINDING_COLUMNS, records=binding_tuples
        )
    if po_entries:
        await connection.copy_records_to_table(
            po_stage,
            schema_name="pg_temp",
            columns=("network_id", "provider_system", "provider_id", "evidence_id"),
            records=po_entries,
        )
    fake_mapping = SimpleNamespace(relation=lambda kind: f'pg_temp."{po_stage}"' if kind == "provider_only" else "")
    office_matches = TypedOfficeMatches(
        table_name=bindings_stage,
        recipe_sha256="a" * 64,
        approved_generation_id="b" * 64,
        address_source=address_source,
        runtime_roles=(),
        mappings=(fake_mapping,),
    )
    return RegistrySourceRecipeStage(
        table_name=mem_stage,
        membership_rows=total_rows,
        omitted_rows=0,
        generation_sha256="a" * 64,
        contribution_revision=4,
        office_matches=office_matches,
        provider_only_rows=len(po_entries),
        factored_sets_table=sets_stage,
    )


async def _seed_catalog_bindings(
    connection, control_schema: str, cat_schema: str, metadata_gen: str, binding_specs
) -> SimpleNamespace:
    await connection.execute(f'CREATE SCHEMA "{cat_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{cat_schema}".registry_fhir_catalog_binding(
          metadata_generation text NOT NULL, network_id integer NOT NULL,
          binding_id uuid NOT NULL, source_id text NOT NULL, document_json jsonb NOT NULL
        )"""
    )
    await connection.execute(
        f'INSERT INTO "{control_schema}".registry_fhir_catalog_snapshot(metadata_generation, schema_name) VALUES ($1, $2)',
        metadata_gen,
        cat_schema,
    )
    for net_id, source_id, status_text in binding_specs:
        await connection.execute(
            f'INSERT INTO "{cat_schema}".registry_fhir_catalog_binding VALUES ($1, $2, $3, $4, $5::jsonb)',
            metadata_gen,
            net_id,
            uuid4(),
            source_id,
            json.dumps({"status": status_text}),
        )
    return SimpleNamespace(metadata_generation=metadata_gen)


async def _query_factored_npi_counts(connection, stage: RegistrySourceRecipeStage) -> dict[int, int]:
    fetched = await connection.fetch(
        f"""SELECT u.network_id, count(DISTINCT (m.provider_system, m.provider_id))::integer AS npi_cnt
        FROM pg_temp."{stage.table_name}" m
        JOIN pg_temp."{stage.factored_sets_table}" s ON s.network_set_id = m.network_set_id
        CROSS JOIN LATERAL unnest(s.network_ids) AS u(network_id)
        GROUP BY u.network_id"""
    )
    return {entry["network_id"]: entry["npi_cnt"] for entry in fetched}


async def _query_po_npi_counts(connection, stage: RegistrySourceRecipeStage) -> dict[int, int]:
    po_rel = stage.office_matches.mappings[0].relation("provider_only")
    arms = [f"SELECT network_id, provider_system, provider_id FROM {po_rel}"]
    if stage.network_preservation is not None and stage.network_preservation.provider_only_table is not None:
        arms.append(
            f"SELECT network_id, provider_system, provider_id FROM {stage.network_preservation.provider_only_table}"
        )
    fetched = await connection.fetch(
        f"SELECT network_id, count(DISTINCT (provider_system, provider_id))::integer AS npi_cnt "
        f"FROM ({' UNION ALL '.join(arms)}) combined GROUP BY network_id"
    )
    return {entry["network_id"]: entry["npi_cnt"] for entry in fetched}


def _append_scenario_group(prev_offices, cand_offices, all_keys):
    # Net 101 healthy (120 -> 115), shares offices with broken Net 105
    for idx in range(120):
        npi, loc, lkey = f"1000000{idx:03d}", _office_uuid(f"101:{idx}"), _loc_key(f"addr:101:{idx}")
        all_keys.add(lkey)
        prev_nets = [101, 105] if idx < 10 else [101]
        prev_offices.append(("npi", npi, loc, prev_nets, len(prev_nets), lkey))
        if idx < 115:
            cand_nets = [101, 105] if idx < 3 else [101]
            cand_offices.append(("npi", npi, loc, cand_nets, len(cand_nets), lkey))
    # Net 105 collapsed (90 more offices -> 2 broken exclusive)
    for idx in range(90):
        lkey = _loc_key(f"addr:105:{idx}")
        all_keys.add(lkey)
        prev_offices.append(("npi", f"5000000{idx:03d}", _office_uuid(f"105:{idx}"), [105], 1, lkey))
    for idx in range(2):
        lkey = _loc_key(f"addr:105:broken:{idx}")
        all_keys.add(lkey)
        cand_offices.append(("npi", f"5800000{idx:03d}", _office_uuid(f"105:broken:{idx}"), [105], 1, lkey))


def _build_all_scenarios_fixtures():
    """Construct predecessor and broken candidate rows covering every preservation rule."""
    prev_offices, prev_po, cand_offices, cand_po = [], [], [], []
    all_keys: set[str] = set()
    _append_scenario_group(prev_offices, cand_offices, all_keys)
    cand_po.append((105, "npi", "5999999001", "ev:105:broken"))
    for net_id, count, prefix in (
        (102, 40, "2000000"),
        (103, 10, "3000000"),
        (104, 2, "4000000"),
        (107, 50, "7000000"),
        (108, 50, "8000000"),
    ):
        for idx in range(count):
            lkey = _loc_key(f"addr:{net_id}:{idx}")
            all_keys.add(lkey)
            prev_offices.append(("npi", f"{prefix}{idx:03d}", _office_uuid(f"{net_id}:{idx}"), [net_id], 1, lkey))
    for idx in range(5):
        prev_po.append((102, "npi", f"2900000{idx:03d}", f"ev:102:{idx}"))
    for idx in range(20):
        lkey = _loc_key(f"addr:106:{idx}")
        all_keys.add(lkey)
        prev_offices.append(("npi", f"6000000{idx:03d}", _office_uuid(f"106:{idx}"), [106], 1, lkey))
        prev_po.append((106, "npi", f"6500000{idx:03d}", f"ev:106:{idx}"))
        cand_po.append((106, "npi", f"6500000{idx:03d}", f"ev:106:new:{idx}"))
    stats_entries = [
        (101, 120, 120, 0, 120),
        (102, 45, 40, 5, 40),
        (103, 10, 10, 0, 10),
        (104, 2, 2, 0, 2),
        (105, 100, 100, 0, 100),
        (106, 40, 20, 20, 20),
        (107, 50, 50, 0, 50),
        (108, 50, 50, 0, 50),
    ]
    return prev_offices, prev_po, cand_offices, cand_po, stats_entries, sorted(all_keys)


async def _assert_all_scenarios_result(connection, initial_rows: int, updated_stage: RegistrySourceRecipeStage) -> None:
    pres = updated_stage.network_preservation
    assert pres is not None
    reasons_by_id = {entry.network_id: entry.reason for entry in pres.decisions}
    assert reasons_by_id == {102: "missing", 103: "blank", 105: "drop_threshold", 106: "blank_offices"}
    assert pres.broken_network_ids == (105, 106)
    assert (pres.removed_office_rows, pres.carried_office_rows) == (5, 170)
    assert (pres.removed_provider_only_rows, pres.carried_provider_only_rows, pres.carried_address_rows) == (21, 25, 0)
    assert await _query_factored_npi_counts(connection, updated_stage) == {
        101: 115,
        102: 40,
        103: 10,
        105: 100,
        106: 20,
    }
    assert await _query_po_npi_counts(connection, updated_stage) == {102: 5, 106: 20}
    has_broken_binding = await connection.fetchval(
        f'SELECT EXISTS(SELECT 1 FROM pg_temp."{updated_stage.office_matches.table_name}" WHERE provider_id = $1)',
        "5800000000",
    )
    assert has_broken_binding is False
    actual_stage_rows = await connection.fetchval(
        f'SELECT COALESCE(sum(membership_rows), 0)::bigint FROM pg_temp."{updated_stage.table_name}"'
    )
    assert (
        updated_stage.membership_rows
        == actual_stage_rows
        == initial_rows - pres.removed_office_rows + pres.carried_office_rows
    )
    fake_candidate_map = {
        "validation_json": {SUMMARY_KEY: pres.receipt},
        "source_generations": {SUMMARY_KEY: network_preservation_sha256(pres.receipt)},
    }
    assert _registered_source_rows(fake_candidate_map, {"mapped_rows": initial_rows}) == updated_stage.membership_rows


@pytest.mark.asyncio
async def test_factored_preservation_end_to_end_all_scenarios():
    suffix = uuid4().hex[:10]
    control_schema, prev_schema, cat_schema = f"pres_ctrl_{suffix}", f"pres_prev_{suffix}", f"pres_cat_{suffix}"
    connection = await asyncpg.connect(_test_dsn())
    try:
        prev_offices, prev_po, cand_offices, cand_po, stats_entries, all_keys = _build_all_scenarios_fixtures()
        await _create_control_schema(connection, control_schema, archived_ids=(107,))
        await connection.copy_records_to_table(
            "retained_addresses",
            schema_name=control_schema,
            columns=("location_key", "entity_type", "entity_id", "postal_address"),
            records=[(key, "npi", "1", "1 Main St") for key in all_keys],
        )
        await _create_factored_predecessor(connection, prev_schema, prev_offices, prev_po, stats_entries)
        prev_cand_id = uuid4()
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name) VALUES ($1, $2)',
            prev_cand_id,
            prev_schema,
        )
        catalog_bindings = await _seed_catalog_bindings(
            connection,
            control_schema,
            cat_schema,
            "d" * 64,
            [
                (101, "src-a", "current"),
                (102, "src-a", "last_good"),
                (103, "src-a", "current"),
                (104, "src-a", "current"),
                (105, "src-a", "current"),
                (106, "src-a", "current"),
                (108, "src-accepted", "current"),
            ],
        )
        address_source = PinnedAddressSource(control_schema, "retained_addresses", "b" * 64)
        source_manifest = SimpleNamespace(generation_id=10, candidate_id=str(prev_cand_id), schema_name=prev_schema)
        policy = NetworkPreservationPolicy(accept_drop_source_ids=frozenset({"src-accepted"}))

        async with connection.transaction():
            initial_stage = await _stage_candidate_factored(connection, address_source, cand_offices, cand_po)
            updated_stage = await apply_network_generation_preservation(
                connection,
                source_manifest,
                initial_stage,
                approved_revision=1,
                catalog_bindings=catalog_bindings,
                control_schema=control_schema,
                policy=policy,
            )
            await _assert_all_scenarios_result(connection, initial_stage.membership_rows, updated_stage)
            await drop_network_preservation_stage(connection, updated_stage)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{cat_schema}", "{prev_schema}", "{control_schema}" CASCADE')
        await connection.close()


async def _run_generation_carry(connection, manifest, address_source, offices, control_schema: str):
    async with connection.transaction():
        stage = await _stage_candidate_factored(connection, address_source, offices, [])
        return stage, await apply_network_generation_preservation(
            connection, manifest, stage, approved_revision=1, catalog_bindings=None, control_schema=control_schema
        )


def _decision_lineage(stage: RegistrySourceRecipeStage) -> tuple[int, int, int]:
    dec = stage.network_preservation.decisions[0]
    return dec.origin_generation_id, dec.carried_since_generation, dec.consecutive_generations


@pytest.mark.asyncio
async def test_multi_generation_carry_and_automatic_recovery():
    suffix = uuid4().hex[:10]
    control_schema, gen10_schema, gen11_schema = (
        f"pres_mg_ctrl_{suffix}",
        f"pres_mg_g10_{suffix}",
        f"pres_mg_g11_{suffix}",
    )
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _create_control_schema(connection, control_schema)
        lkeys = [_loc_key(f"mg:{idx}") for idx in range(60)]
        await connection.copy_records_to_table(
            "retained_addresses",
            schema_name=control_schema,
            columns=("location_key", "entity_type", "entity_id", "postal_address"),
            records=[(key, "npi", "1", "2 Main St") for key in lkeys],
        )
        offices = [("npi", f"2010000{idx:03d}", _office_uuid(f"201:{idx}"), [201], 1, lkeys[idx]) for idx in range(60)]
        await _create_factored_predecessor(connection, gen10_schema, offices, [], [(201, 60, 60, 0, 60)])
        await _create_factored_predecessor(connection, gen11_schema, offices, [], [(201, 60, 60, 0, 60)])
        g10_id, g11_id = uuid4(), uuid4()
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name) VALUES ($1, $2)',
            g10_id,
            gen10_schema,
        )
        address_source = PinnedAddressSource(control_schema, "retained_addresses", "b" * 64)
        g10_manifest = SimpleNamespace(generation_id=10, candidate_id=str(g10_id), schema_name=gen10_schema)
        _, g11_stage = await _run_generation_carry(connection, g10_manifest, address_source, [], control_schema)
        assert _decision_lineage(g11_stage) == (10, 10, 1)
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name, validation_json) '
            "VALUES ($1, $2, $3::jsonb)",
            g11_id,
            gen11_schema,
            json.dumps({SUMMARY_KEY: g11_stage.network_preservation.receipt}),
        )
        g11_manifest = SimpleNamespace(generation_id=11, candidate_id=str(g11_id), schema_name=gen11_schema)
        _, g12_stage = await _run_generation_carry(connection, g11_manifest, address_source, [], control_schema)
        assert _decision_lineage(g12_stage) == (10, 10, 2)
        recovered_stage, g13_stage = await _run_generation_carry(
            connection, g11_manifest, address_source, offices, control_schema
        )
        assert g13_stage is recovered_stage and g13_stage.network_preservation is None
    finally:
        await connection.execute(
            f'DROP SCHEMA IF EXISTS "{gen11_schema}", "{gen10_schema}", "{control_schema}" CASCADE'
        )
        await connection.close()


async def _seed_flat_predecessor(connection, control_schema: str, prev_schema: str, rotated_key: str, kept_key: str):
    await connection.execute(f'CREATE SCHEMA "{prev_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".network_membership(
          network_id integer NOT NULL, provider_system text NOT NULL, provider_id text NOT NULL,
          location_id uuid NOT NULL, evidence_id text NOT NULL
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".provider_location_binding(
          provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
          location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL,
          PRIMARY KEY (provider_system, provider_id, location_id)
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".prev_addresses(
          location_key varchar(64) PRIMARY KEY, entity_type text NOT NULL,
          entity_id text NOT NULL, postal_address text
        )"""
    )
    await connection.execute(
        f"INSERT INTO \"{control_schema}\".retained_addresses VALUES ($1, 'npi', '1', 'Kept St')", kept_key
    )
    await connection.execute(
        f"INSERT INTO \"{prev_schema}\".prev_addresses VALUES ($1, 'npi', '1', 'Old Rotated St'), ($2, 'npi', '1', 'Kept St')",
        rotated_key,
        kept_key,
    )
    mem_records, bind_records = [], []
    for idx in range(60):
        npi, loc = f"3010000{idx:03d}", _office_uuid(f"flat:{idx}")
        lkey = rotated_key if idx == 0 else kept_key
        mem_records.append((301, "npi", npi, loc, f"ev:{idx}"))
        bind_records.append(("npi", npi, loc, lkey, "npi", npi))
    await connection.copy_records_to_table(
        "network_membership",
        schema_name=prev_schema,
        columns=("network_id", "provider_system", "provider_id", "location_id", "evidence_id"),
        records=mem_records,
    )
    await connection.copy_records_to_table(
        "provider_location_binding", schema_name=prev_schema, columns=BINDING_COLUMNS, records=bind_records
    )


async def _verify_rotated_address_overlay(
    connection,
    monkeypatch,
    schemas: tuple[str, str, str],
    bindings_stage: str,
    receipt_doc: dict,
    rotated_key: str,
    weighted: bool,
) -> None:
    control_schema, prev_schema, cand_schema = schemas
    cur_cand_id = uuid4()
    await connection.execute(
        f'CREATE TABLE "{cand_schema}".provider_location_binding AS SELECT * FROM pg_temp."{bindings_stage}"'
    )
    await connection.execute(
        f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name, source_generations, validation_json) '
        "VALUES ($1, $2, $3::jsonb, $4::jsonb)",
        cur_cand_id,
        cand_schema,
        json.dumps({SUMMARY_KEY: network_preservation_sha256(receipt_doc)}),
        json.dumps({SUMMARY_KEY: receipt_doc}),
    )
    await connection.execute(
        "CREATE TEMP TABLE entity_address_unified(location_key varchar(64) PRIMARY KEY,"
        "postal_address text, entity_id text NOT NULL, entity_type text NOT NULL) ON COMMIT DROP"
    )
    await connection.execute(
        "CREATE TEMP TABLE provider_location_binding(provider_system text NOT NULL, provider_id text NOT NULL,"
        "location_id uuid NOT NULL, location_key varchar(64) NOT NULL, entity_type text NOT NULL,"
        "entity_id text NOT NULL, PRIMARY KEY (provider_system, provider_id, location_id)) ON COMMIT DROP"
    )
    fake_predecessor = SimpleNamespace(
        compact_layout=SimpleNamespace(base=CompactAddressRelation(prev_schema, "prev_addresses"), custom=None)
    )
    import process.network_serving_read as serving_read

    async def _fake_resolve(_conn, **_kwargs):
        return fake_predecessor

    monkeypatch.setattr(serving_read, "resolve_network_serving_manifest", _fake_resolve)
    if weighted:
        await connection.execute(f'ALTER TABLE "{prev_schema}".prev_addresses ADD COLUMN payer_positive_logits jsonb')
        await connection.execute(
            f'UPDATE "{prev_schema}".prev_addresses SET payer_positive_logits=$1::jsonb',
            json.dumps({"f:TEST": 1.5}),
        )
    copied_addresses = await fill_network_preservation_addresses(
        connection,
        SimpleNamespace(candidate_id=str(cur_cand_id), schema_name=cand_schema),
        SimpleNamespace(schema_name=control_schema, table_name="retained_addresses"),
        control_schema=control_schema,
    )
    assert copied_addresses == 1
    await _assert_rotated_office(connection, rotated_key, weighted)


async def _assert_rotated_office(connection, rotated_key, weighted):
    row = await connection.fetchrow(
        "SELECT entity_type,entity_id,postal_address,payer_positive_logits FROM pg_temp.entity_address_unified WHERE location_key=$1",
        rotated_key,
    )
    assert (row["entity_type"], row["entity_id"], row["postal_address"]) == ("npi", "1", "Old Rotated St")
    assert (json.loads(row["payer_positive_logits"]) if row["payer_positive_logits"] else None) == (
        {"f:TEST": 1.5} if weighted else None
    )
    assert (
        await connection.fetchval(
            "SELECT count(*) FROM pg_temp.provider_location_binding WHERE location_key = $1", rotated_key
        )
        == 1
    )


async def _stage_broken_flat_net(connection, address_source: PinnedAddressSource, kept_key: str):
    mem_stage, bindings_stage = f"flat_mem_{uuid4().hex}", f"flat_bind_{uuid4().hex}"
    await connection.execute(
        f'CREATE TEMP TABLE "{mem_stage}"(network_id integer NOT NULL, provider_system text NOT NULL,'
        "provider_id text NOT NULL, location_id uuid NOT NULL, evidence_id text NOT NULL) ON COMMIT DROP"
    )
    await connection.execute(
        f'CREATE TEMP TABLE "{bindings_stage}"(provider_system text NOT NULL, provider_id text NOT NULL,'
        "location_id uuid NOT NULL, location_key varchar(64) NOT NULL, entity_type text NOT NULL,"
        "entity_id text NOT NULL) ON COMMIT DROP"
    )
    broken_loc = _office_uuid("flat:broken")
    await connection.execute(
        f"INSERT INTO pg_temp.\"{mem_stage}\" VALUES (301, 'npi', '9999999999', $1, 'ev:broken')", broken_loc
    )
    await connection.execute(
        f"INSERT INTO pg_temp.\"{bindings_stage}\" VALUES ('npi', '9999999999', $1, $2, 'npi', '9999999999')",
        broken_loc,
        kept_key,
    )
    flat_stage = RegistrySourceRecipeStage(
        table_name=mem_stage,
        membership_rows=1,
        omitted_rows=0,
        generation_sha256="a" * 64,
        contribution_revision=4,
        office_matches=TypedOfficeMatches(
            table_name=bindings_stage,
            recipe_sha256="a" * 64,
            approved_generation_id="b" * 64,
            address_source=address_source,
            runtime_roles=(),
            mappings=(),
        ),
    )
    return mem_stage, bindings_stage, flat_stage


@pytest.mark.asyncio
@pytest.mark.parametrize("weighted", [False, True])
async def test_flat_predecessor_fallback_and_address_edition_rotation(monkeypatch, weighted):
    suffix = uuid4().hex[:10]
    control_schema, prev_schema, cand_schema = (
        f"pres_flat_ctrl_{suffix}",
        f"pres_flat_prev_{suffix}",
        f"pres_flat_cand_{suffix}",
    )
    rotated_key, kept_key = _loc_key("rotated_old_addr"), _loc_key("kept_addr")
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _create_control_schema(connection, control_schema)
        await connection.execute(f'CREATE SCHEMA "{cand_schema}"')
        await _seed_flat_predecessor(connection, control_schema, prev_schema, rotated_key, kept_key)
        prev_cand_id = uuid4()
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name) VALUES ($1, $2)',
            prev_cand_id,
            prev_schema,
        )
        address_source = PinnedAddressSource(control_schema, "retained_addresses", "b" * 64)
        async with connection.transaction():
            mem_stage, bindings_stage, flat_stage = await _stage_broken_flat_net(connection, address_source, kept_key)
            updated = await apply_network_generation_preservation(
                connection,
                SimpleNamespace(generation_id=10, candidate_id=str(prev_cand_id), schema_name=prev_schema),
                flat_stage,
                approved_revision=1,
                catalog_bindings=None,
                control_schema=control_schema,
            )
            assert updated.network_preservation is not None
            assert (
                updated.network_preservation.removed_office_rows,
                updated.network_preservation.carried_office_rows,
            ) == (1, 60)
            assert updated.network_preservation.carried_address_rows == 1
            assert await connection.fetchval(f'SELECT count(*) FROM pg_temp."{mem_stage}" WHERE network_id = 301') == 60
            assert not await connection.fetchval(
                f"SELECT EXISTS(SELECT 1 FROM pg_temp.\"{bindings_stage}\" WHERE provider_id = '9999999999')"
            )
            await _verify_rotated_address_overlay(
                connection,
                monkeypatch,
                (control_schema, prev_schema, cand_schema),
                bindings_stage,
                updated.network_preservation.receipt,
                rotated_key,
                weighted,
            )
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{cand_schema}", "{prev_schema}", "{control_schema}" CASCADE')
        await connection.close()


async def _create_catalog_tables(connection, schema_name: str) -> None:
    await connection.execute(f'CREATE SCHEMA "{schema_name}"')
    ns = f'"{schema_name}"'
    for table_name in (
        "registry_fhir_catalog_source",
        "registry_fhir_catalog_network",
        "registry_fhir_catalog_binding",
        "registry_fhir_catalog_relationship",
        "registry_fhir_catalog_observation",
    ):
        for stmt in table_sql(ns, table_name):
            await connection.execute(stmt)


async def _seed_previous_catalog(connection, prev_schema: str, prev_gen: str, old_src: str, coords_by_field: dict):
    bind_401, bind_402, bind_403, bind_404 = uuid4(), uuid4(), uuid4(), uuid4()
    rel_401, company_id = "a" * 64, uuid4()
    accepted_iso = "2026-01-01T00:00:00+00:00"
    for net_id, name_text in (
        (401, "Vanished Plan"),
        (402, "Staying Plan"),
        (403, "Archived Plan"),
        (404, "Accepted Drop"),
    ):
        await connection.execute(
            f"INSERT INTO \"{prev_schema}\".registry_fhir_catalog_network VALUES ($1, $2, $3, '[]'::jsonb, false, 1, ARRAY[]::text[], $4)",
            prev_gen,
            net_id,
            name_text,
            name_text.lower(),
        )
    for net_id, bind_id, src_id in (
        (401, bind_401, "src-a"),
        (402, bind_402, "src-a"),
        (403, bind_403, "src-a"),
        (404, bind_404, "src-drop"),
    ):
        doc_by_field = {
            **coords_by_field,
            "source_id": src_id,
            "source_key": str(net_id),
            "source_scope": {"organization_id": str(net_id)},
            "status": "current",
            "accepted_at": accepted_iso,
            "evidence_sha256": "c" * 64,
            "evidence_id": f"{old_src}:Organization/{net_id}",
        }
        await connection.execute(
            f'INSERT INTO "{prev_schema}".registry_fhir_catalog_binding VALUES ($1, $2, $3, $4, $5::jsonb)',
            prev_gen,
            net_id,
            bind_id,
            src_id,
            json.dumps(doc_by_field),
        )
    await connection.execute(
        f'INSERT INTO "{prev_schema}".registry_fhir_catalog_relationship '
        "VALUES ($1, $2, 401, 'src-a', $3, $4, $5, NULL, 'acme', 'plan', $6::jsonb)",
        prev_gen,
        rel_401,
        old_src,
        bind_401,
        company_id,
        json.dumps({"kind": "company", "company_id": str(company_id)}),
    )
    return bind_401, bind_402, rel_401, company_id


async def _seed_candidate_catalog(
    connection, cand_schema: str, cand_gen: str, new_src: str, bind_402: UUID, coords_by_field: dict
):
    accepted_iso = "2026-01-01T00:00:00+00:00"
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_source '
        "VALUES ($1, 'src-a', $2::jsonb, 'published_normalized', 1, 1, $3)",
        new_src,
        json.dumps(
            {
                "complete": True,
                "profile": "published_normalized",
                "source_aliases": ["src-a"],
                "coordinates": coords_by_field,
            }
        ),
        datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    await connection.execute(
        f"INSERT INTO \"{cand_schema}\".registry_fhir_catalog_network VALUES ($1, 402, 'Staying Plan', '[]'::jsonb, false, 1, ARRAY[]::text[], 'staying plan')",
        cand_gen,
    )
    doc_by_field = {
        **coords_by_field,
        "source_key": "402",
        "source_scope": {"organization_id": "402"},
        "status": "current",
        "accepted_at": accepted_iso,
        "evidence_sha256": "c" * 64,
        "evidence_id": f"{new_src}:Organization/402",
    }
    await connection.execute(
        f"INSERT INTO \"{cand_schema}\".registry_fhir_catalog_binding VALUES ($1, 402, $2, 'src-a', $3::jsonb)",
        cand_gen,
        bind_402,
        json.dumps(doc_by_field),
    )
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_observation '
        "VALUES ($1, 'Organization', '402', 'organization', 0, $2::jsonb)",
        new_src,
        json.dumps({"id": "402", "source_hash": "c" * 64}),
    )


async def _assert_catalog_tamper_rejection(
    connection, cand_schema: str, cand_gen: str, control_schema: str, inputs_map: dict, prior_ns: str, ids_tuple
):
    bind_401, rel_401, company_id = ids_tuple
    await connection.execute(
        f'UPDATE "{cand_schema}".registry_fhir_catalog_relationship SET document_json = \'{{"kind":"tampered"}}\'::jsonb WHERE relationship_id = $1',
        rel_401,
    )
    with pytest.raises(ValueError, match="set_validation_failed"):
        await catalog_validation._validate_sets(
            connection, f'"{cand_schema}"', cand_gen, inputs_map, control_schema, prior_namespace=prior_ns
        )
    await connection.execute(
        f'UPDATE "{cand_schema}".registry_fhir_catalog_relationship SET document_json = $2::jsonb WHERE relationship_id = $1',
        rel_401,
        json.dumps({"kind": "company", "company_id": str(company_id)}),
    )
    await connection.execute(
        f'UPDATE "{cand_schema}".registry_fhir_catalog_binding SET document_json = document_json || \'{{"tampered":true}}\'::jsonb WHERE binding_id = $1',
        bind_401,
    )
    with pytest.raises(ValueError, match="set_validation_failed"):
        await catalog_validation._validate_sets(
            connection, f'"{cand_schema}"', cand_gen, inputs_map, control_schema, prior_namespace=prior_ns
        )


async def _assert_preserved_catalog_passes_validation(
    connection, schemas: tuple[str, str, str], gens: tuple[str, str, str], ids_tuple
) -> None:
    control_schema, prev_schema, cand_schema = schemas
    prev_gen, cand_gen, new_src = gens
    assert [
        entry["network_id"]
        for entry in await connection.fetch(
            f'SELECT network_id FROM "{cand_schema}".registry_fhir_catalog_network ORDER BY network_id'
        )
    ] == [401, 402]
    assert (
        await connection.fetchval(
            f"SELECT document_json->>'status' FROM \"{cand_schema}\".registry_fhir_catalog_binding WHERE network_id = 401"
        )
        == "last_good"
    )
    inputs_map = {
        "metadata_approved_revision": 1,
        "source_vector_json": [{"source_id": "src-a", "source_generation": new_src, "status": "current"}],
        "mapping_sha256": "f" * 64,
        "imported_source_inventory": {"token": "e" * 64},
    }
    prior_ns = await catalog_validation._resolve_prior_catalog_namespace(
        connection,
        f'"{control_schema}"',
        {"metadata_generation": cand_gen, "custody_json": {"preparation": {"previous_metadata_generation": prev_gen}}},
        inputs_map,
    )
    assert prior_ns == f'"{prev_schema}"'
    await catalog_validation._validate_sets(
        connection, f'"{cand_schema}"', cand_gen, inputs_map, control_schema, prior_namespace=prior_ns
    )
    standalone_inputs_map = dict(inputs_map)
    standalone_inputs_map.pop("imported_source_inventory")
    standalone_prior_ns = await catalog_validation._resolve_prior_catalog_namespace(
        connection,
        f'"{control_schema}"',
        {"metadata_generation": cand_gen, "custody_json": {"preparation": {"previous_metadata_generation": prev_gen}}},
        standalone_inputs_map,
    )
    assert standalone_prior_ns == f'"{prev_schema}"'
    await catalog_validation._validate_sets(
        connection,
        f'"{cand_schema}"',
        cand_gen,
        standalone_inputs_map,
        control_schema,
        prior_namespace=standalone_prior_ns,
    )
    await _assert_catalog_tamper_rejection(
        connection, cand_schema, cand_gen, control_schema, inputs_map, prior_ns, ids_tuple
    )


@pytest.mark.asyncio
async def test_catalog_disappeared_network_preservation_and_validation_gate():
    suffix = uuid4().hex[:10]
    control_schema, prev_schema, cand_schema = (
        f"pres_cat_ctrl_{suffix}",
        f"pres_cat_prev_{suffix}",
        f"pres_cat_cand_{suffix}",
    )
    prev_gen, cand_gen, old_src, new_src = "1" * 64, "2" * 64, "3" * 64, "4" * 64
    coords_by_field = {
        "source_system": "fhir",
        "source_id": "src-a",
        "dataset_schema": "s",
        "dataset_id": "d",
        "producer_id": "p",
        "edition_id": "e",
    }
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _create_control_schema(connection, control_schema, archived_ids=(403,))
        await _create_catalog_tables(connection, prev_schema)
        await _create_catalog_tables(connection, cand_schema)
        await connection.execute(
            f'INSERT INTO "{control_schema}".registry_fhir_catalog_snapshot(metadata_generation, schema_name, published_at) VALUES ($1, $2, now())',
            prev_gen,
            prev_schema,
        )
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_registry_identity VALUES (401), (402), (403), (404)'
        )
        bind_401, bind_402, rel_401, company_id = await _seed_previous_catalog(
            connection, prev_schema, prev_gen, old_src, coords_by_field
        )
        await _seed_candidate_catalog(connection, cand_schema, cand_gen, new_src, bind_402, coords_by_field)
        summary_by_kind = await preserve_disappeared_catalog_networks(
            connection,
            SimpleNamespace(schema_name=cand_schema),
            {"metadata_generation": cand_gen, "metadata_approved_revision": 1},
            {"metadata_generation": prev_gen, "schema_name": prev_schema},
            control_schema=control_schema,
            policy=NetworkPreservationPolicy(accept_drop_source_ids=frozenset({"src-drop"})),
        )
        assert summary_by_kind == {"preserved_networks": 1, "preserved_bindings": 1, "preserved_relationships": 1}
        await _assert_preserved_catalog_passes_validation(
            connection,
            (control_schema, prev_schema, cand_schema),
            (prev_gen, cand_gen, new_src),
            (bind_401, rel_401, company_id),
        )
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{cand_schema}", "{prev_schema}", "{control_schema}" CASCADE')
        await connection.close()


async def _seed_carried_prior_network(
    connection,
    schema_name: str,
    metadata_gen: str,
    net_id: int,
    source_gen: str,
    source_id: str,
    coords_by_field: dict,
    company_id: UUID,
) -> tuple[UUID, str]:
    bind_id = uuid4()
    rel_id = hashlib.sha256(f"rel-carried-{net_id}".encode()).hexdigest()
    await connection.execute(
        f"INSERT INTO \"{schema_name}\".registry_fhir_catalog_network VALUES ($1, $2, $3, '[]'::jsonb, false, 1, ARRAY[]::text[], $4)",
        metadata_gen,
        net_id,
        f"Carried Plan {net_id}",
        f"carried plan {net_id}",
    )
    doc_by_field = {
        **coords_by_field,
        "source_id": source_id,
        "source_key": str(net_id),
        "source_scope": {"organization_id": str(net_id), "source_generation": source_gen},
        "status": "last_good",
        "accepted_at": "2026-01-01T00:00:00+00:00",
        "evidence_sha256": "b" * 64,
        "evidence_id": f"{source_gen}:Organization/{net_id}",
    }
    await connection.execute(
        f'INSERT INTO "{schema_name}".registry_fhir_catalog_binding VALUES ($1, $2, $3, $4, $5::jsonb)',
        metadata_gen,
        net_id,
        bind_id,
        source_id,
        json.dumps(doc_by_field),
    )
    await connection.execute(
        f'INSERT INTO "{schema_name}".registry_fhir_catalog_relationship '
        "VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, 'acme', 'plan', $8::jsonb)",
        metadata_gen,
        rel_id,
        net_id,
        source_id,
        source_gen,
        bind_id,
        company_id,
        json.dumps({"kind": "company", "company_id": str(company_id)}),
    )
    return bind_id, rel_id


async def _copy_catalog_tables(connection, prev_schema: str, cand_schema: str, cand_gen: str) -> None:
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_source SELECT * FROM "{prev_schema}".registry_fhir_catalog_source'
    )
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_observation SELECT * FROM "{prev_schema}".registry_fhir_catalog_observation'
    )
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_network '
        "(metadata_generation, network_id, display_name, aliases, archived, revision, benefit_codes, search_name) "
        f'SELECT $1, network_id, display_name, aliases, archived, revision, benefit_codes, search_name FROM "{prev_schema}".registry_fhir_catalog_network',
        cand_gen,
    )
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_binding '
        "(metadata_generation, network_id, binding_id, source_id, document_json) "
        f'SELECT $1, network_id, binding_id, source_id, document_json FROM "{prev_schema}".registry_fhir_catalog_binding',
        cand_gen,
    )
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_relationship '
        "(metadata_generation, relationship_id, network_id, source_id, source_generation, binding_id, company_id, group_id, company_search, plan_search, document_json) "
        f'SELECT $1, relationship_id, network_id, source_id, source_generation, binding_id, company_id, group_id, company_search, plan_search, document_json FROM "{prev_schema}".registry_fhir_catalog_relationship',
        cand_gen,
    )


async def _seed_recovered_catalog_network(
    connection, cand_schema: str, cand_gen: str, recovered_src: str, coords_by_field: dict
) -> None:
    """Project a freshly recovered current network and source into the candidate catalog."""
    recovered_coords_by_field = {**coords_by_field, "source_id": "src-rec"}
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_source '
        "VALUES ($1, 'src-rec', $2::jsonb, 'published_normalized', 1, 1, $3)",
        recovered_src,
        json.dumps(
            {
                "complete": True,
                "profile": "published_normalized",
                "source_aliases": ["src-rec"],
                "coordinates": recovered_coords_by_field,
            }
        ),
        datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    await connection.execute(
        f"INSERT INTO \"{cand_schema}\".registry_fhir_catalog_network VALUES ($1, 401, 'Recovered Plan', '[]'::jsonb, false, 1, ARRAY[]::text[], 'recovered plan')",
        cand_gen,
    )
    await connection.execute(
        f"INSERT INTO \"{cand_schema}\".registry_fhir_catalog_binding VALUES ($1, 401, $2, 'src-rec', $3::jsonb)",
        cand_gen,
        uuid4(),
        json.dumps(
            {
                **recovered_coords_by_field,
                "source_key": "401",
                "source_scope": {"organization_id": "401"},
                "status": "current",
                "accepted_at": "2026-01-01T00:00:00+00:00",
                "evidence_sha256": "d" * 64,
                "evidence_id": f"{recovered_src}:Organization/401",
            }
        ),
    )
    await connection.execute(
        f'INSERT INTO "{cand_schema}".registry_fhir_catalog_observation '
        "VALUES ($1, 'Organization', '401', 'organization', 0, $2::jsonb)",
        recovered_src,
        json.dumps({"id": "401", "source_hash": "d" * 64}),
    )


async def _assert_recovered_catalog_state(
    connection,
    schemas: tuple[str, str, str],
    gens: tuple[str, str],
    source_vector: list[dict],
) -> None:
    """Assert recovered current rows, re-preserved disappeared rows, and validation pass."""
    control_schema, prev_schema, cand_schema = schemas
    prev_gen, cand_gen = gens
    network_rows = await connection.fetch(
        f'SELECT network_id FROM "{cand_schema}".registry_fhir_catalog_network ORDER BY network_id'
    )
    assert [entry["network_id"] for entry in network_rows] == [401, 402, 405]
    status_rows = await connection.fetch(
        f"SELECT document_json->>'status' AS status FROM \"{cand_schema}\".registry_fhir_catalog_binding WHERE network_id = 401"
    )
    assert [entry["status"] for entry in status_rows] == ["current"]
    inputs_map = {
        "metadata_approved_revision": 1,
        "source_vector_json": source_vector,
        "mapping_sha256": "f" * 64,
        "imported_source_inventory": {"token": "e" * 64},
    }
    prior_ns = await catalog_validation._resolve_prior_catalog_namespace(
        connection,
        f'"{control_schema}"',
        {
            "metadata_generation": cand_gen,
            "custody_json": {"preparation": {"previous_metadata_generation": prev_gen}},
        },
        inputs_map,
    )
    assert prior_ns == f'"{prev_schema}"'
    await catalog_validation._validate_sets(
        connection, f'"{cand_schema}"', cand_gen, inputs_map, control_schema, prior_namespace=prior_ns
    )


async def _setup_carried_recovery_schemas(
    connection,
    schemas: tuple[str, str, str],
    gens: tuple[str, str, str, str, str, str],
    coords_by_field: dict,
) -> None:
    """Populate control, predecessor, and copied candidate schemas with carried-prior networks."""
    control_schema, prev_schema, cand_schema = schemas
    prev_gen, cand_gen, surviving_src, recovered_old_src, still_missing_src, retired_src = gens
    await _create_control_schema(connection, control_schema)
    await _create_catalog_tables(connection, prev_schema)
    await _create_catalog_tables(connection, cand_schema)
    await connection.execute(
        f'INSERT INTO "{control_schema}".registry_fhir_catalog_snapshot(metadata_generation, schema_name, published_at) VALUES ($1, $2, now())',
        prev_gen,
        prev_schema,
    )
    await connection.execute(
        f'INSERT INTO "{control_schema}".network_registry_identity VALUES (401), (402), (405), (406)'
    )
    company_id = uuid4()
    await _seed_candidate_catalog(connection, prev_schema, prev_gen, surviving_src, uuid4(), coords_by_field)
    for net_id, src_gen, src_id in (
        (401, recovered_old_src, "src-rec"),
        (405, still_missing_src, "src-miss"),
        (406, retired_src, "src-ret"),
    ):
        await _seed_carried_prior_network(
            connection, prev_schema, prev_gen, net_id, src_gen, src_id, coords_by_field, company_id
        )
    await _copy_catalog_tables(connection, prev_schema, cand_schema, cand_gen)


@pytest.mark.asyncio
async def test_catalog_carried_network_recovery_and_continued_preservation():
    """Retire carried-prior rows before projecting recovered networks and re-preserving missing ones."""
    from process.registry_imported_catalog_preparation import retire_replaced_catalog_sources

    suffix = uuid4().hex[:10]
    schemas = (f"pres_rec_ctrl_{suffix}", f"pres_rec_prev_{suffix}", f"pres_rec_cand_{suffix}")
    control_schema, prev_schema, cand_schema = schemas
    prev_gen, cand_gen = "1" * 64, "2" * 64
    surviving_src, recovered_old_src, recovered_new_src = "3" * 64, "4" * 64, "5" * 64
    still_missing_src, retired_src = "6" * 64, "7" * 64
    coords_by_field = {
        "source_system": "fhir",
        "source_id": "src-a",
        "dataset_schema": "s",
        "dataset_id": "d",
        "producer_id": "p",
        "edition_id": "e",
    }
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _setup_carried_recovery_schemas(
            connection,
            schemas,
            (prev_gen, cand_gen, surviving_src, recovered_old_src, still_missing_src, retired_src),
            coords_by_field,
        )
        source_entries = [
            {"source_id": "src-a", "source_generation": surviving_src, "status": "current"},
            {"source_id": "src-rec", "source_generation": recovered_new_src, "status": "current"},
        ]
        snapshot_by_field = {
            "metadata_generation": cand_gen,
            "metadata_approved_revision": 1,
            "source_vector_json": source_entries,
        }
        previous_by_field = {
            "metadata_generation": prev_gen,
            "schema_name": prev_schema,
            "source_vector_json": [{"source_id": "src-a", "source_generation": surviving_src, "status": "current"}],
        }
        await retire_replaced_catalog_sources(
            connection, SimpleNamespace(schema_name=cand_schema), snapshot_by_field, previous_by_field, control_schema
        )
        await _seed_recovered_catalog_network(connection, cand_schema, cand_gen, recovered_new_src, coords_by_field)
        summary_by_kind = await preserve_disappeared_catalog_networks(
            connection,
            SimpleNamespace(schema_name=cand_schema),
            snapshot_by_field,
            previous_by_field,
            control_schema=control_schema,
            policy=NetworkPreservationPolicy(retired_network_ids=frozenset({406})),
        )
        assert summary_by_kind == {"preserved_networks": 1, "preserved_bindings": 1, "preserved_relationships": 1}
        await _assert_recovered_catalog_state(connection, schemas, (prev_gen, cand_gen), source_entries)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{cand_schema}", "{prev_schema}", "{control_schema}" CASCADE')
        await connection.close()


def _build_synthetic_scale_offices(base_key: str):
    prev_offices, stats_entries = [], []
    for net_id in range(1, 201):
        stats_entries.append((net_id, 100, 100, 0, 100))
        for prov_idx in range(100):
            npi = f"{net_id:04d}{prov_idx:06d}"
            prev_offices.append(("npi", npi, _office_uuid(f"p:{net_id}:{prov_idx}"), [net_id], 1, base_key))
    broken_offices = [
        entry
        for entry in prev_offices
        if entry[3][0] not in {10, 20, 30, 40, 50, 60, 70, 80}
        or (entry[3][0] in {60, 70, 80} and int(entry[1][-6:]) < 2)
    ]
    return prev_offices, broken_offices, stats_entries


@pytest.mark.asyncio
async def test_healthy_fast_path_and_synthetic_scale_timing():
    suffix = uuid4().hex[:10]
    control_schema, prev_schema = f"pres_perf_ctrl_{suffix}", f"pres_perf_prev_{suffix}"
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _create_control_schema(connection, control_schema)
        base_key = _loc_key("perf:shared")
        await connection.execute(
            f"INSERT INTO \"{control_schema}\".retained_addresses VALUES ($1, 'npi', '1', 'Perf Way')", base_key
        )
        prev_offices, broken_offices, stats_entries = _build_synthetic_scale_offices(base_key)
        await _create_factored_predecessor(connection, prev_schema, prev_offices, [], stats_entries)
        prev_cand_id = uuid4()
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name) VALUES ($1, $2)',
            prev_cand_id,
            prev_schema,
        )
        address_source = PinnedAddressSource(control_schema, "retained_addresses", "b" * 64)
        manifest = SimpleNamespace(generation_id=10, candidate_id=str(prev_cand_id), schema_name=prev_schema)
        started_healthy = time.monotonic()
        healthy_stage, healthy_after = await _run_generation_carry(
            connection, manifest, address_source, prev_offices, control_schema
        )
        assert healthy_after is healthy_stage and time.monotonic() - started_healthy < 5.0
        started_carry = time.monotonic()
        _, repaired_stage = await _run_generation_carry(
            connection, manifest, address_source, broken_offices, control_schema
        )
        pres = repaired_stage.network_preservation
        assert pres is not None and set(pres.carried_network_ids) == {10, 20, 30, 40, 50, 60, 70, 80}
        assert (pres.removed_office_rows, pres.carried_office_rows, repaired_stage.membership_rows) == (6, 800, 20_000)
        assert time.monotonic() - started_carry < 5.0
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}", "{control_schema}" CASCADE')
        await connection.close()


def _build_unique_shrunk_set_fixtures(base_key: str):
    prev_offices = [
        ("npi", f"3010000{idx:03d}", _office_uuid(f"u301:{idx}"), [301, 302], 2, base_key) for idx in range(50)
    ]
    prev_offices.extend(
        ("npi", f"3050000{idx:03d}", _office_uuid(f"u305:{idx}"), [305], 1, base_key) for idx in range(50)
    )
    prev_offices.extend(
        ("npi", f"3060000{idx:03d}", _office_uuid(f"u306:{idx}"), [306], 1, base_key) for idx in range(50)
    )
    # Keep healthy offices in [301, 302] only via shrunk sets (no pre-existing [301, 302] set in stage_sets):
    # offices 0..1 have [301, 302, 305] and offices 2..3 have [301, 302, 305, 306]; remaining 46 have [301] and [302] separately.
    cand_offices = (
        [("npi", f"3010000{idx:03d}", _office_uuid(f"u301:{idx}"), [301, 302, 305], 3, base_key) for idx in range(2)]
        + [
            ("npi", f"3010000{idx:03d}", _office_uuid(f"u301:{idx}"), [301, 302, 305, 306], 4, base_key)
            for idx in range(2, 4)
        ]
        + [("npi", f"3010000{idx:03d}", _office_uuid(f"u301:{idx}"), [301], 1, base_key) for idx in range(4, 50)]
        + [("npi", f"3010000{idx:03d}", _office_uuid(f"u301b:{idx}"), [302], 1, base_key) for idx in range(4, 50)]
    )
    stats_entries = [
        (301, 50, 50, 0, 50),
        (302, 50, 50, 0, 50),
        (305, 50, 50, 0, 50),
        (306, 50, 50, 0, 50),
    ]
    return prev_offices, cand_offices, stats_entries


@pytest.mark.asyncio
async def test_factored_preservation_updates_unique_shrunk_set_in_place():
    suffix = uuid4().hex[:10]
    control_schema, prev_schema = f"pres_shrunk_ctrl_{suffix}", f"pres_shrunk_prev_{suffix}"
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _create_control_schema(connection, control_schema)
        base_key = _loc_key("shrunk:shared")
        await connection.execute(
            f"INSERT INTO \"{control_schema}\".retained_addresses VALUES ($1, 'npi', '1', 'Shrunk Way')", base_key
        )
        prev_offices, cand_offices, stats_entries = _build_unique_shrunk_set_fixtures(base_key)
        await _create_factored_predecessor(connection, prev_schema, prev_offices, [], stats_entries)
        prev_cand_id = uuid4()
        await connection.execute(
            f'INSERT INTO "{control_schema}".network_membership_candidate(candidate_id, schema_name) VALUES ($1, $2)',
            prev_cand_id,
            prev_schema,
        )
        address_source = PinnedAddressSource(control_schema, "retained_addresses", "b" * 64)
        manifest = SimpleNamespace(generation_id=10, candidate_id=str(prev_cand_id), schema_name=prev_schema)
        async with connection.transaction():
            initial_stage = await _stage_candidate_factored(connection, address_source, cand_offices, [])
            repaired_stage = await apply_network_generation_preservation(
                connection,
                manifest,
                initial_stage,
                approved_revision=1,
                catalog_bindings=None,
                control_schema=control_schema,
            )
            pres = repaired_stage.network_preservation
            assert pres is not None
            assert pres.broken_network_ids == (305, 306)
            assert pres.removed_office_rows == 6
            assert pres.carried_office_rows == 100
            assert await _query_factored_npi_counts(connection, repaired_stage) == {
                301: 50,
                302: 50,
                305: 50,
                306: 50,
            }
            sets_rows = await connection.fetch(
                f'SELECT network_ids FROM pg_temp."{repaired_stage.factored_sets_table}" ORDER BY network_ids'
            )
            assert [entry["network_ids"] for entry in sets_rows] == [[301], [301, 302], [302], [305], [306]]
            actual_rows = await connection.fetchval(
                f'SELECT COALESCE(sum(membership_rows), 0)::bigint FROM pg_temp."{repaired_stage.table_name}"'
            )
            assert repaired_stage.membership_rows == actual_rows == initial_stage.membership_rows - 6 + 100
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}", "{control_schema}" CASCADE')
        await connection.close()


async def _seed_binding_helper_tables(connection, prev_schema: str, *, prev_has_pk: bool, binding_has_pk: bool):
    from process.registry_network_preservation import _has_office_triple_primary_key

    pk_clause = ", PRIMARY KEY (provider_system, provider_id, location_id)" if prev_has_pk else ""
    await connection.execute(f'CREATE SCHEMA "{prev_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{prev_schema}".provider_location_binding(
          provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
          location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL{pk_clause}
        )"""
    )
    temp_pk = ", PRIMARY KEY (provider_system, provider_id, location_id)" if binding_has_pk else ""
    await connection.execute(
        f"""CREATE TEMP TABLE p2l_bindings(
          provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
          location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL{temp_pk}
        ) ON COMMIT DROP"""
    )
    await connection.execute("CREATE TEMP TABLE p2l_keys(location_key varchar(64) PRIMARY KEY) ON COMMIT DROP")
    assert await _has_office_triple_primary_key(connection, "pg_temp.p2l_bindings") is binding_has_pk


async def _assert_prune_and_carry_parity(connection, prev_ns: str, offices, *, binding_has_pk: bool):
    from process.registry_network_preservation import (
        _has_office_triple_primary_key,
        _insert_missing_carried_bindings,
        _prune_orphaned_bindings,
    )

    await connection.execute(
        f"INSERT INTO pg_temp.p2l_bindings SELECT * FROM ONLY {prev_ns}.provider_location_binding "
        "WHERE location_id = ANY($1::uuid[])",
        offices[:2],
    )
    await connection.execute("INSERT INTO pg_temp.p2l_stage_mem VALUES ('npi', '1000000000', $1)", offices[0])
    await connection.execute(
        "INSERT INTO pg_temp.p2l_removed VALUES ('npi', '1000000000', $1), ('npi', '1000000001', $2)",
        offices[0],
        offices[1],
    )
    await _prune_orphaned_bindings(connection, "pg_temp.p2l_bindings", "pg_temp.p2l_removed", "pg_temp.p2l_stage_mem")
    assert await connection.fetchval(
        "SELECT array_agg(location_id ORDER BY location_id) FROM pg_temp.p2l_bindings"
    ) == [offices[0]]
    await connection.execute("DELETE FROM pg_temp.p2l_removed WHERE location_id = $1", offices[1])
    await _prune_orphaned_bindings(connection, "pg_temp.p2l_bindings", "pg_temp.p2l_removed", "pg_temp.p2l_stage_mem")
    assert await connection.fetchval(
        "SELECT array_agg(location_id ORDER BY location_id) FROM pg_temp.p2l_bindings"
    ) == [offices[0]]
    carried_sql = (
        f"SELECT DISTINCT provider_system, provider_id, location_id FROM ONLY {prev_ns}.provider_location_binding"
    )
    assert (
        await _insert_missing_carried_bindings(
            connection, prev_ns, "pg_temp.p2l_bindings", "pg_temp.p2l_keys", carried_sql
        )
        == 3
    )
    assert await connection.fetchval("SELECT count(*) FROM pg_temp.p2l_bindings") == 4
    assert await connection.fetchval("SELECT count(*) FROM pg_temp.p2l_keys") == 3
    assert (
        await _insert_missing_carried_bindings(
            connection, prev_ns, "pg_temp.p2l_bindings", "pg_temp.p2l_keys", carried_sql
        )
        == 0
    )
    empty_sql = (
        f"SELECT provider_system, provider_id, location_id FROM ONLY {prev_ns}.provider_location_binding WHERE false"
    )
    assert (
        await _insert_missing_carried_bindings(
            connection, prev_ns, "pg_temp.p2l_bindings", "pg_temp.p2l_keys", empty_sql
        )
        == 0
    )
    assert await _has_office_triple_primary_key(connection, "pg_temp.p2l_bindings") is binding_has_pk


@pytest.mark.asyncio
@pytest.mark.parametrize("binding_has_pk", [False, True])
async def test_preservation_bindings_helpers_keep_pkless_stage_and_match_parity(binding_has_pk):
    """Prune and carry helpers match PK parity across overlaps and empty inputs without adding a temp PK."""
    prev_schema = f"pres_p2l_{uuid4().hex[:10]}"
    offices = [_office_uuid(f"p2l:{idx}") for idx in range(4)]
    loc_keys = [_loc_key(f"p2l:k:{idx}") for idx in range(4)]
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            await _seed_binding_helper_tables(connection, prev_schema, prev_has_pk=True, binding_has_pk=binding_has_pk)
            await connection.copy_records_to_table(
                "provider_location_binding",
                schema_name=prev_schema,
                columns=BINDING_COLUMNS,
                records=[
                    ("npi", f"100000000{idx}", offices[idx], loc_keys[idx], "npi", f"100000000{idx}")
                    for idx in range(4)
                ],
            )
            await connection.execute(
                "CREATE TEMP TABLE p2l_stage_mem(provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL) ON COMMIT DROP;"
                "CREATE TEMP TABLE p2l_removed(provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL) ON COMMIT DROP;"
            )
            await _assert_prune_and_carry_parity(connection, f'"{prev_schema}"', offices, binding_has_pk=binding_has_pk)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("unrelated_pk", [False, True])
async def test_preservation_bindings_missing_prev_pk_falls_back_safely(unrelated_pk):
    """A predecessor table lacking the office-triple PK falls back to the PK-backed ON CONFLICT path."""
    from process.registry_network_preservation import (
        _has_office_triple_primary_key,
        _insert_missing_carried_bindings,
    )

    prev_schema = f"pres_p2l_fb_{uuid4().hex[:10]}"
    prev_ns = f'"{prev_schema}"'
    office_id = _office_uuid("p2l:dup")
    loc_key = _loc_key("p2l:dup:k")
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            await _seed_binding_helper_tables(connection, prev_schema, prev_has_pk=False, binding_has_pk=False)
            if unrelated_pk:
                await connection.execute(
                    f'ALTER TABLE "{prev_schema}".provider_location_binding ADD COLUMN row_id serial PRIMARY KEY'
                )
            await connection.copy_records_to_table(
                "provider_location_binding",
                schema_name=prev_schema,
                columns=BINDING_COLUMNS,
                records=[
                    ("npi", "1000000099", office_id, loc_key, "npi", "1000000099"),
                    ("npi", "1000000099", office_id, loc_key, "npi", "1000000099"),
                ],
            )
            carried_sql = f"SELECT DISTINCT provider_system, provider_id, location_id FROM ONLY {prev_ns}.provider_location_binding"
            inserted = await _insert_missing_carried_bindings(
                connection, prev_ns, "pg_temp.p2l_bindings", "pg_temp.p2l_keys", carried_sql
            )
            assert inserted == 1
            assert await connection.fetchval("SELECT count(*) FROM pg_temp.p2l_bindings") == 1
            assert await _has_office_triple_primary_key(connection, "pg_temp.p2l_bindings") is True
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}" CASCADE')
        await connection.close()
