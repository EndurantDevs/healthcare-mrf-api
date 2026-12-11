# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end PostgreSQL parity tests for Stage 4/6A factored FHIR hyperedges (v6) vs legacy pairs (v5)."""

import os
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from process import network_fhir_typed_hyperedge as hyperedge
from process import network_fhir_typed_hyperedge_mapping as hyperedge_mapping
from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_source as typed_source
from process.ext.address_canon import CURRENT_ADDRESS_CANON_RULESET_VERSION
from process.network_fhir_plan_tier_graph import PLAN_EVIDENCE_DDL
from process.network_fhir_typed_capture import LEGACY_TABLES, TABLES, _create_typed_capture_stage
from process.network_fhir_typed_contract import ADDRESS_FIELDS, CELL_COLUMNS, HYPEREDGE_KINDS
from tests.test_network_fhir_typed_bulk_capture_postgres import (
    _AS_OF,
    _BASE_URI,
    _fixture_wire_rows,
    _high_fanout_role_wire_rows,
    _index_count,
    _wire_row,
)

pytestmark = pytest.mark.asyncio


def _test_dsn():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


async def _populate_stage(connection, stage, wire_rows, source_origin, *, plan_tiers=False):
    plan_table = "plan_evidence_" + uuid4().hex if plan_tiers else None
    if plan_table:
        await connection.execute(f'CREATE TEMP TABLE "{plan_table}" ({PLAN_EVIDENCE_DDL}) ON COMMIT DROP')
    await typed_source._project_page(connection, stage, wire_rows, plan_table=plan_table)
    await typed_source._finalize_stage_table(connection, stage, "cells")
    await typed_source._canonicalize(connection, stage)
    await typed_source._finalize_stage_table(connection, stage, "addresses")
    await typed_source._pairs(connection, stage, source_origin, _AS_OF, plan_tiers=plan_tiers)
    for kind in HYPEREDGE_KINDS if "roles" in stage.names else ("pairs",):
        await typed_source._finalize_stage_table(connection, stage, kind)
    return await typed_source._counts(connection, stage, len(wire_rows))


async def _map_stage_end_to_end(connection, stage, approved_rows, matched_location_ids, generation):
    table_name = "approved_" + uuid4().hex
    await connection.execute(
        f'CREATE TEMP TABLE "{table_name}" (source_key text,source_generation text,network_id integer) ON COMMIT DROP'
    )
    if approved_rows:
        await connection.executemany(
            f'INSERT INTO "{table_name}" VALUES($1,$2,$3)',
            [(net_key, generation, net_id) for net_key, net_id in approved_rows],
        )
    prepared = mapping._PreparedBindingRows(f'pg_temp."{table_name}"', len(approved_rows))
    selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
    await mapping._office_inputs(connection, stage, selected, prepared)
    office_rows = [
        tuple(office_row)
        for office_row in await connection.fetch(
            "SELECT provider_id,location_id,address_key,canonical_identity FROM "
            + selected.relation("offices")
            + " ORDER BY provider_id,location_id"
        )
    ]
    if matched_location_ids:
        await connection.execute(
            f"INSERT INTO {selected.relation('bindings')} "
            "SELECT 'npi',provider_id,location_id,location_id::text,'npi',provider_id "
            f"FROM {selected.relation('offices')} WHERE location_id = ANY($1::uuid[])",
            list(matched_location_ids),
        )
    totals = await mapping._map_pair_rows(connection, stage, selected, prepared, (generation,))
    membership_rows = [
        tuple(member_row)
        for member_row in await connection.fetch(
            "SELECT network_id,provider_system,provider_id,location_id,evidence_id FROM "
            + selected.relation("memberships")
            + " ORDER BY network_id,provider_system,provider_id,location_id,evidence_id"
        )
    ]
    return office_rows, membership_rows, totals


async def _assert_stage_matches_factored_replay(
    connection, stage, source_origin, wire_rows, expected_counts, *, plan_tiers
):
    async with typed_source._workspace(connection, plan_tiers=plan_tiers, factored=True) as replay:
        replay_rows = [{**entry, "plan_network_refs": []} for entry in wire_rows] if plan_tiers else wire_rows
        await typed_source._check_page(connection, replay, replay_rows, _BASE_URI, _AS_OF, plan_tiers=plan_tiers)
        await typed_source._canonicalize(connection, replay, checker=True)
        await typed_source._pairs(connection, replay, source_origin, _AS_OF, checker=True, plan_tiers=plan_tiers)
        await typed_source._same_rows(
            connection,
            stage.relation("cells"),
            replay.relation("cells"),
            CELL_COLUMNS,
            ("resource_type", "resource_id"),
        )
        await typed_source._same_rows(
            connection,
            stage.relation("addresses"),
            replay.relation("addresses"),
            ("raw_key", *ADDRESS_FIELDS, "address_key", "canonical_identity"),
            ("raw_key",),
        )
        for kind in HYPEREDGE_KINDS:
            await typed_source._same_rows(
                connection,
                stage.relation(kind),
                replay.relation(kind),
                hyperedge.HYPEREDGE_COLUMNS[kind],
                hyperedge.HYPEREDGE_KEYS[kind],
            )
        assert await typed_source._counts(connection, replay, len(wire_rows)) == expected_counts


@pytest.mark.parametrize("plan_tiers", [False, True])
async def test_factored_native_producer_matches_sql_and_replay(monkeypatch, plan_tiers):
    """Verify factored deferred capture builds 11 indexes and native producer matches SQL fallback and replay."""
    if hyperedge._native_hyperedge_producer_cls() is None:
        pytest.skip("TypedHyperedgeProducer not built in active extension")
    wire_rows = _fixture_wire_rows(plan_tiers=plan_tiers)
    source_origin = SimpleNamespace(source_uri=_BASE_URI)
    native_schema = "typed_v6_native_" + uuid4().hex
    sql_schema = "typed_v6_sql_" + uuid4().hex
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            native_stage = await _create_typed_capture_stage(connection, native_schema)
            assert native_stage.deferred_indexes == set(TABLES)
            assert await _index_count(connection, native_schema) == 0
            native_counts = await _populate_stage(
                connection, native_stage, wire_rows, source_origin, plan_tiers=plan_tiers
            )
            assert native_stage.deferred_indexes == set()
            assert await _index_count(connection, native_schema) == 11

            monkeypatch.setattr(hyperedge, "_native_hyperedge_producer_cls", lambda: None)
            sql_stage = await _create_typed_capture_stage(connection, sql_schema)
            sql_counts = await _populate_stage(connection, sql_stage, wire_rows, source_origin, plan_tiers=plan_tiers)
            assert native_counts == sql_counts
            for kind in HYPEREDGE_KINDS:
                await typed_source._same_rows(
                    connection,
                    native_stage.relation(kind),
                    sql_stage.relation(kind),
                    hyperedge.HYPEREDGE_COLUMNS[kind],
                    hyperedge.HYPEREDGE_KEYS[kind],
                )
            await _assert_stage_matches_factored_replay(
                connection, native_stage, source_origin, wire_rows, native_counts, plan_tiers=plan_tiers
            )
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{native_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{sql_schema}" CASCADE')
        await connection.close()


def _overlapping_multi_role_wire_rows():
    street_a_by_field = {
        "status": "active",
        "first_line": "100 Main St",
        "city_name": "Boston",
        "state_name": "MA",
        "postal_code": "02110",
        "country_code": "US",
    }
    street_b_by_field = {
        "status": "active",
        "first_line": "200 Oak St",
        "city_name": "Boston",
        "state_name": "MA",
        "postal_code": "02110",
        "country_code": "US",
    }
    return [
        _wire_row("Location", "loc-1a", street_a_by_field),
        _wire_row("Location", "loc-1b", street_a_by_field),
        _wire_row("Location", "loc-2", street_b_by_field),
        _wire_row("Organization", "net-1", {"active": True}),
        _wire_row("Organization", "net-2", {"active": True}),
        _wire_row("Organization", "net-3", {"active": True}),
        _wire_row("Organization", "org-same-npi", {"npi": "1234567893", "active": True}),
        _wire_row("Practitioner", "prac-same-npi", {"npi": "1234567893", "active": True}),
        _wire_row(
            "PractitionerRole",
            "role-a",
            {
                "practitioner_ref": "Practitioner/prac-same-npi",
                "network_refs": ["Organization/net-1", "Organization/net-1", "Organization/net-2"],
                "location_refs": ["Location/loc-1a", "Location/loc-1b", "Location/loc-2"],
            },
        ),
        _wire_row(
            "OrganizationAffiliation",
            "aff-a",
            {
                "participating_organization_ref": "Organization/org-same-npi",
                "network_refs": ["Organization/net-1", "Organization/net-3"],
                "location_refs": ["Location/loc-1a", "Location/loc-2", "Location/loc-2"],
            },
        ),
    ]


@pytest.mark.parametrize(
    "approved_rows",
    [
        [("net-1", 10), ("net-2", 20)],
        [("net-1", 10), ("net-1", 11), ("net-2", 20)],
        [],
    ],
    ids=["standard", "duplicate-approved", "zero-approved"],
)
async def test_factored_native_and_sql_mapping_match_legacy(monkeypatch, approved_rows):
    """Verify factored native, factored SQL fallback, and legacy stages produce identical offices, memberships, and totals."""
    wire_rows = _overlapping_multi_role_wire_rows()
    source_origin = SimpleNamespace(source_uri=_BASE_URI)
    generation = 'gen-"parity"\\2026'
    v5_schema = "typed_parity_v5_" + uuid4().hex
    v6_schema = "typed_parity_v6_" + uuid4().hex
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            v5_stage = await _create_typed_capture_stage(connection, v5_schema, table_names=LEGACY_TABLES)
            v6_stage = await _create_typed_capture_stage(connection, v6_schema, table_names=TABLES)
            assert await _populate_stage(connection, v6_stage, wire_rows, source_origin) == await _populate_stage(
                connection, v5_stage, wire_rows, source_origin
            )
            matched_ids = [
                location_row["location_id"]
                for location_row in await connection.fetch(
                    "SELECT location_id FROM "
                    + v6_stage.relation("locations")
                    + " WHERE location_resource_id IN ('loc-1a','loc-1b')"
                )
            ]
            monkeypatch.setattr(hyperedge_mapping, "_MEMBERSHIP_BATCH_ROWS", 3)
            legacy_outcome = await _map_stage_end_to_end(connection, v5_stage, approved_rows, matched_ids, generation)
            assert (
                await _map_stage_end_to_end(connection, v6_stage, approved_rows, matched_ids, generation)
                == legacy_outcome
            )

            monkeypatch.setattr(mapping, "_native_mapping_class", lambda _name: None)
            assert (
                await _map_stage_end_to_end(connection, v6_stage, approved_rows, matched_ids, generation)
                == legacy_outcome
            )

            if approved_rows:
                monkeypatch.undo()
                unmatched_legacy = await _map_stage_end_to_end(connection, v5_stage, approved_rows, [], generation)
                unmatched_factored = await _map_stage_end_to_end(connection, v6_stage, approved_rows, [], generation)
                assert unmatched_factored == unmatched_legacy
                assert unmatched_factored[1] == []
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{v5_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{v6_schema}" CASCADE')
        await connection.close()


async def test_factored_high_fanout_and_zero_pair_graphs_match_legacy(monkeypatch):
    """Verify factored captures handle zero-pair graphs and bounded high-fan-out batches identically to legacy pairs."""
    source_origin = SimpleNamespace(source_uri=_BASE_URI)
    generation = "gen-edge-cases"
    zero_rows = [_wire_row("Practitioner", "prac-only", {"npi": "1234567893", "active": True})]
    fanout_rows = _high_fanout_role_wire_rows()
    schemas = [f"typed_edge_{idx}_" + uuid4().hex for idx in range(4)]
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            z5 = await _create_typed_capture_stage(connection, schemas[0], table_names=LEGACY_TABLES)
            z6 = await _create_typed_capture_stage(connection, schemas[1], table_names=TABLES)
            assert await _populate_stage(connection, z6, zero_rows, source_origin) == await _populate_stage(
                connection, z5, zero_rows, source_origin
            )
            assert await _map_stage_end_to_end(connection, z6, [("net-00", 1)], [], generation) == (
                await _map_stage_end_to_end(connection, z5, [("net-00", 1)], [], generation)
            )

            f5 = await _create_typed_capture_stage(connection, schemas[2], table_names=LEGACY_TABLES)
            f6 = await _create_typed_capture_stage(connection, schemas[3], table_names=TABLES)
            assert await _populate_stage(connection, f6, fanout_rows, source_origin) == await _populate_stage(
                connection, f5, fanout_rows, source_origin
            )
            all_loc_ids = [
                location_row["location_id"]
                for location_row in await connection.fetch("SELECT location_id FROM " + f6.relation("locations"))
            ]
            approved_bindings = [(f"net-{index:02d}", 100 + index) for index in range(4)]
            monkeypatch.setattr(hyperedge_mapping, "_MEMBERSHIP_BATCH_ROWS", 3)
            assert await _map_stage_end_to_end(connection, f6, approved_bindings, all_loc_ids, generation) == (
                await _map_stage_end_to_end(connection, f5, approved_bindings, all_loc_ids, generation)
            )
    finally:
        for schema in schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await connection.close()


def _cumulative_delta_wire_variants():
    base_rows = _overlapping_multi_role_wire_rows()
    superset_rows = [
        *base_rows,
        _wire_row(
            "PractitionerRole",
            "role-extra",
            {
                "practitioner_ref": "Practitioner/prac-same-npi",
                "network_refs": ["Organization/net-1"],
                "location_refs": ["Location/loc-1a"],
            },
        ),
    ]
    missing_net_rows = [
        entry
        if entry["resource_id"] != "role-a"
        else _wire_row(
            "PractitionerRole",
            "role-a",
            {
                "practitioner_ref": "Practitioner/prac-same-npi",
                "network_refs": ["Organization/net-1"],
                "location_refs": ["Location/loc-1a", "Location/loc-1b", "Location/loc-2"],
            },
        )
        for entry in base_rows
    ]
    altered_addr_rows = [
        entry
        if entry["resource_id"] != "loc-2"
        else _wire_row(
            "Location",
            "loc-2",
            {
                "status": "active",
                "first_line": "999 Moved St",
                "city_name": "Boston",
                "state_name": "MA",
                "postal_code": "02110",
                "country_code": "US",
            },
        )
        for entry in base_rows
    ]
    return base_rows, superset_rows, missing_net_rows, altered_addr_rows


@pytest.mark.parametrize(
    ("old_tables", "new_tables"),
    [
        (LEGACY_TABLES, LEGACY_TABLES),
        (LEGACY_TABLES, TABLES),
        (TABLES, LEGACY_TABLES),
        (TABLES, TABLES),
    ],
    ids=["v5->v5", "v5->v6", "v6->v5", "v6->v6"],
)
async def test_cumulative_delta_positive_check_across_layout_transitions(old_tables, new_tables):
    """Verify has_lost_cumulative_delta_positives detects lost or altered positives across all v5/v6 pairings."""
    source_origin = SimpleNamespace(source_uri=_BASE_URI)
    base_rows, superset_rows, missing_net_rows, altered_addr_rows = _cumulative_delta_wire_variants()
    schemas = [f"typed_delta_{idx}_" + uuid4().hex for idx in range(4)]
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            old_stage = await _create_typed_capture_stage(connection, schemas[0], table_names=old_tables)
            superset_stage = await _create_typed_capture_stage(connection, schemas[1], table_names=new_tables)
            missing_net_stage = await _create_typed_capture_stage(connection, schemas[2], table_names=new_tables)
            altered_addr_stage = await _create_typed_capture_stage(connection, schemas[3], table_names=new_tables)
            await _populate_stage(connection, old_stage, base_rows, source_origin)
            await _populate_stage(connection, superset_stage, superset_rows, source_origin)
            await _populate_stage(connection, missing_net_stage, missing_net_rows, source_origin)
            await _populate_stage(connection, altered_addr_stage, altered_addr_rows, source_origin)

            assert not await hyperedge.has_lost_cumulative_delta_positives(connection, old_stage, superset_stage)
            assert await hyperedge.has_lost_cumulative_delta_positives(connection, old_stage, missing_net_stage)
            assert await hyperedge.has_lost_cumulative_delta_positives(connection, old_stage, altered_addr_stage)

            # A new address ruleset renames office keys, but a missing network is still a loss.
            for successor in (missing_net_stage, altered_addr_stage):
                successor.document = {"address_ruleset": CURRENT_ADDRESS_CANON_RULESET_VERSION}
            assert await hyperedge.has_lost_cumulative_delta_positives(connection, old_stage, missing_net_stage)
            assert not await hyperedge.has_lost_cumulative_delta_positives(connection, old_stage, altered_addr_stage)
    finally:
        for schema in schemas:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await connection.close()
