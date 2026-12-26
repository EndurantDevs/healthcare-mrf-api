# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL verification tests for VACUUM FREEZE, COPY FREEZE, and parallel final validation."""

from __future__ import annotations

import json
import logging
import struct
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_compact_dependencies as compact_deps
from process import network_compact_preparation as compact_prep
from process import network_compact_readiness as compact_readiness
from process import network_compact_validation as compact_val
from process import network_em_provider_inputs as em_inputs
from process import network_factored_membership as factored_membership
from process import network_final_validation_parallel as final_parallel
from process import network_membership_validation as membership_validation
from process import network_phase_transactions as phases
from process import network_stats
from process import network_stats_native as stats_native
from process import registry_network_import_runtime as import_runtime
from process.network_compact_layout import (
    INDEPENDENT_STORAGE,
    INDEPENDENT_STORAGE_KEY,
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_compact_offices import CompactOfficeSources
from process.network_stats_contract import (
    SPECIALTY_TABLE,
    STATE_SPECIALTY_TABLE,
    STATE_TABLE,
    SUMMARY_TABLE,
)
from process.network_stats_sql import create_stats_tables_sql
from process.registry_source_retention import RegistrySourceRetentionError
from tests.test_network_factored_stage6_postgres import (
    _create_factored_test_env,
    _loc_key,
    _seed_factored_candidate,
    _test_dsn,
)

pytestmark = pytest.mark.asyncio


def _pool_factory(dsn: str):
    @asynccontextmanager
    async def _open(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return _open


async def _seed_vacuum_fixture_tables(conn: asyncpg.Connection, schema_name: str) -> None:
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(f'CREATE TABLE "{schema_name}".large_toast_tbl (id integer PRIMARY KEY, body text NOT NULL)')
    await conn.execute(
        f'INSERT INTO "{schema_name}".large_toast_tbl '
        "SELECT g, md5(g::text) || repeat(md5((g * 7)::text), 400) FROM generate_series(1, 200) g"
    )
    await conn.execute(f'CREATE TABLE "{schema_name}".small_analyzed_tbl (id integer PRIMARY KEY, label text NOT NULL)')
    await conn.execute(
        f"INSERT INTO \"{schema_name}\".small_analyzed_tbl SELECT g, 'val-' || g::text FROM generate_series(1, 50) g"
    )
    await conn.execute(f'ANALYZE "{schema_name}".small_analyzed_tbl')
    await conn.execute(f'CREATE TABLE "{schema_name}".empty_tbl (id integer PRIMARY KEY)')
    await conn.execute(
        f'CREATE TABLE "{schema_name}".network_membership_suppressed (id integer PRIMARY KEY, note text NOT NULL)'
    )
    await conn.execute(
        f'INSERT INTO "{schema_name}".network_membership_suppressed '
        "SELECT g, 'sup-' || g::text FROM generate_series(1, 25) g"
    )


async def test_vacuum_freeze_toast_lpt_empty_skip_and_pg_stats_clean(caplog, monkeypatch):
    """VACUUM FREEZE orders by heap+TOAST bytes, skips ANALYZE on 0-byte/retention/pg_stats tables, and hoists lock_timeout."""
    dsn, tag = _test_dsn(), uuid4().hex[:8]
    schema_name = f"vac_p1_{tag}"
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_vacuum_fixture_tables(conn, schema_name)
        table_pairs = [
            (schema_name, "empty_tbl"),
            (schema_name, "large_toast_tbl"),
            (schema_name, "network_membership_suppressed"),
            (schema_name, "small_analyzed_tbl"),
        ]
        ordered_pairs, nonempty_count = await import_runtime._ordered_vacuum_table_plan(conn, table_pairs)
        assert ordered_pairs[0] == (schema_name, "large_toast_tbl") and nonempty_count == 3

        if conn.get_server_version().major >= 15:
            await conn.execute("SELECT pg_catalog.pg_stat_force_next_flush()")
        table_oid = await conn.fetchval("SELECT to_regclass($1)::oid", f'"{schema_name}".small_analyzed_tbl')
        await conn.execute("SELECT pg_catalog.pg_stat_reset_single_table_counters($1)", table_oid)
        if conn.get_server_version().major >= 15:
            await conn.execute("SELECT pg_catalog.pg_stat_force_next_flush()")

        analyzed_clean = await import_runtime._analyzed_clean_tables(conn, table_pairs)
        assert (schema_name, "empty_tbl") in analyzed_clean
        assert (schema_name, "small_analyzed_tbl") in analyzed_clean
        assert (schema_name, "large_toast_tbl") not in analyzed_clean

        recorded_calls: list[tuple[tuple[str, str], bool]] = []
        orig_target = import_runtime._vacuum_freeze_target

        async def _spied_target(worker_conn, target, *, analyze=True, has_bounded_timeout=False):
            recorded_calls.append((target, analyze))
            assert has_bounded_timeout is True
            return await orig_target(worker_conn, target, analyze=analyze, has_bounded_timeout=has_bounded_timeout)

        monkeypatch.setattr(import_runtime, "_vacuum_freeze_target", _spied_target)
        handoff_by_field = {"tables": [{"schema": schema, "name": tbl} for schema, tbl in table_pairs]}
        caplog.clear()
        with caplog.at_level(logging.INFO):
            frozen = await import_runtime.vacuum_freeze_handoff_tables(
                conn, handoff_by_field, pool_factory=_pool_factory(dsn)
            )
        assert frozen == tuple(sorted(table_pairs))
        assert {tbl: did_analyze for (_sch, tbl), did_analyze in recorded_calls} == {
            "large_toast_tbl": True,
            "small_analyzed_tbl": False,
            "empty_tbl": False,
            "network_membership_suppressed": False,
        }
        empty_reltuples = await conn.fetchval(
            "SELECT reltuples FROM pg_catalog.pg_class WHERE oid = to_regclass($1)", f'"{schema_name}".empty_tbl'
        )
        assert empty_reltuples == 0
        assert any("label='handoff_vacuum_freeze'" in msg and "analyzed=1" in msg for msg in caplog.messages)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def _binary_copy_specialty_row(network_id: int, specialty_id: int) -> bytes:
    """Encode one PostgreSQL binary COPY row for network_stats_specialty."""
    header = b"PGCOPY\n\xff\r\n\x00" + struct.pack("!II", 0, 0)
    int_fields = [struct.pack("!ii", 4, val) for val in (network_id, specialty_id, 5, 5, 3, 4, 4)]
    fields = [*int_fields, struct.pack("!ih", 2, 1)]
    return header + struct.pack("!h", len(fields)) + b"".join(fields) + struct.pack("!h", -1)


async def _assert_frozen_set_dict(conn: asyncpg.Connection, schema_name: str) -> None:
    """Verify copy_factored_sets_to_temp freezes rows in logged network_set_dict."""
    from process import network_fhir_typed_mapping as typed_mapping

    set_interner_cls = typed_mapping._native_mapping_class("FactoredNetworkSetInterner")
    if set_interner_cls is None:
        return
    interner = set_interner_cls()
    interner.intern([10, 20])
    interner.intern([20, 30])
    async with conn.transaction(isolation="repeatable_read"):
        copied = await factored_membership.copy_factored_sets_to_temp(
            conn, factored_membership.FACTORED_SET_DICT_TABLE, interner, schema_name=schema_name
        )
        assert copied == 2
    stored_sets = await conn.fetch(
        f'SELECT network_set_id, network_ids FROM "{schema_name}".network_set_dict ORDER BY network_set_id'
    )
    assert [list(entry["network_ids"]) for entry in stored_sets] == [[10, 20], [20, 30]]
    await conn.execute(f'VACUUM (FREEZE) "{schema_name}".network_set_dict')
    assert (
        await conn.fetchval(
            "SELECT relallvisible > 0 FROM pg_catalog.pg_class WHERE oid = to_regclass($1)",
            f'"{schema_name}".network_set_dict',
        )
        is True
    )


async def _assert_preexisting_factored_slice_copy_freeze(conn: asyncpg.Connection, tag: str) -> None:
    """Verify prepare_v2_slices_factored freezes pre-existing autocommit-truncated tables without 55000."""
    control = f"cf_s2_{tag}"
    created_schemas = [control]
    try:
        async with conn.transaction():
            address_source = await _create_factored_test_env(conn, control, (10, 11))
            office_entries = [
                ("npi", "1000000001", uuid4(), [10, 11], 2, _loc_key("cf-s2-1")),
                ("npi", "1000000002", uuid4(), [10], 1, _loc_key("cf-s2-2")),
            ]
            await conn.copy_records_to_table(
                "retained_addresses",
                schema_name=control,
                columns=("location_key", "entity_type", "entity_id", "postal_address"),
                records=[
                    (office_entries[0][5], "npi", "1000000001", "addr 1"),
                    (office_entries[1][5], "npi", "1000000002", "addr 2"),
                ],
            )
            copy_target, _sealed, _ret = await _seed_factored_candidate(conn, control, address_source, office_entries)
            created_schemas.append(copy_target.schema_name)
        ns = f'"{copy_target.schema_name}"'
        await conn.execute(
            f"CREATE TABLE {ns}.network_office_dict ("
            "office_id integer NOT NULL, location_key varchar(64) NOT NULL, network_ids integer[] NOT NULL)"
        )
        await conn.execute(
            f"CREATE TABLE {ns}.network_slice_ref ("
            "network_id integer NOT NULL, office_bucket integer NOT NULL, artifact_candidate_id uuid NOT NULL, "
            "slice_id uuid NOT NULL, row_count bigint NOT NULL, content_sha256 text NOT NULL, "
            "office_ids integer[] NOT NULL)"
        )
        await conn.execute(f"TRUNCATE {ns}.network_office_dict, {ns}.network_slice_ref")
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            slices, edges = await factored_membership.prepare_v2_slices_factored(conn, copy_target)
        assert slices >= 2 and edges == 3
        await conn.execute(f"TRUNCATE {ns}.network_office_dict, {ns}.network_slice_ref")
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await conn.fetchval("SELECT pg_catalog.pg_export_snapshot()")
            slices_snap, edges_snap = await factored_membership.prepare_v2_slices_factored(conn, copy_target)
        assert (slices_snap, edges_snap) == (slices, edges)
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_copy_freeze_multi_batch_stats_and_set_dict_in_repeatable_read():
    """COPY WITH (FREEZE) freezes non-empty multi-batch stats, set_dict, and pre-existing slice tables in RR."""
    dsn, tag = _test_dsn(), uuid4().hex[:8]
    schema_name = f"cf_p2_{tag}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        for ddl in create_stats_tables_sql(schema_name):
            await conn.execute(ddl)
        await factored_membership.create_factored_membership_tables(conn, f'"{schema_name}"')
        assert await stats_native.has_truncated_stats_tables_for_freeze(conn, schema_name) is False

        async with conn.transaction(isolation="repeatable_read"):
            can_freeze = await stats_native.has_truncated_stats_tables_for_freeze(conn, schema_name)
            assert can_freeze is True
            for net_id in (10, 20):
                await network_stats._copy_stats_binary_table(
                    conn,
                    schema_name,
                    SPECIALTY_TABLE,
                    network_stats.SPECIALTY_COLUMNS,
                    _binary_copy_specialty_row(net_id, 1),
                    should_freeze=True,
                )
        assert await conn.fetchval(f'SELECT count(*) FROM "{schema_name}".{SPECIALTY_TABLE}') == 2
        async with conn.transaction(isolation="repeatable_read"):
            await conn.fetchval("SELECT pg_catalog.pg_export_snapshot()")
            assert await stats_native.has_truncated_stats_tables_for_freeze(conn, schema_name) is False
        await conn.execute(f'VACUUM (FREEZE) "{schema_name}".{SPECIALTY_TABLE}')
        assert (
            await conn.fetchval(
                "SELECT relallvisible > 0 FROM pg_catalog.pg_class WHERE oid = to_regclass($1)",
                f'"{schema_name}".{SPECIALTY_TABLE}',
            )
            is True
        )
        await _assert_frozen_set_dict(conn, schema_name)
        await _assert_preexisting_factored_slice_copy_freeze(conn, tag)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _persist_ready_v2_slices(conn: asyncpg.Connection, control: str, address_source, copy_target, cand_dict):
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        report, slices = await compact_prep._validated_slices(
            conn, copy_target, address_source, cand_dict, control, CompactOfficeSources(address_source)
        )
        slice_digest = await compact_deps.compact_slice_ref_digest(
            conn, copy_target.schema_name, include_reuse_keys=True
        )
        index_digest = await compact_readiness.compact_index_digest(
            conn, copy_target.schema_name, candidate=cand_dict, slice_version=2
        )
        scope = membership_validation._scope_report(cand_dict, address_source)
        canonical_readiness = compact_prep._slice_readiness(scope, report, slices)
        serving_readiness_by_field = {
            "component": compact_readiness.COMPONENT,
            "readiness_revision": 1,
            "ready": True,
            "scope": scope,
            "index_profile": "compact_membership",
            "index_definition_revision": 2,
            "index_definition_sha256": index_digest,
            "address_artifact": {"kind": "synthetic"},
            "edge_artifacts": [{"candidate_id": copy_target.candidate_id, "schema_name": copy_target.schema_name}],
            "slice_ref_sha256": slice_digest,
            "slice_contract_version": 2,
            "office_dict_network_ids": True,
            "slice_ref_revision": 2,
        }
        await compact_prep._persist_ready_candidate(
            conn, copy_target, control, report, canonical_readiness, serving_readiness_by_field
        )


async def _seed_ready_v2_candidate(conn: asyncpg.Connection, control: str):
    """Create and persist a complete ready factored v2 candidate for final validation tests."""
    network_ids = (10, 11, 12, 13, 14)
    async with conn.transaction():
        address_source = await _create_factored_test_env(conn, control, network_ids)
        office_entries = []
        address_records = []
        for idx in range(1, 31):
            lkey = _loc_key(f"finval-office-{idx}")
            prov_id = f"{1000000000 + idx}"
            nets = list(network_ids[: 2 + (idx % 3)])
            office_entries.append(("npi", prov_id, uuid4(), nets, len(nets), lkey))
            address_records.append((lkey, "npi", prov_id, "synthetic address"))
        await conn.copy_records_to_table(
            "retained_addresses",
            schema_name=control,
            columns=("location_key", "entity_type", "entity_id", "postal_address"),
            records=address_records,
        )
        copy_target, sealed, _ret = await _seed_factored_candidate(conn, control, address_source, office_entries)
        cand_dict = dict(sealed)
    await _persist_ready_v2_slices(conn, control, address_source, copy_target, cand_dict)
    ready_cand_by_field = dict(
        await conn.fetchrow(
            f'SELECT * FROM "{control}".network_membership_candidate WHERE candidate_id=$1',
            UUID(copy_target.candidate_id),
        )
    )
    layout = bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(copy_target.schema_name, "network_slice_ref"),
            CompactAddressRelation(control, "retained_addresses"),
            (CompactEdgeArtifact(copy_target.candidate_id, copy_target.schema_name),),
        ),
        2,
        has_dict_network_ids=True,
    )
    return copy_target, ready_cand_by_field, layout


def _patch_final_validation_layout(monkeypatch, layout) -> None:
    monkeypatch.setattr(final_parallel, "is_typed_candidate", lambda _cand: True)
    monkeypatch.setattr(final_parallel, "pinned_candidate_layout", AsyncMock(return_value=layout))
    monkeypatch.setattr(final_parallel, "verify_candidate_em_provider_inputs", AsyncMock(return_value=None))
    monkeypatch.setattr(
        final_parallel, "compact_readiness", lambda _c, rep, _s: (rep["candidate_readiness"], rep["serving_readiness"])
    )
    monkeypatch.setattr(compact_val, "is_typed_candidate", lambda _cand: True)
    monkeypatch.setattr(compact_val, "pinned_candidate_layout", AsyncMock(return_value=layout))
    monkeypatch.setattr(
        compact_val, "compact_readiness", lambda _c, rep, _s: (rep["candidate_readiness"], rep["serving_readiness"])
    )
    monkeypatch.setattr(em_inputs, "verify_candidate_em_provider_inputs", AsyncMock(return_value=None))


async def _assert_final_validation_errors(
    conn: asyncpg.Connection, dsn: str, copy_target, ready_cand_by_field: dict, control: str
) -> None:
    bad_slice_by_field = dict(ready_cand_by_field)
    bad_report_by_field = json.loads(ready_cand_by_field["validation_json"])
    bad_report_by_field["serving_readiness"]["slice_ref_sha256"] = "0" * 64
    bad_slice_by_field["validation_json"] = json.dumps(bad_report_by_field)
    with (
        phases.network_worker_pool_factory(_pool_factory(dsn)),
        pytest.raises(compact_readiness.NetworkCompactReadinessError),
    ):
        async with conn.transaction(isolation="repeatable_read"):
            await membership_validation.validate_network_candidate_final(
                conn, copy_target, bad_slice_by_field, control, is_top_level_snapshot=True
            )

    await conn.execute(
        f'DELETE FROM "{copy_target.schema_name}".network_office_membership '
        f'WHERE ctid IN (SELECT ctid FROM "{copy_target.schema_name}".network_office_membership LIMIT 1)'
    )
    with phases.network_worker_pool_factory(_pool_factory(dsn)), pytest.raises(RegistrySourceRetentionError):
        async with conn.transaction(isolation="repeatable_read"):
            await membership_validation.validate_network_candidate_final(
                conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=True
            )


async def test_parallel_final_validation_parity_savepoint_safety_and_errors(caplog, monkeypatch):
    """Parallel final validation matches serial 0/0, avoids 25001 in savepoints, and propagates exact errors."""
    dsn = _test_dsn()
    control = f"finval_ctl_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    created_schemas = [control]
    try:
        copy_target, ready_cand_by_field, layout = await _seed_ready_v2_candidate(conn, control)
        created_schemas.append(copy_target.schema_name)
        gens_by_source = json.loads(ready_cand_by_field["source_generations"])
        gens_by_source[INDEPENDENT_STORAGE_KEY] = INDEPENDENT_STORAGE
        gens_by_source["imported_source_inventory"] = "synthetic"
        ready_cand_by_field["source_generations"] = json.dumps(gens_by_source)
        _patch_final_validation_layout(monkeypatch, layout)

        caplog.clear()
        with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_pool_factory(dsn)):
            async with conn.transaction(isolation="repeatable_read"):
                par_validation = await membership_validation.validate_network_candidate_final(
                    conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=True
                )
        assert any("label='final_validation'" in msg and "parallel=1" in msg for msg in caplog.messages)

        caplog.clear()
        with caplog.at_level(logging.INFO):
            async with conn.transaction(isolation="repeatable_read"):
                ser_validation = await membership_validation.validate_network_candidate_final(
                    conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=True
                )
        assert any("label='final_validation'" in msg and "parallel=0" in msg for msg in caplog.messages)
        assert par_validation == ser_validation

        caplog.clear()
        with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_pool_factory(dsn)):
            async with conn.transaction(isolation="repeatable_read"):
                async with conn.transaction():
                    sp_validation = await membership_validation.validate_network_candidate_final(
                        conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=False
                    )
        assert any("label='final_validation'" in msg and "parallel=0" in msg for msg in caplog.messages)
        assert sp_validation == ser_validation

        await _assert_final_validation_errors(conn, dsn, copy_target, ready_cand_by_field, control)
    finally:
        for schema_name in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def test_parallel_final_validation_non_independent_chunks_and_errors(caplog, monkeypatch):
    """Non-independent multi-chunk parallel final validation matches serial 0/0 and rejects mismatches."""
    from process import registry_typed_membership_parity as parity_mod

    dsn = _test_dsn()
    control = f"finval_ni_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    created_schemas = [control]
    try:
        copy_target, ready_cand_by_field, layout = await _seed_ready_v2_candidate(conn, control)
        created_schemas.append(copy_target.schema_name)
        ns = f'"{copy_target.schema_name}"'
        await conn.execute(
            f"INSERT INTO {ns}.network_membership(network_id, provider_system, provider_id, location_id, evidence_id) "
            f"SELECT net.network_id, m.provider_system, m.provider_id, m.location_id, "
            f"'ev-' || net.network_id || '-' || m.provider_id "
            f"FROM {ns}.network_office_membership m "
            f"JOIN {ns}.network_set_dict s USING (network_set_id) "
            f"CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id)"
        )
        await parity_mod.create_order_index(
            conn, f"{ns}.network_membership", "network_membership_order_idx", allow_populated=True
        )
        gens_by_source = json.loads(ready_cand_by_field["source_generations"])
        gens_by_source.pop(INDEPENDENT_STORAGE_KEY, None)
        gens_by_source["imported_source_inventory"] = "synthetic"
        ready_cand_by_field["source_generations"] = json.dumps(gens_by_source)
        _patch_final_validation_layout(monkeypatch, layout)
        monkeypatch.setattr(compact_val, "_VALIDATION_CHUNK_ROWS", 5)

        caplog.clear()
        with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_pool_factory(dsn)):
            async with conn.transaction(isolation="repeatable_read"):
                par_validation = await membership_validation.validate_network_candidate_final(
                    conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=True
                )
        assert any("label='final_validation'" in msg and "parallel=1" in msg for msg in caplog.messages)
        async with conn.transaction(isolation="repeatable_read"):
            ser_validation = await membership_validation.validate_network_candidate_final(
                conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=True
            )
        assert par_validation == ser_validation

        await conn.execute(
            f"DELETE FROM {ns}.network_membership WHERE ctid IN (SELECT ctid FROM {ns}.network_membership LIMIT 1)"
        )
        with (
            phases.network_worker_pool_factory(_pool_factory(dsn)),
            pytest.raises(compact_readiness.NetworkCompactReadinessError),
        ):
            async with conn.transaction(isolation="repeatable_read"):
                await membership_validation.validate_network_candidate_final(
                    conn, copy_target, ready_cand_by_field, control, is_top_level_snapshot=True
                )
    finally:
        for schema_name in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()
