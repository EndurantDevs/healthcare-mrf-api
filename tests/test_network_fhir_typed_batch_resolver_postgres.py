# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity, spill, collision, and scratch-cleanup tests for unified batch office resolution."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from process import network_binding_scratch_parallel as binding_scratch
from process import network_fhir_typed_batch_lookup as batch_lookup
from process import network_fhir_typed_batch_resolver as batch_resolver
from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_office_lookup as office_lookup
from process import network_phase_transactions as phase_tx
from process import registry_typed_source_stage as typed_stage
from process.network_fhir_retained_capture_contract import registry_location_id
from process.network_fhir_typed_capture import PREFIX
from process.network_fhir_typed_contract import TypedFHIRGraphError
from process.network_phase_transactions import network_worker_pool_factory, phased_transaction
from tests.test_network_binding_scratch_parallel_postgres import _is_advisory_lock_free
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn
from tests.test_network_fhir_typed_predecessor_carry_and_group_dedup_postgres import (
    _binding_sql_for_pairs,
    _pool_factory,
    _run_staged_build,
    _seed_address_table,
    _seed_capture_specs,
    _seed_v7_frozen_capture,
)
from tests.test_network_fhir_typed_predecessor_offices_postgres import _canonical_address_fixture

pytestmark = pytest.mark.asyncio


async def _drop_schemas(conn: asyncpg.Connection, schema_names: list[str]) -> None:
    for schema_name in schema_names:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


async def _scratch_schema_names(conn: asyncpg.Connection) -> set[str]:
    return set(
        await conn.fetchval(
            "SELECT coalesce(array_agg(nspname), ARRAY[]::text[]) FROM pg_catalog.pg_namespace "
            "WHERE nspname ~ $1 OR nspname ~ $2",
            binding_scratch._SCRATCH_SCHEMA_PATTERN,
            office_lookup._PARALLEL_LOOKUP_SCHEMA_PATTERN,
        )
    )


def _parity_capture_specs(ak_a, id_a, ak_b, id_b, ak_missing, id_missing):
    """Build multi-source specs covering single, multi-endpoint, provider-only, unapproved, and unmatched offices."""
    return [
        (
            "src-single",
            "ep-s1",
            "ds-s1",
            [
                ("1000000001", "loc-1", ak_a, id_a, ["net-1", "net-2", "net-unapproved"]),
                ("1000000002", "loc-2", ak_b, id_b, ["net-1"]),
                ("1000000005", "loc-ambig", ak_a, id_a, ["net-1"]),
                ("1000000006", "loc-mismatch", ak_a, id_b, ["net-1"]),
                ("1000000007", "loc-missing", ak_missing, id_missing, ["net-1"]),
            ],
            [("1000000009", "po-s1", "net-1")],
        ),
        (
            "src-multi",
            "ep-m1",
            "ds-m1",
            [
                ("1000000001", "loc-shared", ak_a, id_a, ["net-m1"]),
                ("1000000003", "loc-m1", ak_a, id_a, ["net-m1"]),
            ],
            [],
        ),
        (
            "src-multi",
            "ep-m2",
            "ds-m2",
            [
                ("1000000001", "loc-shared", ak_a, id_a, ["net-m1", "net-m2"]),
                ("1000000004", "loc-m2", ak_b, id_b, ["net-m2"]),
            ],
            [("1000000010", "po-m2", "net-m2")],
        ),
        ("src-multi", "ep-m3", "ds-m3", [], []),
        (
            "src-empty-approved",
            "ep-e1",
            "ds-e1",
            [("1000000001", "loc-e1", ak_a, id_a, ["net-never-approved"])],
            [],
        ),
    ]


async def _seed_multi_page_parity_addresses(conn: asyncpg.Connection, schema_name: str, raw_a, ak_a, raw_b, ak_b):
    """Seed test addresses plus enough filler rows to span >= 2 heap pages for real parallel Tid-Range waves."""
    base_rows = [
        ("lk-1", "1000000001", ak_a, raw_a),
        ("lk-2", "1000000002", ak_b, raw_b),
        ("lk-3", "1000000003", ak_a, raw_a),
        ("lk-4", "1000000004", ak_b, raw_b),
        ("lk-ambig-1", "1000000005", ak_a, raw_a),
        ("lk-ambig-2", "1000000005", ak_a, raw_a),
        ("lk-mismatch", "1000000006", ak_a, raw_a),
    ]
    filler_rows = [(f"lk-pad-{idx}", str(9000000000 + idx), uuid4(), raw_a) for idx in range(250)]
    return await _seed_address_table(conn, schema_name, base_rows + filler_rows)


async def _assert_parallel_scan_waves_parity(
    conn, dsn, recipes, reads_by_cap, approved, address_source, legacy_snap, monkeypatch
) -> None:
    parallel_wave_outcomes: list[bool] = []
    real_waves = batch_lookup.has_run_parallel_address_scan_waves

    async def _spy_waves(*args, **kwargs):
        outcome = await real_waves(*args, **kwargs)
        parallel_wave_outcomes.append(outcome)
        return outcome

    with monkeypatch.context() as mode_mp:
        mode_mp.setattr(office_lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
        mode_mp.setattr(office_lookup, "_ADDRESS_SCAN_CHUNK_BLOCKS", 1)
        mode_mp.setattr(batch_lookup, "has_run_parallel_address_scan_waves", _spy_waves)
        snap_pscan, _, _, _, has_scratch = await _run_staged_build(
            conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
        )
    assert snap_pscan == legacy_snap
    assert has_scratch is True
    assert parallel_wave_outcomes == [True]


async def _assert_paged_and_spill_parity(
    conn, dsn, recipes, reads_by_cap, approved, address_source, legacy_snap, monkeypatch
) -> None:
    snap_serial, can_direct, _, merged_flags, has_scratch = await _run_staged_build(
        conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=False
    )
    assert snap_serial == legacy_snap and can_direct is True and sum(merged_flags) == 3 and has_scratch is False

    with monkeypatch.context() as mode_mp:
        mode_mp.setattr(batch_lookup, "_PARALLEL_PAGED_MIN_ROWS", 1)
        snap_pp, can_direct_pp, _, merged_pp, has_scratch_pp = await _run_staged_build(
            conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
        )
    assert snap_pp == legacy_snap and can_direct_pp is True and sum(merged_pp) == 3 and has_scratch_pp is True

    with monkeypatch.context() as mode_mp:
        mode_mp.setattr(office_lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
        snap_scan, _, _, _, _ = await _run_staged_build(
            conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=False
        )
    assert snap_scan == legacy_snap

    with monkeypatch.context() as mode_mp:
        mode_mp.setattr(batch_resolver, "_MAX_BUFFERED_BYTES", 1)
        mode_mp.setattr(batch_lookup, "_PARALLEL_PAGED_MIN_ROWS", 1)
        snap_spill, can_direct_spill, _, merged_spill, has_scratch_spill = await _run_staged_build(
            conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
        )
    assert (
        snap_spill == legacy_snap and can_direct_spill is True and sum(merged_spill) == 3 and has_scratch_spill is True
    )


async def test_batch_resolver_parity_all_modes_and_spill(monkeypatch):
    """Unified batch resolver matches legacy bit-for-bit across paged, parallel-paged, scan, parallel-scan, and spill."""
    if batch_resolver._native_batch_resolver_classes() is None:
        pytest.skip("Native batch resolver extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"ubr_addr_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_multi_page_parity_addresses(conn, created_schemas[0], raw_a, ak_a, raw_b, ak_b)
        specs = _parity_capture_specs(ak_a, id_a, ak_b, id_b, uuid4(), "999 missing st|nowhere|tx|75001|street")
        recipes, reads_by_cap = await _seed_capture_specs(conn, created_schemas, specs)
        approved = SimpleNamespace(approved_revision=1, generation_id="b" * 64)
        net_pairs_by_source = {
            "src-single": [("net-1", 101), ("net-2", 102)],
            "src-multi": [("net-m1", 201), ("net-m2", 202)],
            "src-empty-approved": [("net-other-only", 301)],
        }
        monkeypatch.setattr(
            mapping,
            "typed_graph_bindings",
            AsyncMock(
                side_effect=lambda _c, app, **_kw: _binding_sql_for_pairs(
                    net_pairs_by_source[app.binding_coordinates.source_id]
                )
            ),
        )
        before_scratches = await _scratch_schema_names(conn)
        with monkeypatch.context() as legacy_mp:
            legacy_mp.setattr(batch_resolver, "can_use_batch_office_resolver", AsyncMock(return_value=False))
            legacy_snap, _, _, _, _ = await _run_staged_build(
                conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=False
            )
        assert legacy_snap["membership_rows"] > 0 and legacy_snap["provider_only_rows"] == 2
        assert len(legacy_snap["bindings"]) == 5

        await _assert_paged_and_spill_parity(
            conn, dsn, recipes, reads_by_cap, approved, address_source, legacy_snap, monkeypatch
        )
        await _assert_parallel_scan_waves_parity(
            conn, dsn, recipes, reads_by_cap, approved, address_source, legacy_snap, monkeypatch
        )
        assert await _scratch_schema_names(conn) == before_scratches
    finally:
        await _drop_schemas(conn, created_schemas)
        await conn.close()


async def _assert_intra_graph_collision_rejected(conn, dsn, created_schemas, approved, address_source, addr_fixtures):
    ak_a, id_a, ak_b, id_b = addr_fixtures
    cap_uuid = uuid4()
    intra_schema = PREFIX + cap_uuid.hex
    created_schemas.append(intra_schema)
    recipe_intra, read_intra = await _seed_v7_frozen_capture(
        conn,
        capture_uuid=cap_uuid,
        source_id="src-intra",
        endpoint_id="ep-i1",
        dataset_id="ds-i1",
        offices_spec=[("2000000001", "loc-1", ak_a, id_a, ["net-1"])],
    )
    same_loc_id = registry_location_id("src-intra", "loc-1")
    await conn.execute(
        f'INSERT INTO "{intra_schema}".source_locations VALUES (1, $1, $2, $3, $4)',
        "loc-1-dup",
        same_loc_id,
        ak_b,
        id_b,
    )
    await conn.execute(
        f'INSERT INTO "{intra_schema}".source_location_sets VALUES (1, ARRAY[1::integer], ARRAY[1::bigint])'
    )
    await conn.execute(
        f'INSERT INTO "{intra_schema}".source_roles VALUES ($1, false, $2, 0, 1)',
        "2000000001",
        "pr-collision",
    )
    with pytest.raises(TypedFHIRGraphError, match="office_collision"):
        await _run_staged_build(
            conn,
            dsn,
            (recipe_intra,),
            {recipe_intra.source_pin.generation_id: read_intra},
            approved,
            address_source,
            manifest=None,
            phased=False,
        )


async def test_batch_resolver_office_collisions(monkeypatch):
    """Unified batch resolver rejects intra-graph and cross-graph office collisions and matches legacy unmatched rules."""
    if batch_resolver._native_batch_resolver_classes() is None:
        pytest.skip("Native batch resolver extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"ubr_coll_addr_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn, created_schemas[0], [("lk-a", "2000000001", ak_a, raw_a), ("lk-b", "2000000001", ak_b, raw_b)]
        )
        approved = SimpleNamespace(approved_revision=1, generation_id="c" * 64)
        monkeypatch.setattr(
            mapping, "typed_graph_bindings", AsyncMock(return_value=_binding_sql_for_pairs([("net-1", 501)]))
        )
        cross_specs = [
            ("src-coll", "ep-1", "ds-c1", [("2000000001", "loc-same", ak_a, id_a, ["net-1"])]),
            ("src-coll", "ep-2", "ds-c2", [("2000000001", "loc-same", ak_b, id_b, ["net-1"])]),
        ]
        recipes_cross, reads_cross = await _seed_capture_specs(conn, created_schemas, cross_specs)
        with pytest.raises(TypedFHIRGraphError, match="office_collision"):
            await _run_staged_build(
                conn, dsn, recipes_cross, reads_cross, approved, address_source, manifest=None, phased=True
            )

        non_collision_specs = [
            ("src-nc", "ep-1", "ds-n1", [("2000000001", "loc-same", ak_a, id_a, ["net-1"])]),
            ("src-nc", "ep-2", "ds-n2", [("2000000001", "loc-same", uuid4(), "missing|x|tx|75001|street", ["net-1"])]),
        ]
        recipes_nc, reads_nc = await _seed_capture_specs(conn, created_schemas, non_collision_specs)
        snap_nc, _, _, _, _ = await _run_staged_build(
            conn, dsn, recipes_nc, reads_nc, approved, address_source, manifest=None, phased=False
        )
        assert len(snap_nc["bindings"]) == 1 and snap_nc["bindings"][0][3] == "lk-a"
        await _assert_intra_graph_collision_rejected(
            conn, dsn, created_schemas, approved, address_source, (ak_a, id_a, ak_b, id_b)
        )
    finally:
        await _drop_schemas(conn, created_schemas)
        await conn.close()


async def _run_decline_to_scan_fallback(
    conn, dsn, recipes, reads_by_cap, approved, address_source, monkeypatch
) -> tuple[dict, list[bool], list[int], list[int]]:
    parallel_paged_outcomes: list[bool] = []
    scan_calls: list[int] = []
    serial_calls: list[int] = []
    orig_parallel_paged = batch_lookup._has_run_batch_parallel_paged
    orig_scan = batch_lookup._run_batch_scan_lookup
    orig_serial = batch_lookup._run_batch_serial_paged

    async def _spy_parallel_paged(*args, **kwargs):
        outcome = await orig_parallel_paged(*args, **kwargs)
        parallel_paged_outcomes.append(outcome)
        return outcome

    async def _spy_scan(*args, **kwargs):
        scan_calls.append(kwargs["requested_count"])
        return await orig_scan(*args, **kwargs)

    async def _spy_serial(*args, **kwargs):
        serial_calls.append(kwargs["requested_count"])
        return await orig_serial(*args, **kwargs)

    monkeypatch.setattr(office_lookup, "_effective_address_scan_threshold", lambda _c, _a: 10)
    monkeypatch.setattr(office_lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
    monkeypatch.setattr(batch_lookup, "_has_run_batch_parallel_paged", _spy_parallel_paged)
    monkeypatch.setattr(batch_lookup, "_run_batch_scan_lookup", _spy_scan)
    monkeypatch.setattr(batch_lookup, "_run_batch_serial_paged", _spy_serial)
    snap, _, _, _, _ = await _run_staged_build(
        conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=False
    )
    return snap, parallel_paged_outcomes, scan_calls, serial_calls


async def test_batch_lookup_parallel_paged_decline_reverts_to_scan_threshold(monkeypatch):
    """When parallel paged lookup declines and requested_count >= _ADDRESS_SCAN_THRESHOLD, real heap scan completes with 0/0 parity."""
    if batch_resolver._native_batch_resolver_classes() is None:
        pytest.skip("Native batch resolver extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"ubr_fb_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn,
            created_schemas[0],
            [("lk-fb-1", "4000000001", ak_a, raw_a), ("lk-fb-2", "4000000002", ak_b, raw_b)],
        )
        specs = [
            (
                "src-fb",
                "ep-fb",
                "ds-fb",
                [
                    ("4000000001", "loc-fb-1", ak_a, id_a, ["net-fb"]),
                    ("4000000002", "loc-fb-2", ak_b, id_b, ["net-fb"]),
                ],
                [],
            )
        ]
        recipes, reads_by_cap = await _seed_capture_specs(conn, created_schemas, specs)
        approved = SimpleNamespace(approved_revision=1, generation_id="b" * 64)
        monkeypatch.setattr(
            mapping, "typed_graph_bindings", AsyncMock(return_value=_binding_sql_for_pairs([("net-fb", 501)]))
        )
        with monkeypatch.context() as legacy_mp:
            legacy_mp.setattr(batch_resolver, "can_use_batch_office_resolver", AsyncMock(return_value=False))
            legacy_snap, _, _, _, _ = await _run_staged_build(
                conn, dsn, recipes, reads_by_cap, approved, address_source, manifest=None, phased=False
            )
        fallback_snap, parallel_outcomes, scan_calls, serial_calls = await _run_decline_to_scan_fallback(
            conn, dsn, recipes, reads_by_cap, approved, address_source, monkeypatch
        )
        assert parallel_outcomes == [False] and scan_calls == [2] and serial_calls == []
        assert fallback_snap == legacy_snap
    finally:
        await _drop_schemas(conn, created_schemas)
        await conn.close()


async def _run_direct_scratch_adoption(
    conn, dsn, recipes, reads_by_cap, approved, address_source, cand_schema, monkeypatch
) -> tuple[str, list[bool]]:
    freeze_outcomes: list[bool] = []
    orig_truncate_freeze = batch_resolver.has_truncated_for_copy_freeze

    async def _spy_truncate_freeze(*args, **kwargs):
        result = await orig_truncate_freeze(*args, **kwargs)
        freeze_outcomes.append(result)
        return result

    monkeypatch.setattr(batch_resolver, "has_truncated_for_copy_freeze", _spy_truncate_freeze)
    read_ctx = SimpleNamespace(
        verified_office_inputs=(address_source, ()),
        source_manifest=None,
        source_witness_runtime=SimpleNamespace(catalog_bindings=None),
        factored_storage=True,
    )
    mode = typed_stage._TypedStageMode(
        source_reader=AsyncMock(side_effect=lambda _c, rec, *_a, **_k: reads_by_cap[rec.source_pin.generation_id]),
        allow_predecessor_reuse=False,
    )
    with network_worker_pool_factory(_pool_factory(dsn)):
        async with phased_transaction(conn):
            phase = phase_tx._phase(conn)
            assert phase is not None
            phase.descriptor = {
                "generation_id": address_source.generation_id,
                "namespace": {"name": address_source.schema_name},
                "table": {"schema_name": address_source.schema_name, "table_name": address_source.table_name},
            }
            stage = await typed_stage._stage_typed_source_recipes(
                conn, recipes, approved, request_id=uuid4(), control_schema="mrf", read_context=read_ctx, mode=mode
            )
            scratch = stage.office_matches.binding_scratch
            assert scratch is not None
            lock_key, scratch_schema = scratch.lock_key, scratch.schema_name
            assert await binding_scratch.has_adopted_scratch_typed_bindings(
                conn, SimpleNamespace(schema_name=cand_schema), stage.office_matches
            )
            binding_rows = await conn.fetch(
                f'SELECT provider_id, location_key FROM "{cand_schema}".provider_location_binding ORDER BY provider_id'
            )
            assert [(entry["provider_id"], entry["location_key"]) for entry in binding_rows] == [
                ("3000000001", "lk-1"),
                ("3000000002", "lk-2"),
            ]
            assert await conn.fetchval("SELECT to_regnamespace($1::text) IS NULL", f'"{scratch_schema}"')
            await typed_stage.drop_typed_source_stage(conn, stage)
            return lock_key, freeze_outcomes


async def test_batch_resolver_direct_scratch_adoption(monkeypatch):
    """Direct COPY FREEZE binding scratch adopts atomically into candidate schema and releases advisory locks."""
    if batch_resolver._native_batch_resolver_classes() is None:
        pytest.skip("Native batch resolver extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    cand_schema = f"ubr_cand_{suffix}"
    created_schemas = [f"ubr_adopt_addr_{suffix}", cand_schema]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn, created_schemas[0], [("lk-1", "3000000001", ak_a, raw_a), ("lk-2", "3000000002", ak_b, raw_b)]
        )
        await conn.execute(f'CREATE SCHEMA "{cand_schema}"')
        specs = [
            ("src-a", "ep-1", "ds-1", [("3000000001", "loc-1", ak_a, id_a, ["net-1"])]),
            ("src-b", "ep-2", "ds-2", [("3000000002", "loc-2", ak_b, id_b, ["net-2"])]),
        ]
        recipes, reads_by_cap = await _seed_capture_specs(conn, created_schemas, specs)
        approved = SimpleNamespace(approved_revision=1, generation_id="d" * 64)
        net_pairs_by_source = {"src-a": [("net-1", 701)], "src-b": [("net-2", 702)]}
        monkeypatch.setattr(
            mapping,
            "typed_graph_bindings",
            AsyncMock(
                side_effect=lambda _c, app, **_kw: _binding_sql_for_pairs(
                    net_pairs_by_source[app.binding_coordinates.source_id]
                )
            ),
        )
        from process.network_compact_layout import CompactAddressRelation

        addr_rel = CompactAddressRelation(address_source.schema_name, address_source.table_name)
        monkeypatch.setattr(phase_tx, "_repin", AsyncMock(return_value=addr_rel))
        lock_key, freeze_outcomes = await _run_direct_scratch_adoption(
            conn, dsn, recipes, reads_by_cap, approved, address_source, cand_schema, monkeypatch
        )
        assert freeze_outcomes == [True]
        assert await _is_advisory_lock_free(dsn, lock_key)
    finally:
        await _drop_schemas(conn, created_schemas)
        await conn.close()
