# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and fail-closed tests for batch capture metadata, parallel carry, approval bumps, and prefetch."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_binding_scratch_parallel as binding_scratch
from process import network_fhir_typed_capture as typed_capture
from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_predecessor_carry as carry
from process import network_fhir_typed_predecessor_offices as pred_offices
from process import network_fhir_typed_streaming_capture as streaming
from process.network_address_projection import PinnedAddressSource
from process.network_fhir_typed_capture import load_typed_graph_capture, prefetched_typed_capture_metadata
from process.network_membership_copy import MAX_INPUT_BYTES
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
from process.registry_source_recipe_store import RECIPE_DIGEST_KEY
from tests.test_network_binding_scratch_parallel_postgres import _is_advisory_lock_free
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn
from tests.test_network_fhir_typed_predecessor_carry_and_group_dedup_postgres import (
    _assert_stage_parity,
    _run_staged_build,
    _seed_address_table,
    _seed_captures_and_predecessor,
    _seed_v7_frozen_capture,
)
from tests.test_network_fhir_typed_predecessor_offices_postgres import (
    _canonical_address_fixture,
    _create_empty_predecessor_bindings,
    _patch_manifest_inventory,
    _seed_catalog_snapshot_pair,
    _two_catalog_recipes,
)
from tests.test_registry_typed_source_recipe import _metadata

pytestmark = pytest.mark.asyncio


async def _seed_three_captures(conn: asyncpg.Connection, created_schemas: list[str]):
    """Seed three committed v7 frozen capture schemas for batch metadata prefetch testing."""
    (_raw_a, ak_a, id_a), (_raw_b, ak_b, id_b) = _canonical_address_fixture()
    recipes = []
    for idx in range(3):
        cap_uuid = uuid4()
        created_schemas.append(typed_capture.PREFIX + cap_uuid.hex)
        recipe, _read = await _seed_v7_frozen_capture(
            conn,
            capture_uuid=cap_uuid,
            source_id=f"src-batch-{idx}",
            endpoint_id=f"ep-batch-{idx}",
            dataset_id=f"ds-batch-{idx}",
            offices_spec=[
                (
                    f"100000000{idx + 1}",
                    f"loc-{idx}",
                    ak_a if idx % 2 == 0 else ak_b,
                    id_a if idx % 2 == 0 else id_b,
                    [f"net-{idx}"],
                )
            ],
        )
        recipes.append(recipe)
    return recipes


async def test_prefetched_typed_capture_metadata_single_query_and_fail_closed():
    """prefetched_typed_capture_metadata resolves all captures in one query and fails closed on missing schemas."""
    dsn = _test_dsn()
    created_schemas: list[str] = []
    conn = await asyncpg.connect(dsn)
    try:
        recipes = await _seed_three_captures(conn, created_schemas)
        async with conn.transaction():
            serial_reads = [
                await load_typed_graph_capture(
                    conn, recipe.source_pin.capture, expected_anchor=recipe.source_pin.anchor, frozen=True
                )
                for recipe in recipes
            ]
            capture_ids = [recipe.source_pin.anchor.capture_id for recipe in recipes]
            async with prefetched_typed_capture_metadata(conn, capture_ids):
                cached = typed_capture._PREFETCHED_CAPTURE_METADATA.get()
                assert cached is not None and cached[0] is conn and len(cached[1]) == 3
                batched_reads = [
                    await load_typed_graph_capture(
                        conn, recipe.source_pin.capture, expected_anchor=recipe.source_pin.anchor, frozen=True
                    )
                    for recipe in recipes
                ]
            assert [(read_item.capture, read_item.anchor, read_item.names) for read_item in batched_reads] == [
                (read_item.capture, read_item.anchor, read_item.names) for read_item in serial_reads
            ]
            # Drop one capture schema before prefetching and confirm missing schema fails closed.
            await conn.execute(f'DROP SCHEMA "{created_schemas[-1]}" CASCADE')
            async with prefetched_typed_capture_metadata(conn, capture_ids):
                with pytest.raises(RuntimeError, match="registry_fhir_typed_reference_unavailable"):
                    await load_typed_graph_capture(
                        conn, recipes[-1].source_pin.capture, expected_anchor=recipes[-1].source_pin.anchor, frozen=True
                    )
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _seed_approved_record_table(conn: asyncpg.Connection, control_schema: str) -> None:
    """Create registry_approved_record in the test control schema for approval-bump equivalence tests."""
    await conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{control_schema}".registry_approved_record ('
        "approved_revision integer NOT NULL, record_kind text NOT NULL, record_key text NOT NULL, "
        "record_revision bigint NOT NULL, custom_revision bigint NOT NULL, record_json jsonb NOT NULL, "
        "PRIMARY KEY (approved_revision, record_kind, record_key))"
    )


async def _insert_approval_bump_override(
    conn: asyncpg.Connection, control_schema: str, next_rev: int, recipe_b
) -> None:
    """Insert a manual binding override for recipe_b and its target network at next_rev."""
    override_by_field = {
        "source_system": recipe_b.binding_coordinates.source_system,
        "source_id": recipe_b.binding_coordinates.source_id,
        "source_key": "kB",
        "network_id": 999,
        "archived": False,
    }
    network_by_field = {
        "network_id": 999,
        "display_name": "Override Net",
        "aliases": [],
        "archived": False,
        "revision": 1,
    }
    await conn.execute(
        f'INSERT INTO "{control_schema}".registry_approved_record VALUES '
        "($1, 'network_binding', 'ov-b', 1, 1, $2::jsonb), ($1, 'network', '999', 1, 1, $3::jsonb)",
        next_rev,
        json.dumps(override_by_field),
        json.dumps(network_by_field),
    )


async def _build_authenticated_approval_context(
    conn: asyncpg.Connection, monkeypatch, control_schema: str, prev_cand: str, prev_meta: str, recipe_a, recipe_b
):
    """Build catalog test context whose predecessor approved_generation_sha256 matches live approved rows."""
    contrib_a, base_deriv_a = _metadata(recipe_a)
    contrib_b, base_deriv_b = _metadata(recipe_b)
    prev_rev = int(base_deriv_a["approved_revision"])
    fp_row = await conn.fetchrow(
        pred_offices._APPROVED_REVISION_FINGERPRINT_SQL.format(control=f'"{control_schema}"'),
        prev_rev,
        MAX_INPUT_BYTES,
        control_schema,
    )
    assert fp_row is not None and fp_row["is_bounded"] is True
    real_prev_gen = str(fp_row["generation_id"])
    deriv_a_by_field = {**base_deriv_a, "approved_generation_sha256": real_prev_gen}
    deriv_b_by_field = {**base_deriv_b, "approved_generation_sha256": real_prev_gen}
    address_source = PinnedAddressSource(**deriv_a_by_field["address_source"])
    manifest = PinnedNetworkServingManifest(
        generation_id=12,
        candidate_id=str(UUID(int=44)),
        schema_name=prev_cand,
        schema_revision=1,
        approved_custom_revision=1,
        address_relation=address_source,
        manifest_sha256="e" * 64,
        source_generations={RECIPE_DIGEST_KEY: "d" * 64, "fhir_catalog": prev_meta},
    )
    _patch_manifest_inventory(
        monkeypatch, manifest, ((recipe_a, contrib_a, deriv_a_by_field), (recipe_b, contrib_b, deriv_b_by_field))
    )
    catalog_scope = PublishedFHIRCatalogBindingScope(metadata_generation=prev_meta)
    inputs = [
        (
            SimpleNamespace(),
            SimpleNamespace(
                catalog_descriptor=rec.source_pin.catalog_descriptor,
                catalog_bindings=catalog_scope,
                catalog_generation=fhir_catalog_source_generation(rec.source_pin.catalog_descriptor),
            ),
            None,
        )
        for rec in (recipe_a, recipe_b)
    ]
    read_context = SimpleNamespace(
        source_manifest=manifest,
        verified_office_inputs=(address_source, ()),
        source_witness_runtime=SimpleNamespace(catalog_bindings=catalog_scope),
    )
    return (
        read_context,
        SimpleNamespace(approved_revision=prev_rev, generation_id=real_prev_gen),
        inputs,
        deriv_a_by_field,
    )


async def _assert_approval_bump_fail_closed_cases(
    conn: asyncpg.Connection,
    control_schema: str,
    prev_cat: str,
    recipes,
    inputs,
    prev_approved,
    next_approved,
    read_ctx,
) -> None:
    """Confirm same-revision hash mismatch, missing document source_id, and tampered prev history fail closed."""
    bad_same_rev = SimpleNamespace(approved_revision=prev_approved.approved_revision, generation_id="0" * 64)
    assert (
        await pred_offices.resolve_predecessor_office_reuse(
            conn, recipes, inputs, bad_same_rev, read_ctx, control_schema
        )
        is None
    )
    await conn.execute(
        f"UPDATE \"{prev_cat}\".registry_fhir_catalog_binding SET document_json = document_json - 'source_id' "
        "WHERE document_json->>'source_key' = 'kA'"
    )
    assert (
        await pred_offices.resolve_predecessor_office_reuse(
            conn, recipes, inputs, next_approved, read_ctx, control_schema
        )
        is None
    )
    await conn.execute(
        f'UPDATE "{prev_cat}".registry_fhir_catalog_binding '
        "SET document_json = document_json || jsonb_build_object('source_id', source_id) "
        "WHERE document_json->>'source_key' = 'kA'"
    )
    tampered_net_by_field = {
        "network_id": 10,
        "display_name": "Tampered",
        "aliases": [],
        "archived": False,
        "revision": 1,
    }
    await conn.execute(
        f"INSERT INTO \"{control_schema}\".registry_approved_record VALUES ($1, 'network', '10', 1, 1, $2::jsonb)",
        prev_approved.approved_revision,
        json.dumps(tampered_net_by_field),
    )
    assert (
        await pred_offices.resolve_predecessor_office_reuse(
            conn, recipes, inputs, next_approved, read_ctx, control_schema
        )
        is None
    )


async def test_resolve_predecessor_office_reuse_across_single_source_approval_bump(monkeypatch):
    """Approval revision bump reuses unchanged sources, authenticates prev revision, and excludes overridden/archived."""
    dsn, suffix = _test_dsn(), uuid4().hex[:12]
    control_schema, prev_cand = f"pred_appr_ctrl_{suffix}", f"pred_appr_prev_{suffix}"
    prev_cat, curr_cat = f"fhir_catalog_{uuid4().hex}", f"fhir_catalog_{uuid4().hex}"
    recipe_a, recipe_b = _two_catalog_recipes()
    conn = await asyncpg.connect(dsn)
    try:
        prev_meta, _curr_meta = await _seed_catalog_snapshot_pair(
            conn, control_schema, prev_cat, curr_cat, recipe_a, recipe_b
        )
        await _seed_approved_record_table(conn, control_schema)
        await _create_empty_predecessor_bindings(conn, prev_cand)
        read_context, prev_approved, inputs, deriv_a = await _build_authenticated_approval_context(
            conn, monkeypatch, control_schema, prev_cand, prev_meta, recipe_a, recipe_b
        )
        next_rev = int(prev_approved.approved_revision) + 1
        next_approved = SimpleNamespace(approved_revision=next_rev, generation_id="f" * 64)
        await _insert_approval_bump_override(conn, control_schema, next_rev, recipe_b)
        reused = await pred_offices.resolve_predecessor_office_reuse(
            conn, (recipe_a, recipe_b), inputs, next_approved, read_context, control_schema
        )
        assert reused is not None
        assert reused.expected_counts_by_index == {
            0: (int(deriv_a["matched_offices"]), int(deriv_a["missing_offices"]))
        }
        await _assert_approval_bump_fail_closed_cases(
            conn, control_schema, prev_cat, (recipe_a, recipe_b), inputs, prev_approved, next_approved, read_context
        )
        await conn.execute(
            f'DELETE FROM "{control_schema}".registry_approved_record WHERE approved_revision = $1',
            prev_approved.approved_revision,
        )
        archived_net_by_field = {
            "network_id": 10,
            "display_name": "Net A",
            "aliases": [],
            "archived": True,
            "revision": 2,
        }
        await conn.execute(
            f"INSERT INTO \"{control_schema}\".registry_approved_record VALUES ($1, 'network', '10', 2, 2, $2::jsonb)",
            next_rev,
            json.dumps(archived_net_by_field),
        )
        assert (
            await pred_offices.resolve_predecessor_office_reuse(
                conn, (recipe_a, recipe_b), inputs, next_approved, read_context, control_schema
            )
            is None
        )
    finally:
        for schema_name in (control_schema, prev_cat, curr_cat, prev_cand):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _verify_swapped_key_bijection_fallback(
    conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest, acquired_scratches
) -> None:
    """Confirm same-cardinality key swap in predecessor bindings triggers digest mismatch, rollback, and parity."""
    prev_schema = manifest.schema_name
    fresh_snap = (
        await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
        )
    )[0]
    await conn.execute(
        f'UPDATE "{prev_schema}".provider_location_binding '
        "SET provider_id = '9999999999', entity_id = '9999999999' WHERE provider_id = '1000000001'"
    )
    swap_snap, swap_direct, swap_carried, _, _ = await _run_staged_build(
        conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
    )
    assert swap_direct is True and swap_carried == [False, False] and len(acquired_scratches) == 1
    _assert_stage_parity(swap_snap, fresh_snap, context_label="key_swap_digest_fallback")
    assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", acquired_scratches[0].schema_name) is True
    assert await _is_advisory_lock_free(dsn, acquired_scratches[0].lock_key) is True


async def _verify_approval_bump_carry_metadata(
    conn, dsn, monkeypatch, curr_recipes, reads_by_cap, address_source, manifest
) -> None:
    """Restore predecessor binding key and verify approval-bump carry rehashes metadata with exact parity."""
    prev_schema = manifest.schema_name
    await conn.execute(
        f'UPDATE "{prev_schema}".provider_location_binding '
        "SET provider_id = '1000000001', entity_id = '1000000001' WHERE provider_id = '9999999999'"
    )
    next_approved = SimpleNamespace(approved_revision=2, generation_id="c" * 64)

    async def _fake_reuse(_conn, stage_recipes, *_args, **_kwargs):
        keep_idx = next(idx for idx, rec in enumerate(stage_recipes) if rec.binding_coordinates.source_id == "src-keep")
        return pred_offices.PredecessorOfficeReuse(
            bindings_table=f'"{prev_schema}".provider_location_binding',
            bindings_relation=f'ONLY "{prev_schema}".provider_location_binding',
            expected_counts_by_index={keep_idx: (1, 0)},
        )

    monkeypatch.setattr(pred_offices, "resolve_predecessor_office_reuse", _fake_reuse)
    fresh_v2 = (
        await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, next_approved, address_source, manifest=None, phased=True
        )
    )[0]
    carry_v2 = await _run_staged_build(
        conn, dsn, curr_recipes, reads_by_cap, next_approved, address_source, manifest=manifest, phased=True
    )
    assert carry_v2[1] is True and sorted(carry_v2[2]) == [False, True]
    carried_idx = carry_v2[2].index(True)
    assert carry_v2[0]["office_derivations"][carried_idx]["approved_revision"] == 2
    assert carry_v2[0]["office_derivations"][carried_idx]["approved_generation_sha256"] == "c" * 64
    _assert_stage_parity(carry_v2[0], fresh_v2, context_label="approval_bump_carry_v2")


async def test_parallel_carry_key_swap_digest_fallback_and_approval_metadata_update(monkeypatch):
    """Fused 128-bit digest rejects same-count key swaps, and carried metadata rehashes cleanly on approval bump."""
    if mapping._native_mapping_class("TypedHyperedgeMapper") is None:
        pytest.skip("Native extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"carry_swap_addr_{suffix}", f"carry_swap_prev_{suffix}"]
    acquired_scratches: list[binding_scratch.PrebuiltBindingScratch] = []
    real_acquire = carry.acquire_empty_binding_scratch

    async def _track_acquire(connection):
        scratch = await real_acquire(connection)
        if scratch is not None:
            acquired_scratches.append(scratch)
        return scratch

    monkeypatch.setattr(carry, "acquire_empty_binding_scratch", _track_acquire)
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn, created_schemas[0], [("lk-1", "1000000001", ak_a, raw_a), ("lk-2", "1000000002", ak_b, raw_b)]
        )
        specs = [
            ("src-keep", "ep-1", "ds-k1", [("1000000001", "loc-k1", ak_a, id_a, ["net-1"])]),
            ("src-delta", "ep-2", "ds-d1", [("1000000002", "loc-d1", ak_b, id_b, ["net-2"])]),
            ("src-delta", "ep-2", "ds-d2", [("1000000002", "loc-d2", ak_b, id_b, ["net-2"])]),
        ]
        recipes_tuple, reads_by_cap, approved, manifest = await _seed_captures_and_predecessor(
            conn,
            monkeypatch,
            prev_schema=created_schemas[1],
            created_schemas=created_schemas,
            address_source=address_source,
            capture_specs=specs,
            pred_indices=(0, 1),
            net_pairs_by_source={"src-keep": [("net-1", 101)], "src-delta": [("net-2", 202)]},
        )
        curr_recipes = (recipes_tuple[0], recipes_tuple[2])
        await _verify_swapped_key_bijection_fallback(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest, acquired_scratches
        )
        await _verify_approval_bump_carry_metadata(
            conn, dsn, monkeypatch, curr_recipes, reads_by_cap, address_source, manifest
        )
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _seed_multi_set_predecessor(conn, monkeypatch, created_schemas):
    """Seed a multi-endpoint source_id whose predecessor has mem_rows > bind_rows on one office."""
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    address_source = await _seed_address_table(
        conn, created_schemas[0], [("lk-1", "1000000001", ak_a, raw_a), ("lk-2", "1000000002", ak_b, raw_b)]
    )
    specs = [
        ("src-keep", "ep-1", "ds-k1", [("1000000001", "loc-shared", ak_a, id_a, ["net-1"])]),
        ("src-keep", "ep-2", "ds-k2", [("1000000001", "loc-shared", ak_a, id_a, ["net-2"])]),
        ("src-delta", "ep-3", "ds-d1", [("1000000002", "loc-d1", ak_b, id_b, ["net-3"])]),
        ("src-delta", "ep-3", "ds-d2", [("1000000002", "loc-d2", ak_b, id_b, ["net-3"])]),
    ]
    recipes_tuple, reads_by_cap, approved, manifest = await _seed_captures_and_predecessor(
        conn,
        monkeypatch,
        prev_schema=created_schemas[1],
        created_schemas=created_schemas,
        address_source=address_source,
        capture_specs=specs,
        pred_indices=(0, 1, 2),
        net_pairs_by_source={"src-keep": [("net-1", 101), ("net-2", 102)], "src-delta": [("net-3", 203)]},
    )
    return address_source, (recipes_tuple[0], recipes_tuple[1], recipes_tuple[3]), reads_by_cap, approved, manifest


async def test_parallel_carry_multi_set_distinct_digest_and_mismatch_fallback(monkeypatch):
    """Multi-set offices (mem_rows > bind_rows) verify via distinct-key digest and reject swapped keys."""
    if mapping._native_mapping_class("TypedHyperedgeMapper") is None:
        pytest.skip("Native extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    created_schemas = [f"carry_mset_addr_{suffix}", f"carry_mset_prev_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source, curr_recipes, reads_by_cap, approved, manifest = await _seed_multi_set_predecessor(
            conn, monkeypatch, created_schemas
        )
        assert await conn.fetchval(f'SELECT count(*) FROM "{created_schemas[1]}".network_office_membership') == 3
        assert await conn.fetchval(f'SELECT count(*) FROM "{created_schemas[1]}".provider_location_binding') == 2

        fresh_snap = (
            await _run_staged_build(
                conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
            )
        )[0]
        carried_snap, carried_direct, carried_flags, _, _ = await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
        )
        assert carried_direct is True and sorted(carried_flags) == [False, True, True]
        _assert_stage_parity(carried_snap, fresh_snap, context_label="multi_set_distinct_digest_carry")

        await conn.execute(
            f'UPDATE "{created_schemas[1]}".provider_location_binding '
            "SET provider_id = '8888888888', entity_id = '8888888888' WHERE provider_id = '1000000001'"
        )
        swap_snap, swap_direct, swap_flags, _, _ = await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
        )
        assert swap_direct is True and swap_flags == [False, False, False]
        _assert_stage_parity(swap_snap, fresh_snap, context_label="multi_set_distinct_digest_fallback")

        # Post-commit coordinator PG error (UndefinedTableError) rolls back savepoint cleanly without 25P02.
        await conn.execute(
            f'UPDATE "{created_schemas[1]}".provider_location_binding '
            "SET provider_id = '1000000001', entity_id = '1000000001' WHERE provider_id = '8888888888'"
        )

        async def _boom_post_commit(connection, *_args, **_kwargs):
            await connection.execute("SELECT * FROM missing_post_commit_table_xyz")

        monkeypatch.setattr(carry, "_build_carried_mappings", _boom_post_commit)
        pg_err_snap, pg_err_direct, pg_err_flags, _, _ = await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
        )
        assert pg_err_direct is True and pg_err_flags == [False, False, False]
        _assert_stage_parity(pg_err_snap, fresh_snap, context_label="post_commit_pg_error_recovery")
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def test_compact_v2_and_copy_streaming_prefetch_cancellation_safety():
    """compact_v2 chunk prefetch and copy batch prefetch drain cleanly on early rejection and error."""
    closed_flags: list[bool] = []

    async def _chunk_gen():
        try:
            for chunk_idx in range(5):
                await asyncio.sleep(0)
                yield f"chunk-{chunk_idx}".encode()
        finally:
            closed_flags.append(True)

    seen_chunks: list[bytes] = []

    def _feed_reject_second(chunk: bytes) -> str:
        seen_chunks.append(chunk)
        return "rejected" if len(seen_chunks) == 2 else "accepted"

    accepted = await streaming._is_compact_v2_chunks_accepted(_chunk_gen, _feed_reject_second)
    assert accepted is False and len(seen_chunks) == 2 and closed_flags == [True]

    batches = [(b"batch-1", 1), (b"batch-2", 2), (b"", 0)]
    batch_positions = [0]

    class _FakeCapture:
        def next_table_batch_copy_bytes(self, _kind, _rows):
            pos = batch_positions[0]
            batch_positions[0] += 1
            return batches[pos]

    class _FakeConn:
        def __init__(self, *, fail_on_second: bool = False):
            self.fail_on_second = fail_on_second
            self.calls = 0
            self.received_chunks: list[bytes] = []

        async def copy_to_table(self, *_args, source, **_kwargs):
            self.calls += 1
            async for piece in source:
                self.received_chunks.append(piece)
            if self.fail_on_second and self.calls == 2:
                raise RuntimeError("copy_boom")
            return f"COPY {self.calls}"

    stage = SimpleNamespace(schema_name="pg_temp", names={"networks": "t_net"})
    ok_conn = _FakeConn()
    await streaming._copy_streaming_table(ok_conn, stage, _FakeCapture(), "networks")
    assert ok_conn.calls == 2 and batch_positions[0] == 3 and ok_conn.received_chunks == [b"batch-1", b"batch-2"]

    batch_positions[0] = 0
    with pytest.raises(RuntimeError, match="copy_boom"):
        await streaming._copy_streaming_table(_FakeConn(fail_on_second=True), stage, _FakeCapture(), "networks")
    assert batch_positions[0] == 3
