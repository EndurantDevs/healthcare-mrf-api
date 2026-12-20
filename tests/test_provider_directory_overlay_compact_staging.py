# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for pruned, compact-v2-aware, parallel address_overlay staging."""

from __future__ import annotations

import asyncio
import importlib
import logging
import struct
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_generic_source_artifacts as artifacts
from process import provider_directory_overlay_compact_staging as staging

directory = importlib.import_module("process.provider_directory_fhir")


def test_overlay_used_columns_prune_unused_fields():
    models = (
        directory.ProviderDirectoryPractitionerRole,
        directory.ProviderDirectoryOrganizationAffiliation,
        directory.ProviderDirectoryHealthcareService,
        directory.ProviderDirectoryLocation,
        directory.ProviderDirectoryPractitioner,
        directory.ProviderDirectoryOrganization,
    )
    for model in models:
        table_name = model.__tablename__
        used_columns = staging.OVERLAY_USED_COLUMNS_BY_TABLE[table_name]
        model_columns = {str(col.name) for col in model.__table__.columns}
        required_columns = {str(col.name) for col in model.__table__.columns if not col.nullable}
        assert required_columns <= used_columns
        assert used_columns < model_columns, f"Expected unused columns to be pruned for {table_name}"


def test_ordinary_pruned_select_nulls_unused_columns_and_guards_service_refs():
    dataset = SimpleNamespace(source_id="src_a", dataset_id="ds_a", evidence_run_id="run_a", storage_schema="ed_a")
    role_sql = staging.overlay_ordinary_resource_select_sql(
        directory, directory.ProviderDirectoryPractitionerRole, "mrf", dataset
    )
    assert '"ed_a"."provider_directory_dataset_resource"' in role_sql
    assert 'CAST(NULL AS JSON) AS "network_refs"' in role_sql
    assert 'CAST(NULL AS JSON) AS "available_time"' in role_sql
    assert 'CAST(NULL AS JSON) AS "specialty_codes"' in role_sql
    assert "jsonb_array_length(parsed.payload_jsonb -> 'location_refs') > 0" in role_sql
    assert 'AS "healthcare_service_refs"' in role_sql
    assert "parsed.payload_jsonb ->> 'practitioner_ref'" in role_sql


def test_compact_v2_select_skips_unused_lookups():
    dataset = SimpleNamespace(source_id="src_a", dataset_id="ds_a", evidence_run_id="run_a", storage_schema="ed_v2")
    role_sql = staging.compact_v2_overlay_select_sql(
        directory,
        directory.ProviderDirectoryPractitionerRole,
        "mrf",
        dataset,
        ctid_predicate="resource.ctid < '(100,0)'::tid",
    )
    assert '"ed_v2"."provider_directory_resource_output_aliases" AS resource' in role_sql
    assert '"ed_v2"."provider_directory_resource_shared_bodies" AS sb' in role_sql
    assert '"ed_v2"."provider_directory_resource_body_blocks" AS pb' in role_sql
    assert "chunk_aliases AS MATERIALIZED" in role_sql
    assert "sb_slots AS MATERIALIZED" in role_sql
    assert "pb_slots AS MATERIALIZED" in role_sql
    assert "selected(source_id, dataset_id, evidence_run_id) AS NOT MATERIALIZED" in role_sql
    assert "resource.dataset_id = ANY(CAST(:dataset_ids AS varchar[]))" in role_sql
    assert "provider_directory_dataset_resource" not in role_sql
    assert "network_set_id" not in role_sql
    assert "url_prefix_token_id" not in role_sql
    assert "resource.service_field_state = 2" in role_sql
    assert "AND sb.needs_svc" in role_sql
    assert "AND resource.ctid < '(100,0)'::tid" in role_sql
    assert "p.j ? 'fhir_meta'" in role_sql
    assert "CASE WHEN jsonb_typeof(p.j -> 'location_refs') = 'array'" in role_sql
    assert ":chunk_resource_id_" not in role_sql

    # HealthcareService does not need updated_at or service_set_id fallback.
    svc_sql = staging.compact_v2_overlay_select_sql(
        directory, directory.ProviderDirectoryHealthcareService, "mrf", dataset
    )
    assert "pb_slots" not in svc_sql
    assert "provider_directory_resource_body_blocks" not in svc_sql
    assert "provider_directory_resource_reference_sets" not in svc_sql
    assert "provider_directory_resource_reference_tokens" not in svc_sql
    assert "\n         WHERE " not in svc_sql


def test_compact_v2_select_keyset_bounds_and_mutual_exclusivity():
    dataset = SimpleNamespace(source_id="src_a", dataset_id="ds_a", evidence_run_id="run_a", storage_schema="ed_v2")
    with pytest.raises(ValueError, match="mutually exclusive"):
        staging.compact_v2_overlay_select_sql(
            directory,
            directory.ProviderDirectoryOrganization,
            "mrf",
            dataset,
            ctid_predicate="resource.ctid < '(10,0)'::tid",
            resource_id_min_param="chunk_resource_id_min",
        )
    bounded_sql = staging.compact_v2_overlay_select_sql(
        directory,
        directory.ProviderDirectoryOrganization,
        "mrf",
        dataset,
        resource_id_min_param="chunk_resource_id_min",
        resource_id_max_param="chunk_resource_id_max",
    )
    assert "resource.resource_id >= CAST(:chunk_resource_id_min AS varchar)" in bounded_sql
    assert "resource.resource_id < CAST(:chunk_resource_id_max AS varchar)" in bounded_sql
    assert "ctid" not in bounded_sql
    assert "IS NULL OR" not in bounded_sql


def test_ctid_predicates_cover_full_heap_with_open_tail():
    assert staging.ctid_predicates_for_pages(None, concurrency=4) == ("",)
    assert staging.ctid_predicates_for_pages(100, concurrency=4) == ("",)
    assert staging.ctid_predicates_for_pages(500_000, concurrency=1) == ("",)

    predicates = staging.ctid_predicates_for_pages(100_000, concurrency=4, min_pages=10_000)
    assert len(predicates) == 10
    assert predicates[0] == "resource.ctid < '(10000,0)'::tid"
    assert predicates[1] == "(resource.ctid >= '(10000,0)'::tid AND resource.ctid < '(20000,0)'::tid)"
    assert predicates[-1] == "resource.ctid >= '(90000,0)'::tid"


def test_compact_ctid_predicates_unbounded():
    assert staging.compact_ctid_predicates(None) == ("",)
    assert staging.compact_ctid_predicates(8_191) == ("",)
    two_chunks = staging.compact_ctid_predicates(8_192)
    assert two_chunks == ("resource.ctid < '(4096,0)'::tid", "resource.ctid >= '(4096,0)'::tid")

    elephant_chunks = staging.compact_ctid_predicates(7_371_101)
    assert len(elephant_chunks) == 1_800
    assert elephant_chunks[0] == "resource.ctid < '(4096,0)'::tid"
    assert elephant_chunks[-1] == "resource.ctid >= '(7368704,0)'::tid"


def test_should_use_sparse_keyset_chunks_respects_stats_index_and_unaccounted_mass():
    base_plan = staging.DatasetStoragePlan(
        is_compact_v2=True,
        heap_pages=20_000,
        has_type_resource_index=True,
        estimated_total_rows=1_000_000,
        has_mcv_stats=True,
        resource_type_shares=(("PractitionerRole", 0.90), ("Location", 0.06)),
    )
    assert staging.should_use_sparse_keyset_chunks(base_plan, "Location") is True
    assert staging.should_use_sparse_keyset_chunks(base_plan, "PractitionerRole") is False
    # Remaining unaccounted probability mass is 0.04 <= 0.15.
    assert staging.should_use_sparse_keyset_chunks(base_plan, "Organization") is True

    high_unaccounted = staging.DatasetStoragePlan(
        is_compact_v2=True,
        heap_pages=20_000,
        has_type_resource_index=True,
        has_mcv_stats=True,
        resource_type_shares=(("PractitionerRole", 0.70),),
    )
    assert staging.should_use_sparse_keyset_chunks(high_unaccounted, "Organization") is False

    unanalyzed = staging.DatasetStoragePlan(
        is_compact_v2=True,
        heap_pages=20_000,
        has_type_resource_index=True,
        has_mcv_stats=False,
        resource_type_shares=(),
    )
    assert staging.should_use_sparse_keyset_chunks(unanalyzed, "Organization") is False

    no_index = staging.DatasetStoragePlan(
        is_compact_v2=True,
        heap_pages=20_000,
        has_type_resource_index=False,
        has_mcv_stats=True,
        resource_type_shares=(("Location", 0.06),),
    )
    assert staging.should_use_sparse_keyset_chunks(no_index, "Location") is False

    tiny_heap = staging.DatasetStoragePlan(
        is_compact_v2=True,
        heap_pages=16_383,
        has_type_resource_index=True,
        has_mcv_stats=True,
        resource_type_shares=(("Location", 0.06),),
    )
    assert staging.should_use_sparse_keyset_chunks(tiny_heap, "Location") is False


def test_build_keyset_slices_preserves_pg_collation_order_and_dedupes_consecutive():
    assert staging.build_keyset_slices_from_boundaries([]) == (staging.OverlayChunkSlice(),)
    # Intentionally NOT in Python codepoint order ("A1" < "a-1" < "a1").
    ordered_slices = staging.build_keyset_slices_from_boundaries(["a1", "a1", "A1", "a-1"])
    assert ordered_slices == (
        staging.OverlayChunkSlice(resource_id_max="a1"),
        staging.OverlayChunkSlice(resource_id_min="a1", resource_id_max="A1"),
        staging.OverlayChunkSlice(resource_id_min="A1", resource_id_max="a-1"),
        staging.OverlayChunkSlice(resource_id_min="a-1"),
    )


def test_staging_concurrency_bounds_to_pool_capacity_minus_one(monkeypatch):
    monkeypatch.setenv("HLTHPRT_OVERLAY_STAGING_CONCURRENCY", "10")
    fake_pool = SimpleNamespace(size=lambda: 1, _max_overflow=4)
    fake_dir = SimpleNamespace(db=SimpleNamespace(engine=SimpleNamespace(pool=fake_pool)))
    assert staging.staging_concurrency(fake_dir) == 4

    big_pool = SimpleNamespace(size=lambda: 8, _max_overflow=8)
    big_dir = SimpleNamespace(db=SimpleNamespace(engine=SimpleNamespace(pool=big_pool)))
    assert staging.staging_concurrency(big_dir) == 10

    monkeypatch.setenv("HLTHPRT_OVERLAY_STAGING_CONCURRENCY", "invalid")
    assert staging.staging_concurrency(big_dir) == staging.DEFAULT_STAGING_CONCURRENCY

    no_pool_dir = SimpleNamespace(db=SimpleNamespace())
    assert staging.staging_concurrency(no_pool_dir) == 1


@pytest.mark.asyncio
async def test_prepare_model_skips_indexes_on_scan_only_tables(monkeypatch):
    dataset = SimpleNamespace(
        source_id="source_a",
        dataset_id="dataset_a",
        evidence_run_id="root_a",
        storage_schema="ed_a",
    )
    admission = SimpleNamespace(
        factory=None,
        fence=SimpleNamespace(datasets=(dataset,)),
        resource_types={"PractitionerRole", "Location"},
        prepared=dict(
            plan=dict(publish_targets=["address_overlay"], decision_at="2026-01-01T00:00:00"),
            metrics=dict(resource_id_npis_backfilled=dict(Organization=0, Practitioner=0)),
        ),
    )

    @asynccontextmanager
    async def transaction():
        yield object()

    status = AsyncMock()
    build_pk = AsyncMock()
    bucket_index = AsyncMock(return_value=("idx", "CREATE INDEX ..."))
    monkeypatch.setattr(directory.db, "transaction", transaction)
    monkeypatch.setattr(directory.db, "status", status)
    monkeypatch.setattr(directory, "_create_provider_directory_artifact_scope_layout", AsyncMock())
    monkeypatch.setattr(directory, "_build_artifact_scope_pk", build_pk)
    monkeypatch.setattr(directory, "_provider_directory_profile_bucket_index_sql", bucket_index)
    monkeypatch.setattr(artifacts, "_catalog", AsyncMock(side_effect=[None, ("r", "u"), None, ("r", "u")]))

    created_by_table = {}
    await artifacts._prepare_model(
        directory, admission, directory.ProviderDirectoryPractitionerRole, "pdra_role", created_by_table
    )
    build_pk.assert_not_awaited()
    bucket_index.assert_not_called()
    assert any('ANALYZE "mrf"."pdra_role"' in call.args[0] for call in status.await_args_list)

    await artifacts._prepare_model(
        directory, admission, directory.ProviderDirectoryLocation, "pdra_loc", created_by_table
    )
    build_pk.assert_awaited_once()
    assert build_pk.await_args.args[:3] == (directory.ProviderDirectoryLocation, "mrf", "pdra_loc")


@pytest.mark.asyncio
async def test_run_parallel_inserts_bounds_concurrency_and_propagates_errors():
    counts_by_metric = {"active": 0, "peak": 0}
    recorded_queries: list[str] = []

    @asynccontextmanager
    async def transaction():
        yield object()

    fake_dir = SimpleNamespace(db=SimpleNamespace(transaction=transaction))

    async def fake_insert(_dir, _model, _name, _rep, expected, _params, _kind, _enr):
        counts_by_metric["active"] += 1
        counts_by_metric["peak"] = max(counts_by_metric["peak"], counts_by_metric["active"])
        await asyncio.sleep(0.02)
        recorded_queries.append(expected)
        counts_by_metric["active"] -= 1

    work_items = [(f"r{index}", f"e{index}", {}, None) for index in range(8)]
    await staging.run_parallel_inserts(
        fake_dir,
        work_items,
        model=object(),
        name="pdra_x",
        enrichment={},
        insert_fn=fake_insert,
        concurrency=3,
    )
    assert sorted(recorded_queries) == [f"e{index}" for index in range(8)]
    assert counts_by_metric["peak"] <= 3

    async def failing_insert(_dir, _model, _name, _rep, expected, _params, _kind, _enr):
        if expected == "e2":
            raise RuntimeError("chunk_failed")

    with pytest.raises(RuntimeError, match="chunk_failed"):
        await staging.run_parallel_inserts(
            fake_dir,
            work_items,
            model=object(),
            name="pdra_x",
            enrichment={},
            insert_fn=failing_insert,
            concurrency=3,
        )


@pytest.mark.asyncio
async def test_run_parallel_inserts_cancels_blocked_siblings():
    """Verify a failing worker cancels blocked sibling tasks and unwraps a single failure."""
    events: list[str] = []
    sibling_started = asyncio.Event()
    sibling_cancelled = asyncio.Event()

    @asynccontextmanager
    async def transaction():
        yield object()

    fake_dir = SimpleNamespace(db=SimpleNamespace(transaction=transaction))

    async def fail_fast_or_block(_dir, _model, _name, _rep, expected, _params, _kind, _enr):
        if expected == "e0":
            sibling_started.set()
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                sibling_cancelled.set()
                events.append("sibling_cancelled")
                raise
        await sibling_started.wait()
        events.append("failing")
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await staging.run_parallel_inserts(
            fake_dir,
            [("r0", "e0", {}, None), ("r1", "e1", {}, None), ("r2", "e2", {}, None)],
            model=object(),
            name="pdra_x",
            enrichment={},
            insert_fn=fail_fast_or_block,
            concurrency=2,
        )
    assert sibling_cancelled.is_set()
    assert "sibling_cancelled" in events


@pytest.mark.asyncio
async def test_run_parallel_inserts_multi_fail_and_child_cancel():
    """Verify deterministic simultaneous errors stay grouped and silent child cancel fails."""
    started_chunks: list[str] = []
    both_started = asyncio.Event()

    @asynccontextmanager
    async def transaction():
        yield object()

    fake_dir = SimpleNamespace(db=SimpleNamespace(transaction=transaction))

    async def multi_fail(_dir, _model, _name, _rep, expected, _params, _kind, _enr):
        started_chunks.append(expected)
        if len(started_chunks) == 2:
            both_started.set()
        await both_started.wait()
        raise RuntimeError(f"fail_{expected}")

    with pytest.raises(ExceptionGroup) as exc_info:
        await staging.run_parallel_inserts(
            fake_dir,
            [("r0", "e0", {}, None), ("r1", "e1", {}, None)],
            model=object(),
            name="pdra_x",
            enrichment={},
            insert_fn=multi_fail,
            concurrency=2,
        )
    assert len(exc_info.value.exceptions) == 2

    async def cancel_child(_dir, _model, _name, _rep, _expected, _params, _kind, _enr):
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await staging.run_parallel_inserts(
            fake_dir,
            [("r0", "e0", {}, None), ("r1", "e1", {}, None)],
            model=object(),
            name="pdra_x",
            enrichment={},
            insert_fn=cancel_child,
            concurrency=1,
        )


@pytest.mark.asyncio
async def test_run_parallel_inserts_child_cancel_stops_siblings():
    """Verify independent child cancellation cancels blocked siblings and stops later chunks."""
    started_chunks: list[str] = []
    sibling_entered = asyncio.Event()
    sibling_cancelled = asyncio.Event()
    never_set = asyncio.Event()

    @asynccontextmanager
    async def transaction():
        yield object()

    fake_dir = SimpleNamespace(db=SimpleNamespace(transaction=transaction))

    async def cancel_or_block(_dir, _model, _name, _rep, expected, _params, _kind, _enr):
        started_chunks.append(expected)
        if expected == "e1":
            sibling_entered.set()
            try:
                await never_set.wait()
            except asyncio.CancelledError:
                sibling_cancelled.set()
                raise
        await sibling_entered.wait()
        raise asyncio.CancelledError

    work_chunks = [(f"r{idx}", f"e{idx}", {}, None) for idx in range(6)]
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(
            staging.run_parallel_inserts(
                fake_dir,
                work_chunks,
                model=object(),
                name="pdra_x",
                enrichment={},
                insert_fn=cancel_or_block,
                concurrency=2,
            ),
            timeout=2.0,
        )
    assert sibling_cancelled.is_set()
    assert started_chunks == ["e0", "e1"]


@pytest.mark.asyncio
async def test_run_parallel_inserts_parent_cancel_drains_workers():
    """Verify external parent cancellation lets async transaction cleanup finish for all workers."""
    entered_chunks: list[str] = []
    cleanup_started_events: list[str] = []
    cleanup_finished_events: list[str] = []
    cancel_counts: list[int] = []
    both_entered = asyncio.Event()
    never_set = asyncio.Event()

    @asynccontextmanager
    async def transaction():
        try:
            yield object()
        except asyncio.CancelledError:
            current = asyncio.current_task()
            cancel_counts.append(current.cancelling() if current is not None else -1)
            cleanup_started_events.append("tx")
            if len(cleanup_started_events) == 1:
                await asyncio.sleep(0)
            cleanup_finished_events.append("tx")
            raise

    fake_dir = SimpleNamespace(db=SimpleNamespace(transaction=transaction))

    async def block_until_cancelled(_dir, _model, _name, _rep, expected, _params, _kind, _enr):
        entered_chunks.append(expected)
        if len(entered_chunks) == 2:
            both_entered.set()
        await never_set.wait()

    parent_task = asyncio.create_task(
        staging.run_parallel_inserts(
            fake_dir,
            [("r0", "e0", {}, None), ("r1", "e1", {}, None)],
            model=object(),
            name="pdra_x",
            enrichment={},
            insert_fn=block_until_cancelled,
            concurrency=2,
        )
    )
    await asyncio.wait_for(both_entered.wait(), timeout=2.0)
    parent_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await parent_task
    assert len(cleanup_started_events) == 2
    assert len(cleanup_finished_events) == 2
    assert cancel_counts == [1, 1]


def test_should_use_sparse_keyset_chunks_float4_threshold():
    """Verify inclusive 15% threshold handles PostgreSQL float4 widening consistently."""

    def _f4(num: float) -> float:
        return struct.unpack("f", struct.pack("f", num))[0]

    def _plan_with(shares: tuple[tuple[str, float], ...]) -> staging.DatasetStoragePlan:
        return staging.DatasetStoragePlan(
            is_compact_v2=True,
            heap_pages=20_000,
            has_type_resource_index=True,
            has_mcv_stats=True,
            resource_type_shares=shares,
        )

    assert staging.should_use_sparse_keyset_chunks(_plan_with((("Location", 0.1499),)), "Location") is True
    assert staging.should_use_sparse_keyset_chunks(_plan_with((("Location", 0.15),)), "Location") is True
    assert staging.should_use_sparse_keyset_chunks(_plan_with((("Location", _f4(0.15)),)), "Location") is True
    assert staging.should_use_sparse_keyset_chunks(_plan_with((("Location", 0.1501),)), "Location") is False
    residual_f4 = (("PractitionerRole", _f4(0.50)), ("Location", _f4(0.35)))
    assert staging.should_use_sparse_keyset_chunks(_plan_with(residual_f4), "Organization") is True
    residual_over = (("PractitionerRole", 0.50), ("Location", 0.3499))
    assert staging.should_use_sparse_keyset_chunks(_plan_with(residual_over), "Organization") is False


@pytest.mark.asyncio
async def test_prepare_model_telemetry_waits_for_commit_and_reports_actual_workers(monkeypatch, caplog):
    """Verify serial commit failure skips completion log and parallel logs actual worker count."""
    dataset = SimpleNamespace(source_id="src_a", dataset_id="ds_a", evidence_run_id="run_a", storage_schema="ed_a")
    admission = SimpleNamespace(
        factory=None,
        fence=SimpleNamespace(datasets=(dataset,)),
        resource_types={"Location"},
        prepared=dict(
            plan=dict(publish_targets=["address_overlay"], decision_at="2026-01-01T00:00:00"),
            metrics=dict(resource_id_npis_backfilled=dict(Organization=0, Practitioner=0)),
        ),
    )

    @asynccontextmanager
    async def failing_commit_tx():
        yield SimpleNamespace(execute=AsyncMock())
        raise RuntimeError("commit_failed")

    monkeypatch.setattr(directory.db, "transaction", failing_commit_tx)
    monkeypatch.setattr(directory.db, "_transaction_binding", lambda: None)
    monkeypatch.setattr(directory.db, "status", AsyncMock())
    monkeypatch.setattr(directory, "_create_provider_directory_artifact_scope_layout", AsyncMock())
    monkeypatch.setattr(directory, "_build_artifact_scope_pk", AsyncMock())
    monkeypatch.setattr(artifacts, "_catalog", AsyncMock(side_effect=[None, ("r", "u")]))
    monkeypatch.setattr(artifacts, "_inserted_work_items", AsyncMock(return_value=[("r0", "e0", {}, None)]))
    monkeypatch.setattr(artifacts, "_insert_projection", AsyncMock())
    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError, match="commit_failed"):
        await artifacts._prepare_model(directory, admission, directory.ProviderDirectoryLocation, "pdra_loc", {})
    assert "overlay_staging_seconds" not in admission.prepared
    assert not any("Overlay staging complete" in rec.message for rec in caplog.records)

    @asynccontextmanager
    async def ok_tx():
        yield SimpleNamespace(execute=AsyncMock())

    monkeypatch.setattr(directory.db, "transaction", ok_tx)
    monkeypatch.setattr(staging, "staging_concurrency", lambda _dir: 6)
    monkeypatch.setattr(artifacts, "_catalog", AsyncMock(side_effect=[None, ("r", "u")]))
    two_chunks = [("r0", "e0", {}, None), ("r1", "e1", {}, None)]
    monkeypatch.setattr(artifacts, "_inserted_work_items", AsyncMock(return_value=two_chunks))
    caplog.clear()
    with caplog.at_level(logging.INFO):
        await artifacts._prepare_model(directory, admission, directory.ProviderDirectoryLocation, "pdra_loc", {})
    assert any("chunks=2 concurrency=2 " in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_insert_projection_npi_single_pass_uses_one_scalar_cte(monkeypatch):
    status_mock = AsyncMock()
    scalar_mock = AsyncMock(return_value=4)
    monkeypatch.setattr(directory.db, "status", status_mock)
    monkeypatch.setattr(directory.db, "scalar", scalar_mock)
    enrichment_by_key = dict(metrics=dict(resource_id_npis_backfilled=dict(Practitioner=0)))
    await artifacts._insert_projection(
        directory,
        directory.ProviderDirectoryPractitioner,
        "pdra_prac",
        "WITH inputs AS (SELECT r.*, TRUE AS repair_eligible FROM fake_src r) SELECT * FROM inputs",
        "SELECT * FROM fake_src",
        {"update_timestamp": "2026-01-01T00:00:00"},
        "npi_single_pass",
        enrichment_by_key,
    )
    status_mock.assert_not_awaited()
    scalar_mock.assert_awaited_once()
    cte_sql = scalar_mock.await_args.args[0]
    assert cte_sql.startswith("WITH repair_rows AS MATERIALIZED (")
    assert 'INSERT INTO "mrf"."pdra_prac" (' in cte_sql
    assert "i.resource_id::bigint" in cte_sql
    assert "CAST(:update_timestamp AS timestamp)" in cte_sql
    assert "jsonb_typeof(i.\"telecom\"::jsonb) = 'null'" in cte_sql
    assert enrichment_by_key["metrics"]["resource_id_npis_backfilled"]["Practitioner"] == 4
