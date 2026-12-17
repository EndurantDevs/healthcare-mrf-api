# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for pruned, compact-v2-aware, parallel address_overlay staging."""

from __future__ import annotations

import asyncio
import importlib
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
    assert "provider_directory_dataset_resource" not in role_sql
    assert "network_set_id" not in role_sql
    assert "url_prefix_token_id" not in role_sql
    assert "resource.service_field_state = 2" in role_sql
    assert "AND base_parsed.needs_svc" in role_sql
    assert "AND resource.ctid < '(100,0)'::tid" in role_sql
    assert "prov_parsed.j ? 'fhir_meta'" in role_sql

    # HealthcareService does not need updated_at or service_set_id fallback.
    svc_sql = staging.compact_v2_overlay_select_sql(
        directory, directory.ProviderDirectoryHealthcareService, "mrf", dataset
    )
    assert "provider_directory_resource_body_blocks" not in svc_sql
    assert "provider_directory_resource_reference_sets" not in svc_sql
    assert "provider_directory_resource_reference_tokens" not in svc_sql


def test_ctid_predicates_cover_full_heap_with_open_tail():
    assert staging.ctid_predicates_for_pages(None, concurrency=4) == ("",)
    assert staging.ctid_predicates_for_pages(100, concurrency=4) == ("",)
    assert staging.ctid_predicates_for_pages(500_000, concurrency=1) == ("",)

    predicates = staging.ctid_predicates_for_pages(100_000, concurrency=4, min_pages=10_000)
    assert len(predicates) == 10
    assert predicates[0] == "resource.ctid < '(10000,0)'::tid"
    assert predicates[1] == "(resource.ctid >= '(10000,0)'::tid AND resource.ctid < '(20000,0)'::tid)"
    assert predicates[-1] == "resource.ctid >= '(90000,0)'::tid"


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
