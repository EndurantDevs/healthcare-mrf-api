# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify closed ordinary routing and staged rekeying for the address overlay."""

from __future__ import annotations

import importlib
from contextlib import asynccontextmanager
from dataclasses import dataclass
from unittest.mock import AsyncMock

import pytest

from api import control_workers as workers
from api import provider_directory_source_worker as source
from process import provider_directory_address_overlay_rekey as overlay_rekey

fhir = importlib.import_module("process.provider_directory_fhir")

RUN_ID = "run_" + "b" * 32
JOB_ID = "provider_directory_start_" + RUN_ID
SPEC = workers._BY_WORKER_CLASS["process.ProviderDirectoryFHIR"]


def _rekey_params(**overrides):
    return {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": "address_overlay_rekey",
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
        **overrides,
    }


def _rekey_run(**param_overrides):
    return {
        "run_id": RUN_ID,
        "importer": "provider-directory-fhir",
        "status": "queued",
        "params": _rekey_params(**param_overrides),
        "metrics": {
            "queue": "arq:ProviderDirectoryFHIR",
            "function": "control_single_job_start",
            "job_id": JOB_ID,
        },
    }


def test_is_ordinary_overlay_rekey_request_accepts_only_closed_contract():
    """Accept exact closed params and reject type coercion or extra fields."""
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params()) is True
    assert (
        overlay_rekey.is_ordinary_overlay_rekey_request(
            _rekey_params(test_mode=False, run_id=RUN_ID, retry_of_run_id=None),
            allow_runtime_keys=True,
        )
        is True
    )
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(test_mode=False)) is False
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(run_id=RUN_ID)) is False
    assert (
        overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(test_mode=True), allow_runtime_keys=True) is False
    )
    assert (
        overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(run_id=" " + RUN_ID), allow_runtime_keys=True)
        is False
    )
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(source_ids=["src"])) is False
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(publish_artifacts_only=1)) is False
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(probe=0)) is False
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(publish_corroboration=True)) is False
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(import_resources=True)) is False
    assert (
        overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params(publish_artifacts_targets="address_overlay"))
        is False
    )


@pytest.mark.asyncio
async def test_admit_overlay_rekey_routes_to_ordinary_worker(monkeypatch):
    """Overlay rekeying requires no source image and routes to the ordinary worker."""
    monkeypatch.delenv(source.IMAGE_ENV, raising=False)
    monkeypatch.delenv(source.REFERENCE_IMAGE_ENV, raising=False)
    admitted = _rekey_run()
    request = workers._AdmittedWorkerRequest(run_id=RUN_ID, importer="provider-directory-fhir")
    workers._bind_admitted_job(request, admitted)
    assert await workers._admit_source_worker_launches(request, admitted) is None
    assert request.fhir_source_launch is None
    assert request.ordinary_fhir_overlay_job == request.admitted_job
    assert source.admitted_ordinary_fhir_job(SPEC, request) == JOB_ID


@pytest.mark.parametrize(
    "bad_override",
    [
        {"import_resources": True},
        {"probe": 0},
        {"publish_artifacts_only": 1},
        {"publish_corroboration": True},
        {"source_ids": ["any-source"]},
        {"run_id": RUN_ID},
        {"test_mode": False},
        {"extra_key": "value"},
    ],
)
@pytest.mark.asyncio
async def test_malformed_overlay_rekey_never_selects_ordinary(monkeypatch, bad_override):
    """Malformed overlay-rekey requests fail closed during worker admission."""
    monkeypatch.delenv(source.IMAGE_ENV, raising=False)
    monkeypatch.delenv(source.REFERENCE_IMAGE_ENV, raising=False)
    admitted = _rekey_run(**bad_override)
    request = workers._AdmittedWorkerRequest(run_id=RUN_ID, importer="provider-directory-fhir")
    workers._bind_admitted_job(request, admitted)
    failure = await workers._admit_source_worker_launches(request, admitted)
    assert failure["status"] == "failed"
    assert request.ordinary_fhir_overlay_job is None


def test_rekey_stage_insert_sql_with_rust_batch_and_archive():
    """Rekey SQL joins the distinct native cache and archive while preserving SQL fallbacks."""
    sql = overlay_rekey.rekey_stage_insert_sql(
        fhir,
        "mrf",
        '"mrf"."stage_rekey"',
        '"mrf"."provider_directory_address_overlay"',
        batch_relation='"mrf"."batch_cache"',
        archive_refs=('"mrf"."address_archive_v2"', '"mrf"."address_alias_v1"'),
    )
    assert 'INSERT INTO "mrf"."stage_rekey"' in sql
    assert 'LEFT JOIN "mrf"."batch_cache" AS batch_fields' in sql
    assert 'LEFT JOIN "mrf"."address_archive_v2" AS archive' in sql
    assert 'FROM "mrf"."address_alias_v1" AS active' in sql
    assert '"mrf".addr_key_v1(' in sql
    assert '"mrf".addr_state_code_v1(' in sql
    assert f'"mrf".{fhir.ADDRESS_FORMAT_FUNCTION}(' in sql
    assert "WHERE stage_row.address_key IS NOT NULL;" in sql


def test_rekey_stage_insert_sql_without_native_batch_or_archive():
    """Rekey SQL falls back cleanly to SQL canonicalizers without a native cache or archive."""
    sql = overlay_rekey.rekey_stage_insert_sql(
        fhir,
        "mrf",
        '"mrf"."stage_rekey"',
        '"mrf"."provider_directory_address_overlay"',
        batch_relation=None,
        archive_refs=None,
    )
    assert "batch_fields" not in sql
    assert "address_archive_v2" not in sql
    assert "NULL::uuid" in sql
    assert '"mrf".addr_key_v1(' in sql


@dataclass(frozen=True)
class _FakeFence:
    alias_generation: int | None = None


def _patch_rekey_stage_dependencies(monkeypatch, *, stage_name: str, batch_relation: str | None):
    @asynccontextmanager
    async def fake_build_guard(_schema, _table):
        yield _FakeFence()

    @asynccontextmanager
    async def fake_archive_scope(_fhir, _schema):
        yield

    @asynccontextmanager
    async def fake_batch_scope(_fhir, _schema, _run_id, _target_ref, _cancel):
        yield batch_relation

    monkeypatch.setattr(fhir, "_has_address_canon_functions", AsyncMock(return_value=True))
    monkeypatch.setattr(fhir, "_is_table_present", AsyncMock(return_value=True))
    monkeypatch.setattr(fhir, "_ensure_provider_directory_address_overlay_table", AsyncMock())
    monkeypatch.setattr(fhir, "_provider_directory_artifact_build_guard", fake_build_guard)
    monkeypatch.setattr(fhir, "_address_alias_generation", AsyncMock(return_value=4))
    monkeypatch.setattr(fhir, "_address_overlay_stage_table_name", lambda _run_id=None: stage_name)
    monkeypatch.setattr(
        fhir,
        "_cleanup_orphan_address_overlay_stages",
        AsyncMock(return_value={"scanned": 0, "removed": 0}),
    )
    monkeypatch.setattr(overlay_rekey.overlay_batch, "archive_scope", fake_archive_scope)
    monkeypatch.setattr(overlay_rekey, "_rekey_batch_scope", fake_batch_scope)
    monkeypatch.setattr(fhir, "_normalize_address_overlay_stage_countries", AsyncMock(return_value=0))


@pytest.mark.asyncio
async def test_rekey_provider_directory_address_overlay_orchestrates_stage_and_swap(monkeypatch):
    """Rekey creates an unlogged stage, rekeys, applies aliases, indexes, and swaps atomically."""
    executed_statements: list[str] = []
    swapped_stages: list[tuple] = []

    async def fake_status(statement, **_kwargs):
        executed_statements.append(statement)
        return "INSERT 0 42" if statement.startswith("INSERT INTO ") else "OK"

    _patch_rekey_stage_dependencies(monkeypatch, stage_name="pd_stage_rekey", batch_relation='"mrf"."batch_cache"')
    monkeypatch.setattr(fhir.db, "status", fake_status)
    monkeypatch.setattr(fhir.db, "first", AsyncMock(return_value=(42, 10, 120)))
    monkeypatch.setattr(
        fhir,
        "_materialize_address_overlay_aliases",
        AsyncMock(
            return_value={
                "address_alias_generation": 4,
                "alias_candidates": 5,
                "aliases_materialized": 5,
                "alias_residual_source_keys": 0,
            }
        ),
    )
    monkeypatch.setattr(
        overlay_rekey.overlay_archive, "archive_missing", AsyncMock(return_value={"staged": 1, "inserted": 1})
    )
    hydrate_metric_by_name = {
        "archive_premise_key_backfill_rows": 5,
        "archive_formatted_address_backfill_rows": 0,
        "archive_coordinate_backfill_rows": 1,
    }
    monkeypatch.setattr(
        fhir, "_hydrate_address_overlay_stage_from_archive", AsyncMock(return_value=hydrate_metric_by_name)
    )
    monkeypatch.setattr(fhir, "_create_address_overlay_stage_indexes", AsyncMock())
    monkeypatch.setattr(
        fhir, "_swap_address_overlay_stage", AsyncMock(side_effect=lambda *args: swapped_stages.append(args))
    )

    publish_result = await overlay_rekey.rekey_provider_directory_address_overlay(fhir, "mrf", run_id=RUN_ID)

    assert publish_result["published"] is True
    assert publish_result["rows"] == 42
    assert publish_result["collapsed_groups"] == 10
    assert publish_result["expanded_member_rows"] == 120
    assert publish_result["inserted"] == 42
    assert publish_result["copied_existing"] == 0
    assert publish_result["address_alias_generation"] == 4
    assert publish_result["aliases_materialized"] == 5
    assert publish_result["alias_residual_source_keys"] == 0
    assert publish_result["rekey_materializer"] == "rust"
    assert len(swapped_stages) == 1
    assert swapped_stages[0][1] == "pd_stage_rekey"
    assert swapped_stages[0][4].alias_generation == 4
    assert any(stmt.startswith('CREATE UNLOGGED TABLE "mrf"."pd_stage_rekey"') for stmt in executed_statements)
    assert any(stmt.startswith('INSERT INTO "mrf"."pd_stage_rekey"') for stmt in executed_statements)
    assert any(stmt == 'ANALYZE "mrf"."pd_stage_rekey";' for stmt in executed_statements)


@pytest.mark.asyncio
async def test_rekey_stage_counts_defaults_to_zeros_when_query_returns_none(monkeypatch):
    """_rekey_stage_counts returns zero counts when the aggregate query yields no row."""
    monkeypatch.setattr(fhir.db, "first", AsyncMock(return_value=None))
    counts = await overlay_rekey._rekey_stage_counts(fhir, '"mrf"."pd_stage_rekey"')
    assert counts == overlay_rekey._RekeyStageCounts(stage_rows=0, collapsed_groups=0, expanded_member_rows=0)


@pytest.mark.asyncio
async def test_rekey_drops_stage_on_failure(monkeypatch):
    """Any failure after stage creation cleans up the unpromoted stage."""
    dropped_stage_refs: list[str] = []
    _patch_rekey_stage_dependencies(monkeypatch, stage_name="pd_stage_rekey_err", batch_relation=None)
    monkeypatch.setattr(fhir.db, "status", AsyncMock(return_value="INSERT 0 1"))
    monkeypatch.setattr(
        fhir,
        "_materialize_address_overlay_aliases",
        AsyncMock(side_effect=RuntimeError("alias_integrity_violation")),
    )
    monkeypatch.setattr(
        fhir,
        "_drop_address_overlay_stage_best_effort",
        AsyncMock(side_effect=lambda ref: dropped_stage_refs.append(ref)),
    )

    with pytest.raises(RuntimeError, match="alias_integrity_violation"):
        await overlay_rekey.rekey_provider_directory_address_overlay(fhir, "mrf", run_id=RUN_ID)

    assert dropped_stage_refs == ['"mrf"."pd_stage_rekey_err"']


@pytest.mark.asyncio
async def test_maybe_rekey_rejects_isolated_source_worker_and_malformed_params(monkeypatch):
    """Source workers and malformed requests are rejected before touching the database."""
    worker_context_by_key = {"context": {}}
    assert (
        await overlay_rekey.maybe_rekey(
            fhir,
            worker_context_by_key,
            {"publish_artifacts_targets": "address_overlay"},
            run_id=RUN_ID,
        )
        is None
    )
    with pytest.raises(ValueError, match="ordinary_overlay_rekey_request_invalid"):
        await overlay_rekey.maybe_rekey(
            fhir,
            worker_context_by_key,
            _rekey_params(source_ids=["unexpected"]),
            run_id=RUN_ID,
        )
    monkeypatch.setattr(overlay_rekey.source_policy, "is_source_storage_required", lambda: True)
    with pytest.raises(ValueError, match="ordinary_overlay_rekey_request_invalid"):
        await overlay_rekey.maybe_rekey(fhir, worker_context_by_key, _rekey_params(test_mode=False), run_id=RUN_ID)


@pytest.mark.asyncio
async def test_process_provider_directory_fhir_data_dispatches_overlay_rekey(monkeypatch):
    """process_provider_directory_fhir_data routes closed rekey tasks without acquisition setup."""
    ensure_db = AsyncMock()
    rekey_mock = AsyncMock(return_value={"published": True, "rows": 10, "address_alias_generation": 4})
    monkeypatch.setattr(fhir, "ensure_database", ensure_db)
    monkeypatch.setattr(fhir, "_raise_if_resource_import_cancelled", AsyncMock())
    monkeypatch.setattr(overlay_rekey, "rekey_provider_directory_address_overlay", rekey_mock)
    monkeypatch.setattr(overlay_rekey.source_policy, "is_source_storage_required", lambda: False)

    worker_context_by_key = {"control_run_id": RUN_ID, "context": {}}
    publish_result = await fhir.process_provider_directory_fhir_data(
        worker_context_by_key, _rekey_params(test_mode=False)
    )

    ensure_db.assert_awaited_once_with(False)
    rekey_mock.assert_awaited_once()
    assert publish_result["publish_artifacts_only"] is True
    assert publish_result["publish_artifacts_targets"] == ["address_overlay_rekey"]
    assert publish_result["address_overlay"]["address_alias_generation"] == 4
    assert worker_context_by_key["context"]["audit"] == publish_result
    assert worker_context_by_key["context"]["run"] == 1
