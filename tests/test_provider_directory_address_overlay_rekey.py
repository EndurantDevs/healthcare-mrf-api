# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify closed ordinary routing, staged rekeying, and pure compaction for the address overlay."""

from __future__ import annotations

import importlib
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import control_workers as workers
from api import provider_directory_source_worker as source
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_verify as overlay_verify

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


def _compact_params(**overrides):
    return _rekey_params(publish_artifacts_targets="address_overlay_compact", **overrides)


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


def _sample_baseline(
    *,
    row_count: int = 120,
    collapsed_groups: int = 0,
    expanded_member_count: int = 120,
    has_existing_members: bool = False,
    null_address_key_count: int = 0,
) -> overlay_verify.OverlayIntegrityBaseline:
    digest = overlay_verify.OverlayIntegrityDigest(sum1="100", sum2="200", xor1=11, xor2=22)
    return overlay_verify.OverlayIntegrityBaseline(
        row_count=row_count,
        collapsed_groups=collapsed_groups,
        expanded_member_count=expanded_member_count,
        has_existing_members=has_existing_members,
        null_address_key_count=null_address_key_count,
        member_id_digest=digest,
        identity_mapping_digest=digest,
        full_content_digest=digest,
        max_source_updated_at="2026-12-05 00:00:00",
    )


def test_is_ordinary_overlay_rekey_request_accepts_only_closed_contract():
    """Accept exact closed rekey and compact params and reject type coercion or extra fields."""
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_rekey_params()) is True
    assert overlay_rekey.is_ordinary_overlay_rekey_request(_compact_params()) is True
    assert (
        overlay_rekey.is_ordinary_overlay_rekey_request(
            _rekey_params(test_mode=False, run_id=RUN_ID, retry_of_run_id=None),
            allow_runtime_keys=True,
        )
        is True
    )
    assert (
        overlay_rekey.is_ordinary_overlay_rekey_request(
            _compact_params(test_mode=False, run_id=RUN_ID, retry_of_run_id=None),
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


@pytest.mark.parametrize("target", ["address_overlay_rekey", "address_overlay_compact"])
@pytest.mark.asyncio
async def test_admit_overlay_rekey_and_compact_route_to_ordinary_worker(monkeypatch, target):
    """Overlay rekeying and compaction require no source image and route to the ordinary worker."""
    monkeypatch.delenv(source.IMAGE_ENV, raising=False)
    monkeypatch.delenv(source.REFERENCE_IMAGE_ENV, raising=False)
    admitted = _rekey_run(publish_artifacts_targets=target)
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


def test_compact_stage_create_sql_preserves_incumbent_fields_without_recomputing():
    """Pure compaction creates a logged stage directly from incumbent canonical columns."""
    sql = overlay_rekey.compact_stage_create_sql(
        fhir,
        '"mrf"."stage_compact"',
        '"mrf"."provider_directory_address_overlay"',
        has_existing_members=False,
    )
    assert sql.startswith('CREATE TABLE "mrf"."stage_compact" AS SELECT ')
    assert "CREATE UNLOGGED TABLE" not in sql
    assert "addr_key_v1" not in sql
    assert "address_archive_v2" not in sql
    assert "address_alias_v1" not in sql
    assert "batch_fields" not in sql
    assert "CROSS JOIN LATERAL unnest" not in sql
    assert "src.premise_key" in sql
    assert "ARRAY_AGG(src.source_record_id) AS raw_members" in sql
    assert "ARRAY(SELECT m FROM unnest(grouped.raw_members) AS m ORDER BY m)::varchar[]" in sql
    assert "NULLIF(split_part(src.source_record_id, ':', 4), '') IS DISTINCT FROM src.resource_id" in sql


@dataclass(frozen=True)
class _FakeFence:
    alias_generation: int | None = None
    rollback_relation: str | None = None


def _patch_verify_dependencies(monkeypatch) -> None:
    """Stub baseline, grant, storage, and lossless verification helpers for unit tests."""
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "capture_overlay_integrity_baseline",
        AsyncMock(return_value=_sample_baseline()),
    )
    monkeypatch.setattr(overlay_rekey.overlay_verify, "preserve_overlay_stage_grants", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "relation_storage_bytes",
        AsyncMock(return_value={"table_bytes": 1000, "indexes_bytes": 500, "total_bytes": 1500}),
    )
    staged_baseline = _sample_baseline(
        row_count=42, collapsed_groups=10, expanded_member_count=120, has_existing_members=True
    )
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "verify_overlay_stage_lossless",
        AsyncMock(
            return_value=(
                staged_baseline,
                {
                    "verified": True,
                    "strict_content": False,
                    "incumbent_rows": 120,
                    "candidate_rows": 42,
                    "collapsed_groups": 10,
                    "expanded_member_rows": 120,
                },
            )
        ),
    )
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "verify_collapsed_sample_against_rollback",
        AsyncMock(return_value={"sampled_collapsed_groups": 10, "member_mismatches": 0, "timestamp_mismatches": 0}),
    )
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "capture_incumbent_alias_generation",
        AsyncMock(return_value=4),
    )
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "verify_post_swap_against_rollback",
        AsyncMock(return_value={"verified": True, "sample_check": {"verified_pre_cutover": True}}),
    )


def _patch_rekey_stage_dependencies(monkeypatch, *, stage_name: str, batch_relation: str | None) -> None:
    """Stub database, scope, and artifact build guard dependencies for overlay rekey unit tests."""

    @asynccontextmanager
    async def fake_build_guard(_schema, _table):
        yield _FakeFence()

    @asynccontextmanager
    async def fake_archive_scope(_fhir, _schema):
        yield

    @asynccontextmanager
    async def fake_batch_scope(_fhir, _schema, _run_id, _target_ref, _cancel):
        yield batch_relation

    @asynccontextmanager
    async def fake_transaction():
        yield

    monkeypatch.setattr(fhir, "_has_address_canon_functions", AsyncMock(return_value=True))
    monkeypatch.setattr(fhir, "_is_table_present", AsyncMock(return_value=True))
    monkeypatch.setattr(fhir, "_ensure_provider_directory_address_overlay_table", AsyncMock())
    monkeypatch.setattr(fhir, "_provider_directory_artifact_build_guard", fake_build_guard)
    monkeypatch.setattr(fhir, "_address_alias_generation", AsyncMock(return_value=4))
    monkeypatch.setattr(fhir, "_address_alias_artifact_generation", AsyncMock(return_value=4))
    monkeypatch.setattr(fhir, "_address_overlay_stage_table_name", lambda _run_id=None: stage_name)
    monkeypatch.setattr(
        fhir, "_cleanup_orphan_address_overlay_stages", AsyncMock(return_value={"scanned": 0, "removed": 0})
    )
    monkeypatch.setattr(overlay_rekey.overlay_batch, "archive_scope", fake_archive_scope)
    monkeypatch.setattr(overlay_rekey, "_rekey_batch_scope", fake_batch_scope)
    monkeypatch.setattr(fhir.db, "transaction", fake_transaction)
    monkeypatch.setattr(fhir.db, "scalar", AsyncMock(return_value=False))
    monkeypatch.setattr(fhir, "_normalize_address_overlay_stage_countries", AsyncMock(return_value=0))
    _patch_verify_dependencies(monkeypatch)


def _patch_rekey_stage_post_ctas(monkeypatch, swapped_stages: list[tuple]) -> None:
    alias_metric_by_name = {
        "address_alias_generation": 4,
        "alias_candidates": 5,
        "aliases_materialized": 5,
        "alias_residual_source_keys": 0,
    }
    hydrate_metric_by_name = {
        "archive_premise_key_backfill_rows": 5,
        "archive_formatted_address_backfill_rows": 0,
        "archive_coordinate_backfill_rows": 1,
    }
    monkeypatch.setattr(fhir, "_materialize_address_overlay_aliases", AsyncMock(return_value=alias_metric_by_name))
    monkeypatch.setattr(
        overlay_rekey.overlay_archive, "archive_missing", AsyncMock(return_value={"staged": 1, "inserted": 1})
    )
    monkeypatch.setattr(
        fhir, "_hydrate_address_overlay_stage_from_archive", AsyncMock(return_value=hydrate_metric_by_name)
    )
    monkeypatch.setattr(fhir, "_create_address_overlay_stage_indexes", AsyncMock())
    monkeypatch.setattr(
        fhir, "_swap_address_overlay_stage", AsyncMock(side_effect=lambda *args: swapped_stages.append(args))
    )


@pytest.mark.asyncio
async def test_rekey_provider_directory_address_overlay_orchestrates_stage_and_swap(monkeypatch):
    """Rekey creates a logged stage, verifies losslessly, indexes, swaps with rollback, and drops rollback."""
    executed_statements: list[str] = []
    swapped_stages: list[tuple] = []

    async def fake_status(statement, **_kwargs):
        executed_statements.append(statement)
        return "SELECT 42" if statement.startswith("CREATE TABLE ") else "OK"

    _patch_rekey_stage_dependencies(monkeypatch, stage_name="pd_stage_rekey", batch_relation='"mrf"."batch_cache"')
    monkeypatch.setattr(fhir.db, "status", fake_status)
    _patch_rekey_stage_post_ctas(monkeypatch, swapped_stages)

    publish_result = await overlay_rekey.rekey_provider_directory_address_overlay(fhir, "mrf", run_id=RUN_ID)

    assert publish_result["published"] is True
    assert (publish_result["rows"], publish_result["collapsed_groups"], publish_result["expanded_member_rows"]) == (
        42,
        10,
        120,
    )
    assert (publish_result["inserted"], publish_result["copied_existing"], publish_result["rekey_materializer"]) == (
        42,
        0,
        "rust",
    )
    assert (
        publish_result["address_alias_generation"],
        publish_result["aliases_materialized"],
        publish_result["alias_residual_source_keys"],
    ) == (4, 5, 0)
    assert len(swapped_stages) == 1 and swapped_stages[0][1] == "pd_stage_rekey"
    assert swapped_stages[0][4].alias_generation == 4
    rollback_name = swapped_stages[0][4].rollback_relation
    assert rollback_name is not None and rollback_name.startswith("pd_addr_overlay_rb_")
    assert set(overlay_rekey._REKEY_CTAS_SESSION_SETTINGS).issubset(executed_statements)
    assert any(stmt.startswith('CREATE TABLE "mrf"."pd_stage_rekey" AS SELECT ') for stmt in executed_statements)
    assert any(stmt.startswith('ALTER TABLE "mrf"."pd_stage_rekey" ') for stmt in executed_statements)
    assert 'ANALYZE "mrf"."pd_stage_rekey";' in executed_statements
    assert f'DROP TABLE IF EXISTS "mrf"."{rollback_name}";' in executed_statements


@pytest.mark.asyncio
async def test_compact_guards_stale_alias_and_rolls_back_on_error(monkeypatch):
    """Pure compaction fails closed on stale alias generation and atomically rolls back if post-swap check fails."""
    _patch_rekey_stage_dependencies(monkeypatch, stage_name="pd_stage_compact", batch_relation=None)
    monkeypatch.setattr(fhir, "_address_alias_artifact_generation", AsyncMock(return_value=3))
    with pytest.raises(RuntimeError, match="address_overlay_compact_alias_generation_stale"):
        await overlay_rekey.compact_provider_directory_address_overlay(fhir, "mrf", run_id=RUN_ID)

    monkeypatch.setattr(fhir, "_address_alias_artifact_generation", AsyncMock(return_value=4))
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "capture_overlay_integrity_baseline",
        AsyncMock(return_value=_sample_baseline(null_address_key_count=2)),
    )
    with pytest.raises(RuntimeError, match="address_overlay_compact_null_address_keys"):
        await overlay_rekey.compact_provider_directory_address_overlay(fhir, "mrf", run_id=RUN_ID)

    monkeypatch.setattr(
        overlay_rekey.overlay_verify, "capture_overlay_integrity_baseline", AsyncMock(return_value=_sample_baseline())
    )
    monkeypatch.setattr(fhir.db, "status", AsyncMock(return_value="SELECT 42"))
    monkeypatch.setattr(fhir, "_create_address_overlay_stage_indexes", AsyncMock())
    monkeypatch.setattr(fhir, "_swap_address_overlay_stage", AsyncMock())
    rollback_mock = AsyncMock()
    monkeypatch.setattr(overlay_rekey.overlay_verify, "rollback_address_overlay_stage", rollback_mock)
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "verify_post_swap_against_rollback",
        AsyncMock(side_effect=RuntimeError("post_swap_digest_mismatch")),
    )
    with pytest.raises(RuntimeError, match="post_swap_digest_mismatch"):
        await overlay_rekey.compact_provider_directory_address_overlay(fhir, "mrf", run_id=RUN_ID)
    rollback_mock.assert_awaited_once()
    assert rollback_mock.await_args.args[1] == "mrf"
    assert rollback_mock.await_args.args[2].startswith("pd_addr_overlay_rb_")


def test_rekey_stage_create_sql_handles_legacy_and_collapsed_modes():
    """Fast path omits CROSS JOIN LATERAL unnest when no collapsed member arrays exist yet."""
    legacy_sql = overlay_rekey.rekey_stage_create_sql(
        fhir,
        "mrf",
        '"mrf"."stage_rekey"',
        '"mrf"."provider_directory_address_overlay"',
        batch_relation=None,
        archive_refs=None,
        has_existing_members=False,
    )
    collapsed_sql = overlay_rekey.rekey_stage_create_sql(
        fhir,
        "mrf",
        '"mrf"."stage_rekey"',
        '"mrf"."provider_directory_address_overlay"',
        batch_relation=None,
        archive_refs=None,
        has_existing_members=True,
    )
    assert legacy_sql.startswith('CREATE TABLE "mrf"."stage_rekey" AS SELECT ')
    assert "CROSS JOIN LATERAL unnest" not in legacy_sql
    assert "grouped.member_count > 1" in legacy_sql
    assert "ARRAY_AGG(src.source_record_id) AS raw_members" in legacy_sql
    assert "CROSS JOIN LATERAL unnest" in collapsed_sql
    assert "ARRAY_AGG(member.member_record_id) AS raw_members" in collapsed_sql
    assert "cardinality(dedup.members) > 1" in collapsed_sql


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
    monkeypatch.setattr(fhir.db, "status", AsyncMock(return_value="SELECT 1"))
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
    assert (
        await overlay_rekey.maybe_rekey(
            fhir,
            worker_context_by_key,
            {"publish_artifacts_targets": ["address_overlay"]},
            run_id=RUN_ID,
        )
        is None
    )
    assert source._is_ordinary_overlay_launch({"publish_artifacts_targets": ["address_overlay"]}) is False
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
async def test_process_provider_directory_fhir_data_dispatches_overlay_rekey_and_compact(monkeypatch):
    """process_provider_directory_fhir_data routes closed rekey and compact tasks without acquisition setup."""
    ensure_db = AsyncMock()
    rekey_mock = AsyncMock(return_value={"published": True, "rows": 10, "address_alias_generation": 4})
    compact_mock = AsyncMock(
        return_value={
            "published": True,
            "rows": 8,
            "operation": "address_overlay_compact",
            "address_alias_generation": 4,
        }
    )
    monkeypatch.setattr(fhir, "ensure_database", ensure_db)
    monkeypatch.setattr(fhir, "_raise_if_resource_import_cancelled", AsyncMock())
    monkeypatch.setattr(overlay_rekey, "rekey_provider_directory_address_overlay", rekey_mock)
    monkeypatch.setattr(overlay_rekey, "compact_provider_directory_address_overlay", compact_mock)
    monkeypatch.setattr(overlay_rekey.source_policy, "is_source_storage_required", lambda: False)

    worker_context_by_key = {"control_run_id": RUN_ID, "context": {}}
    publish_result = await fhir.process_provider_directory_fhir_data(
        worker_context_by_key, _rekey_params(test_mode=False)
    )
    compact_result = await fhir.process_provider_directory_fhir_data(
        worker_context_by_key, _compact_params(test_mode=False)
    )

    assert ensure_db.await_count == 2
    rekey_mock.assert_awaited_once()
    compact_mock.assert_awaited_once()
    assert publish_result["publish_artifacts_targets"] == ["address_overlay_rekey"]
    assert compact_result["publish_artifacts_targets"] == ["address_overlay_compact"]
    assert compact_result["address_overlay"]["operation"] == "address_overlay_compact"
    assert worker_context_by_key["context"]["audit"] == compact_result
    assert worker_context_by_key["context"]["run"] == 2


@pytest.mark.asyncio
async def test_swap_recovery_handles_cancellation_post_commit_error_and_drop_warning(monkeypatch):
    """Verify rollback on cancellation and post-commit swap error, plus non-fatal rollback drop warning."""
    import asyncio

    _patch_rekey_stage_dependencies(monkeypatch, stage_name="pd_stage_rec", batch_relation=None)
    monkeypatch.setattr(fhir, "_create_address_overlay_stage_indexes", AsyncMock())
    monkeypatch.setattr(fhir, "_swap_address_overlay_stage", AsyncMock())
    rollback_mock = AsyncMock()
    monkeypatch.setattr(overlay_rekey.overlay_verify, "rollback_address_overlay_stage", rollback_mock)
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "capture_incumbent_alias_generation",
        AsyncMock(return_value=3),
    )

    # 1. Task cancellation during post-swap verification drains rollback and restores alias generation.
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "verify_post_swap_against_rollback",
        AsyncMock(side_effect=asyncio.CancelledError()),
    )
    swap_ctx = overlay_rekey._OverlaySwapContext(
        "mrf",
        "pd_stage_rec",
        '"mrf"."pd_stage_rec"',
        '"mrf"."provider_directory_address_overlay"',
        _FakeFence(alias_generation=4),
        _sample_baseline(),
        True,
        RUN_ID,
    )
    with pytest.raises(asyncio.CancelledError):
        await overlay_rekey._swap_and_verify_overlay_stage(fhir, swap_ctx)
    rollback_mock.assert_awaited_once()
    assert rollback_mock.await_args.kwargs["restore_alias_generation"] == 3

    # 2. Post-commit error inside _swap_address_overlay_stage rolls back when rollback_relation exists.
    rollback_mock.reset_mock()
    monkeypatch.setattr(fhir, "_swap_address_overlay_stage", AsyncMock(side_effect=RuntimeError("post_commit_read")))
    with pytest.raises(RuntimeError, match="post_commit_read"):
        await overlay_rekey._swap_and_verify_overlay_stage(fhir, swap_ctx)
    rollback_mock.assert_awaited_once()

    # 3. DROP TABLE failure after verified promotion returns verified result with cleanup warning.
    monkeypatch.setattr(fhir, "_swap_address_overlay_stage", AsyncMock())
    monkeypatch.setattr(
        overlay_rekey.overlay_verify,
        "verify_post_swap_against_rollback",
        AsyncMock(return_value={"verified": True}),
    )
    monkeypatch.setattr(fhir.db, "status", AsyncMock(side_effect=RuntimeError("drop_lock_timeout")))
    report, _timings = await overlay_rekey._swap_and_verify_overlay_stage(fhir, swap_ctx)
    assert report["verified"] is True
    assert "drop_lock_timeout" in report["rollback_cleanup_warning"]
    assert report["retained_rollback_relation"].startswith("pd_addr_overlay_rb_")


def test_verify_sql_avoids_post_unnest_array_and_linear_sample_any():
    """Expanded verify SQL scalarizes member metadata before unnest, and rollback sampling uses IN semijoin."""
    overlay_verify = overlay_rekey.overlay_verify
    table_ref = '"mrf"."provider_directory_address_overlay"'
    for sql in (
        overlay_verify._combined_expanded_verify_sql(table_ref),
        overlay_verify._fast_structural_checks_sql(table_ref),
    ):
        select_clause, from_clause = sql.split(" FROM ", 1)
        assert "member_record_ids" not in select_clause
        assert "array_ndims(" not in sql
        assert "array_lower(" not in sql
        dims_pos = from_clause.index("AS ad(dims)")
        meta_pos = from_clause.index("has_members, card, shape_ok, bad_shape_first")
        unnest_pos = from_clause.index("WITH ORDINALITY AS u(m, next_m, ord)")
        assert dims_pos < meta_pos < unnest_pos

    rollback_cte = overlay_verify._rollback_sample_cte_sql(
        '"mrf"."pd_addr_overlay_rb_test"', rollback_has_existing_members=True
    )
    assert "rb_member.member_record_id IN (SELECT member_record_id FROM live_expanded)" in rollback_cte
    assert "rb_member.member_record_id = ANY(ARRAY(" not in rollback_cte


@pytest.mark.asyncio
async def test_rolling_helpers_and_pre_verified_scope_edge_cases(monkeypatch):
    """Context masking, reloption/env boolean parsing, timestamp sorting, and explicit gather override work cleanly."""
    from process import provider_directory_address_overlay_compact_rolling as compact_rolling

    overlay_verify = overlay_rekey.overlay_verify
    outer = overlay_verify.PreVerifiedPostSwapContext(verified_report={"verified": True})
    with overlay_verify.pre_verified_post_swap_scope(outer):
        assert overlay_verify._PRE_VERIFIED_POST_SWAP.get() is outer
        with overlay_verify.pre_verified_post_swap_scope(None):
            assert overlay_verify._PRE_VERIFIED_POST_SWAP.get() is None
        assert overlay_verify._PRE_VERIFIED_POST_SWAP.get() is outer
    assert overlay_verify._PRE_VERIFIED_POST_SWAP.get() is None

    monkeypatch.delenv("TEST_ROLL_FLAG", raising=False)
    assert compact_rolling._is_env_enabled("TEST_ROLL_FLAG", True) is True
    monkeypatch.setenv("TEST_ROLL_FLAG", "maybe")
    assert compact_rolling._is_env_enabled("TEST_ROLL_FLAG", True) is False
    monkeypatch.setenv("TEST_ROLL_FLAG", "on")
    assert compact_rolling._is_env_enabled("TEST_ROLL_FLAG", False) is True

    ordered_ts = [
        compact_rolling._sortable_timestamp("-infinity"),
        compact_rolling._sortable_timestamp("2026-01-01T00:00:00"),
        compact_rolling._sortable_timestamp("2026-06-01T00:00:00+00:00"),
        compact_rolling._sortable_timestamp("infinity"),
    ]
    assert ordered_ts == sorted(ordered_ts)

    observed_gathers: list[int | None] = []
    monkeypatch.setattr(
        overlay_verify,
        "_resolve_parallel_verify_leaves",
        AsyncMock(return_value=[("leaf_big", 80_000), ("leaf_small", 20_000)]),
    )

    async def _record_query(_leaf: str, gather: int | None) -> str:
        observed_gathers.append(gather)
        return "ok"

    await overlay_verify._run_on_target_or_leaves(SimpleNamespace(), '"mrf"."ovl"', _record_query, gather_workers=1)
    assert observed_gathers == [1, 1]


@pytest.mark.asyncio
async def test_rolling_reconciliation_bound_check_pg_bools_and_gather_env(monkeypatch):
    """Catch-up reconciliation avoids double counting, bound regex rejects ranges, and env gather limit applies."""
    from process import provider_directory_address_overlay_compact_rolling as compact_rolling

    overlay_verify = overlay_rekey.overlay_verify
    assert compact_rolling._is_bound_check_constraint_def(
        "CHECK (((source_id IS NOT NULL) AND ((source_id)::text = 'src_a'::text)))", ("src_a",)
    )
    assert compact_rolling._is_bound_check_constraint_def(
        "CHECK (((source_id IS NOT NULL) AND ((source_id)::text = ANY ((ARRAY['a'::character varying, 'b'::character varying])::text[]))))",
        ("a", "b"),
    )
    assert not compact_rolling._is_bound_check_constraint_def(
        "CHECK (((source_id IS NOT NULL) AND ((source_id)::text >= 'src_a'::text)))", ("src_a",)
    )

    totals = compact_rolling._RollingCompactTotals(alias_generation=4)
    old_base = _sample_baseline(row_count=10, collapsed_groups=2, expanded_member_count=12)
    new_base = _sample_baseline(row_count=12, collapsed_groups=3, expanded_member_count=15)
    compact_rolling._record_skipped_leaf(
        totals, "leaf_old", old_base, {"table_bytes": 100, "indexes_bytes": 20, "total_bytes": 120}
    )
    compact_rolling._record_skipped_leaf(
        totals, "leaf_new", new_base, {"table_bytes": 140, "indexes_bytes": 30, "total_bytes": 170}
    )
    metrics = compact_rolling._assemble_rolling_compact_metrics(
        fhir,
        '"mrf"."provider_directory_address_overlay"',
        totals,
        final_live_names={"leaf_new"},
        orphan_cleanup={},
        total_started=0.0,
    )
    assert (metrics["rows"], metrics["partition_count"], metrics["partial_observation"]) == (12, 1, False)
    assert metrics["storage_bytes"]["compacted"]["total_bytes"] == 170

    monkeypatch.setenv("HLTHPRT_OVERLAY_VERIFY_GATHER_WORKERS", "1")
    executed_sqls: list[str] = []

    @asynccontextmanager
    async def _fake_tx():
        yield

    async def _fake_status(sql: str) -> None:
        executed_sqls.append(sql)

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(transaction=_fake_tx, status=_fake_status, first=AsyncMock(return_value=(1,))),
    )
    await overlay_verify._run_parallel_first(fake_fhir, "SELECT 1;")
    assert executed_sqls == ["SET LOCAL max_parallel_workers_per_gather = 1;"]
