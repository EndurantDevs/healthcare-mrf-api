# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import importlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import entity_address_batch
from process import provider_directory_address_overlay_archive as overlay_archive
from process import provider_directory_cms_preparation as cms_preparation

directory = importlib.import_module("process.provider_directory_fhir")


def _stub_archive_step(monkeypatch, *, staged, resolve):
    mocks_by_name = {
        "status": AsyncMock(return_value=f"SELECT {staged}"),
        "resolve": resolve,
        "drop": AsyncMock(),
        "coordinates": AsyncMock(return_value=1),
        "fence": Mock(),
    }

    @asynccontextmanager
    async def fence():
        resolve.assert_not_awaited()
        yield
        mocks_by_name["coordinates"].assert_awaited_once()
        mocks_by_name["fence"]()

    monkeypatch.setattr(directory, "_provider_directory_active_artifact_dataset_transaction", fence)
    monkeypatch.setattr(directory, "_is_table_present", AsyncMock(return_value=True))
    monkeypatch.setattr(directory.db, "status", mocks_by_name["status"])
    monkeypatch.setattr(directory, "resolve_into_archive", resolve)
    monkeypatch.setattr(directory, "_backfill_archive_openaddresses_coordinates", mocks_by_name["coordinates"])
    monkeypatch.setattr(directory, "_drop_address_overlay_stage_best_effort", mocks_by_name["drop"])
    return mocks_by_name


@pytest.mark.asyncio
async def test_archive_step_adds_missing_addresses_and_drops_its_scratch(monkeypatch):
    reasons_by_name = {"canonical_materializer_rust": 1, "canonical_materializer_sql": 0}
    resolve = AsyncMock(return_value=SimpleNamespace(inserted=2, provenance_updates=1, reason_buckets=reasons_by_name))
    mocks_by_name = _stub_archive_step(monkeypatch, staged=3, resolve=resolve)

    metrics = await overlay_archive.archive_missing(directory, "mrf", '"mrf"."overlay_stage"')

    assert metrics == {
        "staged": 3,
        "inserted": 2,
        "provenance_updates": 1,
        "keys_computed_by": "rust",
        "openaddresses_coordinate_backfill_rows": 1,
    }
    status_calls = mocks_by_name["status"].await_args_list
    stage_sql = status_calls[0].args[0]
    key_sql = status_calls[1].args[0]
    assert len(status_calls) == 2
    scratch_table = resolve.await_args.args[0]
    scratch_ref = f'"mrf"."{scratch_table}"'
    assert f"CREATE UNLOGGED TABLE {scratch_ref}" in stage_sql
    assert 'FROM "mrf"."overlay_stage" AS stage_row' in stage_sql
    assert 'NOT EXISTS (\n                SELECT 1 FROM "mrf"."address_archive_v2"' in stage_sql
    # The resolver computes the key itself; the overlay key returns only for the coordinate lookup.
    assert "NULL::uuid AS address_key" in stage_sql
    assert key_sql == f"UPDATE {scratch_ref} SET address_key = overlay_address_key;"
    assert resolve.await_args.kwargs == {
        "source_bit": directory.PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_SOURCE_BIT,
        "priority": directory.PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_PRIORITY,
        "schema": "mrf",
        "archive_table": overlay_archive.ARCHIVE_TABLE,
        "timeout": overlay_archive.RESOLVE_TIMEOUT,
        "zip_restore_complete": True,
    }
    mocks_by_name["coordinates"].assert_awaited_once_with(
        "mrf", scratch_table, archive_table=overlay_archive.ARCHIVE_TABLE
    )
    # Both archive writes ran inside the dataset fence.
    mocks_by_name["fence"].assert_called_once_with()
    mocks_by_name["drop"].assert_awaited_once_with(scratch_ref)


@pytest.mark.asyncio
async def test_archive_step_stops_when_no_address_is_missing(monkeypatch):
    resolve = AsyncMock()
    mocks_by_name = _stub_archive_step(monkeypatch, staged=0, resolve=resolve)

    assert await overlay_archive.archive_missing(directory, "mrf", '"mrf"."overlay_stage"') == {
        "staged": 0,
        "inserted": 0,
    }
    resolve.assert_not_awaited()
    mocks_by_name["drop"].assert_awaited_once()


@pytest.mark.asyncio
async def test_archive_step_failure_fails_the_build_and_drops_its_scratch(monkeypatch):
    resolve = AsyncMock(side_effect=RuntimeError("archive unavailable"))
    mocks_by_name = _stub_archive_step(monkeypatch, staged=3, resolve=resolve)

    with pytest.raises(RuntimeError, match="archive unavailable"):
        await overlay_archive.archive_missing(directory, "mrf", '"mrf"."overlay_stage"')
    mocks_by_name["drop"].assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", ["staged_archive", "profile_admission", "nonprofile_admission", "no_archive"])
async def test_archive_step_skips_builds_without_a_writable_archive(monkeypatch, owner):
    mocks_by_name = _stub_archive_step(monkeypatch, staged=3, resolve=AsyncMock())
    relations_by_name = {"address_archive_v2": "archive_delta"} if owner == "staged_archive" else {}
    if owner == "profile_admission":
        monkeypatch.setattr(directory, "_provider_directory_profile_capacity_admission", object)
    if owner == "no_archive":
        monkeypatch.setattr(directory, "_is_table_present", AsyncMock(return_value=False))
    admission_token = cms_preparation._ACTIVE.set(object() if owner == "nonprofile_admission" else None)
    try:
        with directory._provider_directory_artifact_relation_scope(relations_by_name):
            skipped = await overlay_archive.archive_missing(directory, "mrf", '"mrf"."overlay_stage"')
    finally:
        cms_preparation._ACTIVE.reset(admission_token)

    assert skipped == {"skipped": True, "reason": "archive_not_writable"}
    mocks_by_name["status"].assert_not_awaited()
    mocks_by_name["drop"].assert_not_awaited()


def test_missing_address_stage_keeps_the_location_archive_state_rule():
    stage_sql = overlay_archive.missing_addresses_sql("stage", "archive", "missing")

    assert "COALESCE(NULLIF(stage_row.state_name, ''), stage_row.state_code) AS state_name" in stage_sql
    assert "NOT IN ('UN', 'XX', 'ZZ', 'NULL', 'N/A')" in stage_sql
    # Not one row per key: a copied row can share its stored key with an address the current rules key apart.
    assert "SELECT DISTINCT\n" in stage_sql
    assert "DISTINCT ON" not in stage_sql


def test_null_key_metrics_count_dropped_directory_keys():
    counted_rows = [
        SimpleNamespace(_mapping={"source": "provider_directory_fhir", "rows": 7}),
        SimpleNamespace(_mapping={"source": "nppes", "rows": None}),
    ]

    assert entity_address_batch.null_key_metrics(counted_rows) == {
        "practice_null_address_key_by_source": {"provider_directory_fhir": 7, "nppes": 0},
        "dropped_directory_address_key_rows": 7,
    }
    assert entity_address_batch.null_key_metrics([])["dropped_directory_address_key_rows"] == 0


@pytest.mark.asyncio
async def test_archive_step_skips_when_role_lacks_archive_write_privileges(monkeypatch):
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast

    mocks_by_name = _stub_archive_step(monkeypatch, staged=3, resolve=AsyncMock())
    monkeypatch.setattr(overlay_alias_fast, "_uses_real_database", lambda _fhir: True)
    scalar = AsyncMock(return_value=False)
    monkeypatch.setattr(directory.db, "scalar", scalar)

    skipped = await overlay_archive.archive_missing(directory, "mrf", '"mrf"."overlay_stage"')

    assert skipped == {"skipped": True, "reason": "archive_not_writable"}
    scalar.assert_awaited_once()
    assert "has_table_privilege" in scalar.await_args.args[0]
    mocks_by_name["status"].assert_not_awaited()
    mocks_by_name["drop"].assert_not_awaited()


@pytest.mark.asyncio
async def test_active_artifact_transaction_uses_ordinary_fence_without_dataset_update(monkeypatch):
    from process import provider_directory_generic_source_artifacts as generic_artifacts

    fence = SimpleNamespace(datasets=(SimpleNamespace(source_id="src-1"),))
    admission = SimpleNamespace(factory=None, replacement_scope=None, fence_hash="fence-hash")
    events = []

    @asynccontextmanager
    async def fake_transaction():
        events.append("tx_enter")
        yield
        events.append("tx_exit")

    async def fake_lock_controls(_dir, _fence, _db):
        events.append("lock_controls")

    async def fake_verify_header(_dir, _fence, _exec, *, for_update):
        events.append(("verify_header", for_update))

    async def fake_verify_locked(_dir, _fence, _db):
        events.append("verify_locked")

    monkeypatch.setattr(directory.db, "transaction", fake_transaction)
    monkeypatch.setattr(generic_artifacts, "current", lambda _dir: admission)
    monkeypatch.setattr(generic_artifacts, "is_fence_held", lambda _dir, _f, _db: False)
    monkeypatch.setattr(generic_artifacts, "desired_fence_hash", lambda _f: "fence-hash")
    monkeypatch.setattr(generic_artifacts, "_lock_ordinary_controls", fake_lock_controls)
    monkeypatch.setattr(generic_artifacts, "_verify_header", fake_verify_header)
    monkeypatch.setattr(generic_artifacts.replacement, "verify_locked", fake_verify_locked)
    monkeypatch.setattr(directory, "is_uhc_flex_profile_source", lambda _src: False)
    monkeypatch.setattr(
        directory,
        "_lock_and_verify_artifact_dataset_fence",
        AsyncMock(side_effect=AssertionError("must not take FOR UPDATE on ordinary worker")),
    )

    fence_token = directory._PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE.set(fence)
    try:
        async with directory._provider_directory_active_artifact_dataset_transaction():
            events.append("body")
    finally:
        directory._PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE.reset(fence_token)

    assert events == [
        "tx_enter",
        "lock_controls",
        ("verify_header", False),
        "verify_locked",
        "body",
        ("verify_header", False),
        "tx_exit",
    ]


@pytest.mark.asyncio
async def test_active_artifact_transaction_uses_factory_fence_when_factory_present(monkeypatch):
    from process import provider_directory_generic_source_artifacts as generic_artifacts

    fence = SimpleNamespace(datasets=(SimpleNamespace(source_id="src-1"),))
    executor_sentinel = object()
    events = []

    @asynccontextmanager
    async def fake_transaction():
        events.append("tx_enter")
        yield
        events.append("tx_exit")

    @asynccontextmanager
    async def fake_factory_fence(_db):
        events.append("factory_enter")
        yield executor_sentinel
        events.append("factory_exit")

    admission = SimpleNamespace(
        factory=SimpleNamespace(artifact_fence=fake_factory_fence),
        replacement_scope=None,
        fence_hash="fence-hash",
    )

    async def fake_lock_controls(_dir, _fence, _db):
        events.append("lock_controls")

    async def fake_verify_header(_dir, _fence, executor, *, for_update):
        events.append(("verify_header", executor is executor_sentinel, for_update))

    async def fake_verify_locked(_dir, _fence, _db):
        events.append("verify_locked")

    monkeypatch.setattr(directory.db, "transaction", fake_transaction)
    monkeypatch.setattr(generic_artifacts, "current", lambda _dir: admission)
    monkeypatch.setattr(generic_artifacts, "is_fence_held", lambda _dir, _f, _db: False)
    monkeypatch.setattr(generic_artifacts, "desired_fence_hash", lambda _f: "fence-hash")
    monkeypatch.setattr(generic_artifacts, "_lock_ordinary_controls", fake_lock_controls)
    monkeypatch.setattr(generic_artifacts, "_verify_header", fake_verify_header)
    monkeypatch.setattr(generic_artifacts.replacement, "verify_locked", fake_verify_locked)

    fence_token = directory._PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE.set(fence)
    try:
        async with directory._provider_directory_active_artifact_dataset_transaction():
            events.append("body")
    finally:
        directory._PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE.reset(fence_token)

    assert events == [
        "tx_enter",
        "lock_controls",
        "factory_enter",
        ("verify_header", True, True),
        "verify_locked",
        "body",
        "factory_exit",
        "tx_exit",
    ]
