# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure-Python unit tests for deduplicated overlay alias rewrite and parallel stage index helpers."""

from __future__ import annotations

import asyncio
import itertools
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from db.connection import Database
from process import provider_directory_address_overlay_alias_fast as alias_fast
from process import provider_directory_address_overlay_role_parallel as role_parallel
from process.ext import address_alias_sql


class _FakePool:
    def __init__(self, pool_size: int, max_overflow: int = 0) -> None:
        self._pool_size = pool_size
        self._max_overflow = max_overflow

    def size(self) -> int:
        return self._pool_size


class _FakeDatabase:
    """Minimal DB stub with class-level async methods to exercise real-DB detection and cleanup."""

    def __init__(
        self,
        *,
        pool_size: int = 8,
        max_overflow: int = 2,
        in_tx: bool = False,
        status_side_effect=None,
        scalar_side_effect=None,
    ) -> None:
        self.engine = SimpleNamespace(pool=_FakePool(pool_size, max_overflow))
        self._in_tx = in_tx
        self._status_side_effect = status_side_effect
        self._scalar_side_effect = scalar_side_effect
        self.status_calls: list[str] = []
        self.scalar_calls: list[str] = []

    def _transaction_binding(self):
        return object() if self._in_tx else None

    def _reader_binding(self):
        return None

    @asynccontextmanager
    async def transaction(self):
        yield

    async def status(self, sql: str, **_kwargs):
        self.status_calls.append(sql)
        if self._status_side_effect is not None:
            return await self._status_side_effect(sql)
        return "OK"

    async def scalar(self, sql: str, **_kwargs):
        self.scalar_calls.append(sql)
        if self._scalar_side_effect is not None:
            return await self._scalar_side_effect(sql)
        return 0

    async def first(self, _sql: str, **_kwargs):
        return None


def _fake_fhir(db: _FakeDatabase) -> SimpleNamespace:
    dropped_refs: list[str] = []
    stage_ids = itertools.count(1)

    def _next_stage_name(owner_run_id: str | None) -> str:
        prefix = owner_run_id or "anon"
        return f"provider_directory_address_overlay_stage_{prefix}_{next(stage_ids)}"

    async def _drop_best_effort(ref: str) -> None:
        dropped_refs.append(ref)

    return SimpleNamespace(
        db=db,
        overlay_keys=SimpleNamespace(_BUILD_SCOPE=None),
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE="provider_directory_address_overlay",
        _dropped_refs=dropped_refs,
        _q=lambda ident: f'"{ident}"',
        _qt=lambda schema, table: f'"{schema}"."{table}"',
        _unscoped_qt=lambda schema, table: f'"{schema}"."{table}"',
        _address_overlay_stage_table_name=_next_stage_name,
        _drop_address_overlay_stage_best_effort=_drop_best_effort,
        _coerce_rowcount=lambda val: int(val) if isinstance(val, int) else 0,
        _address_overlay_index_name=lambda table, suffix: f"{table}_{suffix}",
        _provider_directory_profile_capacity_admission=lambda: None,
        address_overlay_alias_columns=lambda: {
            "address_key": "target.address_key",
            "premise_key": "COALESCE(target.premise_key, stage_row.premise_key)",
        },
    )


def test_configured_env_parsers_clamp_and_validate(monkeypatch):
    """Worker count, work_mem, and stage index concurrency respect env bounds and fallbacks."""
    monkeypatch.setenv("HLTHPRT_OVERLAY_ALIAS_PARALLEL_WORKERS", "999")
    assert alias_fast.configured_alias_parallel_workers() == alias_fast.MAX_ALIAS_PARALLEL_WORKERS
    monkeypatch.setenv("HLTHPRT_OVERLAY_ALIAS_PARALLEL_WORKERS", "not-an-int")
    assert alias_fast.configured_alias_parallel_workers() == alias_fast.DEFAULT_ALIAS_PARALLEL_WORKERS

    monkeypatch.setenv("HLTHPRT_OVERLAY_ALIAS_WORK_MEM", "512MB")
    assert alias_fast.configured_alias_work_mem() == "512MB"
    monkeypatch.setenv("HLTHPRT_OVERLAY_ALIAS_WORK_MEM", "10MB; DROP TABLE x")
    assert alias_fast.configured_alias_work_mem() == alias_fast.DEFAULT_ALIAS_WORK_MEM

    monkeypatch.setenv("HLTHPRT_OVERLAY_STAGE_INDEX_CONCURRENCY", "4")
    assert alias_fast.configured_stage_index_concurrency(_fake_fhir(_FakeDatabase(pool_size=3, max_overflow=2))) == 3
    assert alias_fast.configured_stage_index_concurrency(_fake_fhir(_FakeDatabase(pool_size=8, max_overflow=0))) == 4
    assert alias_fast.configured_stage_index_concurrency(_fake_fhir(_FakeDatabase(pool_size=2, max_overflow=0))) == 1
    no_pool = SimpleNamespace(db=SimpleNamespace(engine=SimpleNamespace(pool=None)))
    assert alias_fast.configured_stage_index_concurrency(no_pool) == 1


def test_uses_real_database_recovers_after_monkeypatch_undo(monkeypatch):
    """_uses_real_database must return True -> False -> True across monkeypatch patch and undo."""
    database = Database()
    database.engine = object()
    fhir = SimpleNamespace(db=database)
    assert alias_fast._uses_real_database(fhir) is True

    with monkeypatch.context() as scoped:
        scoped.setattr(database, "status", AsyncMock())
        assert alias_fast._uses_real_database(fhir) is False
    assert alias_fast._uses_real_database(fhir) is True

    fake_namespace = SimpleNamespace(db=SimpleNamespace(engine=object(), status=AsyncMock(), scalar=AsyncMock()))
    assert alias_fast._uses_real_database(fake_namespace) is False


@pytest.mark.asyncio
async def test_drain_and_reraise_cancel_stops_immediately_when_cleanup_cancelled():
    """Shutdown cancellation of cleanup_task must re-raise immediately rather than looping."""
    started = asyncio.Event()

    async def _cleanup() -> None:
        started.set()
        await asyncio.sleep(60)

    cleanup_task = asyncio.create_task(_cleanup())
    drain_task = asyncio.create_task(role_parallel._drain_and_reraise_cancel(cleanup_task))
    await started.wait()
    cleanup_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(drain_task, timeout=1.0)


@pytest.mark.asyncio
async def test_parallel_alias_cleanup_drops_only_created_tables():
    """Cleanup must never drop scratch tables whose CREATE failed or never ran."""

    async def _fail_candidate_ctas(sql: str):
        if "CREATE UNLOGGED TABLE" in sql:
            raise RuntimeError("duplicate table")
        return "OK"

    db_fail = _FakeDatabase(status_side_effect=_fail_candidate_ctas)
    fhir_fail = _fake_fhir(db_fail)
    with pytest.raises(RuntimeError, match="duplicate table"):
        await alias_fast._run_parallel_alias_rewrite(
            fhir_fail,
            schema="mrf",
            stage_ref='"mrf"."stage_a"',
            aliases='"mrf"."address_alias_v1"',
            archive='"mrf"."address_archive_v2"',
            assignments="address_key = target.address_key",
        )
    assert fhir_fail._dropped_refs == []

    # When zero candidates exist, only cand_ref was created and dropped; validated_ref is never dropped.
    db_zero = _FakeDatabase(scalar_side_effect=AsyncMock(return_value=0))
    fhir_zero = _fake_fhir(db_zero)
    rewritten = await alias_fast._run_parallel_alias_rewrite(
        fhir_zero,
        schema="mrf",
        stage_ref='"mrf"."stage_b"',
        aliases='"mrf"."address_alias_v1"',
        archive='"mrf"."address_archive_v2"',
        assignments="address_key = target.address_key",
    )
    assert rewritten == 0
    assert len(fhir_zero._dropped_refs) == 1
    assert fhir_zero._dropped_refs[0].endswith('_1"')


@pytest.mark.asyncio
async def test_parallel_alias_rowcount_mismatch_fails_closed():
    """If Tid Scan UPDATE rowcount diverges from validated SUM(row_count), fail closed and drop both scratches."""
    scalar_values = iter([2, False, 5])

    async def _scalar(_sql: str):
        return next(scalar_values)

    async def _status(sql: str):
        if "UPDATE " in sql:
            return 4
        return "OK"

    db = _FakeDatabase(status_side_effect=_status, scalar_side_effect=_scalar)
    fhir = _fake_fhir(db)
    with pytest.raises(RuntimeError, match="row count mismatch"):
        await alias_fast._run_parallel_alias_rewrite(
            fhir,
            schema="mrf",
            stage_ref='"mrf"."stage_c"',
            aliases='"mrf"."address_alias_v1"',
            archive='"mrf"."address_archive_v2"',
            assignments="address_key = target.address_key",
        )
    assert len(fhir._dropped_refs) == 2


@pytest.mark.asyncio
async def test_create_overlay_indexes_guards_and_parallel_fanout(monkeypatch):
    """Live tables and outer transactions stay sequential; stage tables run bounded parallel builds."""
    db_tx = _FakeDatabase(pool_size=8, in_tx=True)
    fhir_tx = _fake_fhir(db_tx)
    parallel_calls: list[int] = []

    async def _fake_bounded(factories, concurrency, **_kwargs):
        parallel_calls.append(concurrency)
        return [await factory() for factory in factories]

    monkeypatch.setattr(alias_fast.role_parallel, "_run_bounded", _fake_bounded)
    await alias_fast.create_overlay_indexes(
        fhir_tx, "mrf", "stage_tbl", include_premise_index=True, include_scope_index=True, parallel=True
    )
    assert parallel_calls == []
    assert len(db_tx.status_calls) == 7

    db_stage = _FakeDatabase(pool_size=8, in_tx=False)
    fhir_stage = _fake_fhir(db_stage)
    await alias_fast.create_overlay_indexes(
        fhir_stage, "mrf", "stage_tbl", include_premise_index=True, include_scope_index=True, parallel=True
    )
    assert parallel_calls == [4]
    assert sum("INDEX IF NOT EXISTS" in sql for sql in db_stage.status_calls) == 7


def test_sql_templates_avoid_materialized_active_aliases_cte():
    """Alias SQL must join active aliases directly inside distinct_stage to allow Parallel Hash Join."""
    for sql in (
        address_alias_sql.OVERLAY_ALIAS_VIOLATION_SQL,
        address_alias_sql.overlay_alias_rewrite_sql(
            schema="mrf",
            stage_ref='"mrf"."stage_x"',
            aliases='"mrf"."address_alias_v1"',
            archive='"mrf"."address_archive_v2"',
            assignments="address_key = target.address_key",
            has_evidence_match_fn=True,
        ),
        address_alias_sql.residual_alias_source_count_sql(
            schema="mrf",
            stage_relation='"mrf"."stage_x"',
            archive_relation='"mrf"."address_archive_v2"',
            has_evidence_match_fn=True,
        ),
        alias_fast._candidate_ctas_sql(
            '"mrf"."cand"',
            '"mrf"."stage_x"',
            '"mrf"."address_alias_v1"',
            '"mrf"."address_archive_v2"',
        ),
    ):
        assert "active_aliases AS MATERIALIZED" not in sql
        assert "revoked_at IS NULL" in sql

    no_fn_rewrite = address_alias_sql.overlay_alias_rewrite_sql(
        schema="mrf",
        stage_ref='"mrf"."stage_x"',
        aliases='"mrf"."address_alias_v1"',
        archive='"mrf"."address_archive_v2"',
        assignments="address_key = target.address_key",
        has_evidence_match_fn=False,
    )
    assert "active_targets AS MATERIALIZED" in no_fn_rewrite
    no_fn_residual = address_alias_sql.residual_alias_source_count_sql(
        schema="mrf",
        stage_relation='"mrf"."stage_x"',
        archive_relation='"mrf"."address_archive_v2"',
        has_evidence_match_fn=False,
        has_alias_kind=True,
    )
    assert "alias_kind <>" in no_fn_residual
