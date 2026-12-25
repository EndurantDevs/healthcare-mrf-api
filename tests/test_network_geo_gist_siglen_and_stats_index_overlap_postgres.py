# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for compact GiST siglen profiles and overlapped stats index scheduling."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg
import pytest

from process import network_compact_preparation as compact_prep
from process import network_geo_search as geo_search
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from process import network_stats
from process.network_stats_contract import STATE_SPECIALTY_TABLE
from tests.test_network_publication_parallel_and_memory_postgres import (
    _independent_overlap_inputs,
    _pool_factory,
    _seed_network_stats_reference_tables,
    _snapshot_geo_and_stats_tables,
    _test_dsn,
    _wave_fixture,
)


def _tracked_overlap_pool_factory(dsn: str):
    pool_metrics_by_name = {"active": 0, "peak": 0, "opened": 0}
    base_pool_factory = _pool_factory(dsn)

    @asynccontextmanager
    async def _factory(max_workers: int = 4):
        pool_metrics_by_name["opened"] += 1
        pool_metrics_by_name["active"] += 1
        pool_metrics_by_name["peak"] = max(pool_metrics_by_name["peak"], pool_metrics_by_name["active"])
        try:
            async with base_pool_factory(max_workers=max_workers) as pool:
                yield pool
        finally:
            pool_metrics_by_name["active"] -= 1

    return _factory, pool_metrics_by_name


def test_stats_index_jobs_assigns_state_specialty_budget_and_lpt_order():
    """Verify state_specialty indexes start first with 4GB/4-worker budgets and smaller tables use 1GB/2-worker."""
    jobs = network_stats.stats_index_jobs("cand_schema")
    assert len(jobs) == 11
    state_spec_prefix = f"{STATE_SPECIALTY_TABLE}_"
    assert jobs[0].name.startswith(state_spec_prefix)
    assert jobs[1].name.startswith(state_spec_prefix)
    for job in jobs[:2]:
        assert dict(job.extra_settings) == {
            "maintenance_work_mem": "4GB",
            "max_parallel_maintenance_workers": "4",
        }
    for job in jobs[2:]:
        assert not job.name.startswith(state_spec_prefix)
        assert dict(job.extra_settings) == {
            "maintenance_work_mem": "1GB",
            "max_parallel_maintenance_workers": "2",
        }


def test_lpt_geo_index_jobs_compact_gist_siglen():
    """Verify _gn, _gn_tax_def45, and _gn_def45 all emit compact siglen=120 on canonical_network_ids."""
    jobs_by_name = {
        job.name: job.statement
        for job in geo_parallel.lpt_geo_index_jobs(
            '"cand".network_geo_search',
            table_name="network_geo_search",
            predicate=geo_search._PREDICATE,
            default_min_score=geo_search.DEFAULT_MIN_ADDRESS_SCORE,
            default_score_index=geo_search._DEFAULT_SCORE_INDEX,
            taxonomy_score_index=geo_search._TAXONOMY_SCORE_INDEX,
            city_index=geo_search._CITY_INDEX,
            network_index=geo_search._NETWORK_INDEX,
        )
    }
    compact_token = f"canonical_network_ids public.gist__intbig_ops(siglen={geo_parallel.GIST_GN_COMPACT_SIGLEN})"
    tax_token = f"taxonomy_array public.gist__intbig_ops(siglen={geo_parallel.GIST_TAXONOMY_SIGLEN})"
    assert compact_token in jobs_by_name["network_geo_search_gn"]
    assert compact_token in jobs_by_name[geo_search._TAXONOMY_SCORE_INDEX]
    assert tax_token in jobs_by_name[geo_search._TAXONOMY_SCORE_INDEX]
    assert compact_token in jobs_by_name[geo_search._DEFAULT_SCORE_INDEX]


@pytest.mark.asyncio
async def test_overlapped_stats_indexes_reuse_geo_pool(monkeypatch):
    """Verify geo and stats indexes build in one shared worker pool with zero second pool open and exact parity."""
    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        copy_target, offices, slices, candidate_by_field = _independent_overlap_inputs(fx)

        async def _fake_artifacts(*_args, **_kwargs):
            return [{"candidate_id": fx.cand_id, "schema_name": fx.cand_schema}]

        monkeypatch.setattr(compact_prep, "capture_compact_edge_artifacts", _fake_artifacts)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            _, seq_geo, seq_stats = await compact_prep._prepare_address_search(
                conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
            )
        seq_digests_by_table = await _snapshot_geo_and_stats_tables(conn, fx.cand_schema)

        pool_factory, pool_metrics_by_name = _tracked_overlap_pool_factory(dsn)
        orig_finalize_stats = network_stats.finalize_network_stats
        finalize_prebuilt_flags: list[bool] = []
        opened_counts: list[int] = []

        async def _tracked_finalize(connection, target, layout, *, is_overlapped=False, has_prebuilt_indexes=False):
            finalize_prebuilt_flags.append(has_prebuilt_indexes)
            opened_counts.append(pool_metrics_by_name["opened"])
            return await orig_finalize_stats(
                connection,
                target,
                layout,
                is_overlapped=is_overlapped,
                has_prebuilt_indexes=has_prebuilt_indexes,
            )

        monkeypatch.setattr(network_stats, "finalize_network_stats", _tracked_finalize)
        with phases.network_worker_pool_factory(pool_factory):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _, par_geo, par_stats = await compact_prep._prepare_address_search(
                    conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
                )
        par_digests_by_table = await _snapshot_geo_and_stats_tables(conn, fx.cand_schema)
        assert finalize_prebuilt_flags == [True]
        assert pool_metrics_by_name["peak"] == 1
        assert pool_metrics_by_name["opened"] == opened_counts[0]
        assert par_geo["sha256"] == seq_geo["sha256"]
        assert par_stats["sha256"] == seq_stats["sha256"]
        assert par_digests_by_table == seq_digests_by_table


async def _fetch_schema_index_names(conn, schema: str) -> set[str]:
    idx_rows = await conn.fetch(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relkind = 'i'",
        schema,
    )
    return {row["relname"] for row in idx_rows}


def _coordinated_index_executor(orig_exec, initial_running: asyncio.Event, followup_started: asyncio.Event):
    async def _exec(worker_conn, job):
        if job.name == "idx_geo_slow":
            initial_running.set()
            await asyncio.wait_for(followup_started.wait(), timeout=10.0)
        elif job.name == "idx_stats_fast" and initial_running.is_set():
            followup_started.set()
        await orig_exec(worker_conn, job)

    return _exec


@pytest.mark.asyncio
async def test_dynamic_index_queue_runs_followup_concurrently(monkeypatch):
    """Verify idle workers run submitted follow-up jobs while a long initial job is still executing."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"dyn_idx_conc_{uuid4().hex[:10]}"
    initial_running, followup_started = asyncio.Event(), asyncio.Event()
    monkeypatch.setattr(
        geo_parallel,
        "_execute_index_job",
        _coordinated_index_executor(geo_parallel._execute_index_job, initial_running, followup_started),
    )
    submitted_batches: list[geo_parallel.SubmittedIndexBatch] = []

    async def _coordinator_work(check_abort):
        await asyncio.wait_for(initial_running.wait(), timeout=10.0)
        check_abort()
        await conn.execute(
            f'CREATE TABLE "{schema}".t_stats (id integer NOT NULL); INSERT INTO "{schema}".t_stats VALUES (10), (20)'
        )
        submitter = geo_parallel.current_index_job_submitter()
        assert submitter is not None
        submitted_batch = await submitter(
            (
                geo_parallel.GeoIndexJob(
                    "idx_stats_fast", f'CREATE UNIQUE INDEX idx_stats_fast ON "{schema}".t_stats (id)', ()
                ),
            )
        )
        assert submitted_batch is not None
        submitted_batches.append(submitted_batch)

    try:
        await conn.execute(
            f'CREATE SCHEMA "{schema}"; CREATE TABLE "{schema}".t_geo (id integer NOT NULL); INSERT INTO "{schema}".t_geo VALUES (1), (2)'
        )
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)
            async with _pool_factory(dsn)(max_workers=2) as pool:
                await geo_parallel._run_index_queue_with_coordinator(
                    conn,
                    pool,
                    (
                        geo_parallel.GeoIndexJob(
                            "idx_geo_slow", f'CREATE INDEX idx_geo_slow ON "{schema}".t_geo (id)', ()
                        ),
                    ),
                    worker_count=2,
                    coordinator_work=_coordinator_work,
                )
            assert followup_started.is_set() and len(submitted_batches) == 1 and submitted_batches[0].is_completed()
            assert geo_parallel.current_index_job_submitter() is None
            await phases.commit_phase(conn)
            assert await _fetch_schema_index_names(conn, schema) == {"idx_geo_slow", "idx_stats_fast"}
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_dynamic_index_queue_one_slot_clamping():
    """Verify a 1-slot pool finishes initial and follow-up jobs cleanly without starvation."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"dyn_idx_slot_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'CREATE TABLE "{schema}".t_base (id integer NOT NULL)')
        await conn.execute(f'INSERT INTO "{schema}".t_base VALUES (1), (2)')
        submitted_batches: list[geo_parallel.SubmittedIndexBatch] = []

        async def _submit_on_one_slot(check_abort):
            check_abort()
            await conn.execute(f'CREATE TABLE "{schema}".t_ok (id integer NOT NULL)')
            await conn.execute(f'INSERT INTO "{schema}".t_ok VALUES (1), (2)')
            submitter = geo_parallel.current_index_job_submitter()
            assert submitter is not None
            batch = await submitter(
                (
                    geo_parallel.GeoIndexJob("idx_ok_1", f'CREATE UNIQUE INDEX idx_ok_1 ON "{schema}".t_ok (id)', ()),
                    geo_parallel.GeoIndexJob("idx_ok_2", f'CREATE INDEX idx_ok_2 ON "{schema}".t_ok (id)', ()),
                )
            )
            assert batch is not None
            submitted_batches.append(batch)

        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)
            async with asyncpg.create_pool(dsn, min_size=1, max_size=1) as pool:
                await geo_parallel._run_index_queue_with_coordinator(
                    conn,
                    pool,
                    (geo_parallel.GeoIndexJob("idx_base", f'CREATE INDEX idx_base ON "{schema}".t_base (id)', ()),),
                    worker_count=4,
                    coordinator_work=_submit_on_one_slot,
                )
            assert len(submitted_batches) == 1 and submitted_batches[0].is_completed()
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_dynamic_index_queue_rejects_duplicates_and_errors():
    """Verify duplicate follow-up names fail closed and failing follow-up jobs propagate bare PG errors."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"dyn_idx_err_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'CREATE TABLE "{schema}".t_dup (id integer NOT NULL)')
        await conn.execute(f'INSERT INTO "{schema}".t_dup VALUES (1), (1)')

        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)

            async def _submit_duplicate(_check_abort):
                submitter = geo_parallel.current_index_job_submitter()
                assert submitter is not None
                dup_job = geo_parallel.GeoIndexJob("dup_idx", f'CREATE INDEX dup_idx ON "{schema}".t_dup (id)', ())
                await submitter((dup_job, dup_job))

            with pytest.raises(ValueError, match="Duplicate follow-up index job name"):
                async with _pool_factory(dsn)(max_workers=2) as pool:
                    await geo_parallel._run_index_queue_with_coordinator(
                        conn,
                        pool,
                        (geo_parallel.GeoIndexJob("idx_d1", f'CREATE INDEX idx_d1 ON "{schema}".t_dup (id)', ()),),
                        worker_count=2,
                        coordinator_work=_submit_duplicate,
                    )

        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)
            failed_batches: list[geo_parallel.SubmittedIndexBatch] = []

            async def _submit_failing(_check_abort):
                submitter = geo_parallel.current_index_job_submitter()
                assert submitter is not None
                batch = await submitter(
                    (
                        geo_parallel.GeoIndexJob(
                            "idx_uniq_fail", f'CREATE UNIQUE INDEX idx_uniq_fail ON "{schema}".t_dup (id)', ()
                        ),
                    )
                )
                assert batch is not None
                failed_batches.append(batch)

            with pytest.raises(asyncpg.UniqueViolationError):
                async with _pool_factory(dsn)(max_workers=2) as pool:
                    await geo_parallel._run_index_queue_with_coordinator(
                        conn,
                        pool,
                        (geo_parallel.GeoIndexJob("idx_d2", f'CREATE INDEX idx_d2 ON "{schema}".t_dup (id)', ()),),
                        worker_count=2,
                        coordinator_work=_submit_failing,
                    )
            assert len(failed_batches) == 1 and not failed_batches[0].is_completed()
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
