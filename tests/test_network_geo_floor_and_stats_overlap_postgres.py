# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL tests for overlapped stats finalization, custom-office diff, and fail-closed ref generations."""

from __future__ import annotations

import asyncio
from uuid import uuid4

import asyncpg
import pytest

from process import network_geo_search_delta as geo_delta
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from tests.test_network_geo_search_delta_postgres import (
    _DEFAULT_GENS_BY_KEY,
    _address_artifact_doc,
    _patch_manifest_resolver,
    _PredecessorRegistration,
    _register_published_predecessor,
    _run_prepare,
    _seed_candidate_slices,
    _seed_control_and_address_world,
    _snapshot_geo_rows,
)
from tests.test_network_publication_parallel_and_memory_postgres import _pool_factory, _test_dsn


def _blocking_slow_initial_executor(
    orig_exec,
    slow_started: asyncio.Event,
    release_slow: asyncio.Event,
    fast_done: asyncio.Event,
):
    async def _exec(worker_conn, job):
        if job.name == "idx_geo_slow":
            slow_started.set()
            await asyncio.wait_for(release_slow.wait(), timeout=10.0)
        await orig_exec(worker_conn, job)
        if job.name == "idx_geo_pkey":
            fast_done.set()

    return _exec


def _two_geo_jobs(schema: str, first_name: str = "idx_geo_slow") -> tuple[geo_parallel.GeoIndexJob, ...]:
    return (
        geo_parallel.GeoIndexJob(first_name, f'CREATE INDEX {first_name} ON "{schema}".t_geo (id)', ()),
        geo_parallel.GeoIndexJob("idx_geo_pkey", f'CREATE UNIQUE INDEX idx_geo_pkey ON "{schema}".t_geo (id)', ()),
    )


@pytest.mark.asyncio
async def test_batch_and_initial_waiters_complete_before_slow_gist(monkeypatch):
    """Initial pkey waiter and follow-up batch waiter both wake while a slow sibling initial job is still running."""
    dsn, schema = _test_dsn(), f"geo_wait_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    slow_started, release_slow, fast_done = asyncio.Event(), asyncio.Event(), asyncio.Event()
    monkeypatch.setattr(
        geo_parallel,
        "_execute_index_job",
        _blocking_slow_initial_executor(geo_parallel._execute_index_job, slow_started, release_slow, fast_done),
    )
    observed_events: list[str] = []

    async def _coordinator(check_abort):
        await asyncio.wait_for(slow_started.wait(), timeout=10.0)
        wait_initial = geo_parallel.current_initial_index_waiter()
        assert wait_initial is not None and await wait_initial("idx_geo_pkey") is True and not release_slow.is_set()
        observed_events.append("pkey_ready_while_slow_running")
        await conn.execute(
            f'CREATE TABLE "{schema}".t_stats (id integer NOT NULL); INSERT INTO "{schema}".t_stats VALUES (1), (2)'
        )
        submitter = geo_parallel.current_index_job_submitter()
        assert submitter is not None
        stats_job = geo_parallel.GeoIndexJob(
            "idx_stats_pk", f'CREATE UNIQUE INDEX idx_stats_pk ON "{schema}".t_stats (id)', ()
        )
        batch = await submitter((stats_job,))
        assert batch is not None and await batch.has_completed_batch() is True and not release_slow.is_set()
        observed_events.append("batch_ready_while_slow_running")
        check_abort()
        release_slow.set()

    try:
        await conn.execute(
            f'CREATE SCHEMA "{schema}"; CREATE TABLE "{schema}".t_geo (id integer NOT NULL); '
            f'INSERT INTO "{schema}".t_geo VALUES (1), (2)'
        )
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)
            async with _pool_factory(dsn)(max_workers=2) as pool:
                await geo_parallel._run_index_queue_with_coordinator(
                    conn, pool, _two_geo_jobs(schema), worker_count=2, coordinator_work=_coordinator
                )
        assert observed_events == ["pkey_ready_while_slow_running", "batch_ready_while_slow_running"]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_custom_pair(conn: asyncpg.Connection, root: str) -> None:
    for table_name in ("pred_custom", "curr_custom"):
        await conn.execute(
            f'CREATE TABLE "{root}"."{table_name}" (LIKE "{root}".entity_address_unified INCLUDING DEFAULTS)'
        )
        await conn.execute(f'ALTER TABLE "{root}"."{table_name}" ADD PRIMARY KEY (location_key)')
        await conn.execute(
            f'INSERT INTO "{root}"."{table_name}" '
            f"SELECT * FROM \"{root}\".entity_address_unified WHERE location_key IN ('lk_1a', 'lk_3a')"
        )
        await conn.execute(f'UPDATE "{root}"."{table_name}" SET row_origin = \'network_custom\'')


async def _assert_custom_diff_modes(conn, dsn, root, ids_by_key, schemas_by_key, pred_ctx, monkeypatch):
    seed_counts: list[int] = []
    orig_seed = geo_delta._populate_seed_dirty_lks

    async def _spy_seed(*args, **kwargs):
        count = await orig_seed(*args, **kwargs)
        seed_counts.append(count)
        return count

    monkeypatch.setattr(geo_delta, "_populate_seed_dirty_lks", _spy_seed)
    _, same_extras = await _run_prepare(
        conn, dsn, root, ids_by_key["same"], custom_table="curr_custom", predecessor_context=pred_ctx
    )
    assert same_extras["geo_search_delta_chain_depth"] == 1 and seed_counts == [0]
    assert await _snapshot_geo_rows(conn, schemas_by_key["same"]) == await _snapshot_geo_rows(
        conn, schemas_by_key["pred"]
    )
    await conn.execute(f"UPDATE \"{root}\".curr_custom SET second_line = 'Suite 9B' WHERE location_key = 'lk_3a'")
    _, edit_extras = await _run_prepare(
        conn, dsn, root, ids_by_key["edit"], custom_table="curr_custom", predecessor_context=pred_ctx
    )
    await _run_prepare(conn, dsn, root, ids_by_key["full"], custom_table="curr_custom")
    assert edit_extras["geo_search_delta_chain_depth"] == 1 and seed_counts == [0, 1]
    assert await _snapshot_geo_rows(conn, schemas_by_key["edit"]) == await _snapshot_geo_rows(
        conn, schemas_by_key["full"]
    )
    await conn.execute(
        f'UPDATE "{root}".reference_family_result_generation '
        "SET origin_lineage_id = NULL, origin_generation = NULL, published_at = NULL WHERE importer_id = 'tiger'"
    )
    _, notiger_extras = await _run_prepare(
        conn, dsn, root, ids_by_key["notiger"], custom_table="curr_custom", predecessor_context=pred_ctx
    )
    assert notiger_extras["geo_search_delta_chain_depth"] == 0


@pytest.mark.asyncio
async def test_delta_custom_office_exact_diff_and_ref_gen_fail_closed(monkeypatch):
    """Unchanged custom rows produce zero seeds, single-row custom edits recompute only that row, and null TIGER fails closed."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_cdiff_{uuid4().hex[:8]}"
    ids_by_key = {key: uuid4() for key in ("pred", "same", "edit", "full", "notiger")}
    schemas_by_key = {key: f"network_candidate_{cid.hex}" for key, cid in ids_by_key.items()}
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        await _seed_custom_pair(conn, root)
        offices_by_key = {"lk_1a": [10], "lk_3a": [10, 20]}
        for key, cid in ids_by_key.items():
            await _seed_candidate_slices(conn, schemas_by_key[key], cid, offices_by_key)
        pred_geo, pred_extras = await _run_prepare(conn, dsn, root, ids_by_key["pred"], custom_table="pred_custom")
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                schemas_by_key["pred"],
                ids_by_key["pred"],
                pred_geo,
                pred_extras,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
            ),
        )
        _patch_manifest_resolver(monkeypatch, ids_by_key["pred"], schemas_by_key["pred"])
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)
        await _assert_custom_diff_modes(conn, dsn, root, ids_by_key, schemas_by_key, pred_ctx, monkeypatch)
    finally:
        for schema_name in (*schemas_by_key.values(), root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_independent_worker_cancellation_wakes_waiters_without_deadlock(monkeypatch):
    """Unexpected cancellation of one index worker wakes initial and batch waiters instead of deadlocking."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"geo_cancel_{uuid4().hex[:10]}"
    orig_exec = geo_parallel._execute_index_job

    async def _cancel_pkey_worker(worker_conn, job):
        if job.name == "idx_geo_pkey":
            raise asyncio.CancelledError("synthetic_worker_cancel")
        await orig_exec(worker_conn, job)

    monkeypatch.setattr(geo_parallel, "_execute_index_job", _cancel_pkey_worker)

    async def _coordinator(_check_abort):
        wait_initial = geo_parallel.current_initial_index_waiter()
        assert wait_initial is not None
        await wait_initial("idx_geo_pkey")

    try:
        await conn.execute(
            f'CREATE SCHEMA "{schema}"; CREATE TABLE "{schema}".t_geo (id integer NOT NULL); '
            f'INSERT INTO "{schema}".t_geo VALUES (1), (2)'
        )
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)
            with pytest.raises(RuntimeError, match="worker was cancelled"):
                async with _pool_factory(dsn)(max_workers=2) as pool:
                    await asyncio.wait_for(
                        geo_parallel._run_index_queue_with_coordinator(
                            conn,
                            pool,
                            (
                                geo_parallel.GeoIndexJob(
                                    "idx_geo_other", f'CREATE INDEX idx_geo_other ON "{schema}".t_geo (id)', ()
                                ),
                                geo_parallel.GeoIndexJob(
                                    "idx_geo_pkey", f'CREATE UNIQUE INDEX idx_geo_pkey ON "{schema}".t_geo (id)', ()
                                ),
                            ),
                            worker_count=2,
                            coordinator_work=_coordinator,
                        ),
                        timeout=10.0,
                    )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_migrated_null_origin_tiger_fails_closed_and_deletion_clears_scores(monkeypatch):
    """Migrated local_generation=0 with NULL origin fails closed; deleting only scored row clears scores_populated."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_score_del_{uuid4().hex[:8]}"
    ids_by_key = {key: uuid4() for key in ("pred", "del_delta", "del_full", "unboot")}
    schemas_by_key = {key: f"network_candidate_{cid.hex}" for key, cid in ids_by_key.items()}
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        # Add migrated local_lineage_id + local_generation columns matching production schema.
        await conn.execute(
            f'ALTER TABLE "{root}".reference_family_result_generation '
            "ADD COLUMN local_lineage_id uuid NOT NULL DEFAULT gen_random_uuid(), "
            "ADD COLUMN local_generation bigint NOT NULL DEFAULT 0"
        )
        await conn.execute(
            f'UPDATE "{root}".entity_address_unified SET global_logit = NULL, confidence_score = NULL '
            "WHERE location_key = 'lk_3a'"
        )
        await _seed_candidate_slices(conn, schemas_by_key["pred"], ids_by_key["pred"], {"lk_1a": [10], "lk_3a": [20]})
        await _seed_candidate_slices(conn, schemas_by_key["del_delta"], ids_by_key["del_delta"], {"lk_3a": [20]})
        await _seed_candidate_slices(conn, schemas_by_key["del_full"], ids_by_key["del_full"], {"lk_3a": [20]})
        await _seed_candidate_slices(conn, schemas_by_key["unboot"], ids_by_key["unboot"], {"lk_3a": [20]})

        pred_geo, pred_extras = await _run_prepare(conn, dsn, root, ids_by_key["pred"])
        assert pred_geo.get("scores_populated") is not False
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                schemas_by_key["pred"],
                ids_by_key["pred"],
                pred_geo,
                pred_extras,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
            ),
        )
        _patch_manifest_resolver(monkeypatch, ids_by_key["pred"], schemas_by_key["pred"])
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)

        del_delta_geo, del_delta_extras = await _run_prepare(
            conn, dsn, root, ids_by_key["del_delta"], predecessor_context=pred_ctx
        )
        del_full_geo, _ = await _run_prepare(conn, dsn, root, ids_by_key["del_full"])
        assert del_delta_extras["geo_search_delta_chain_depth"] == 1
        assert del_delta_geo.get("scores_populated") is False and del_full_geo.get("scores_populated") is False

        # Untracked local_generation=0 with NULL origin_* MUST fail closed even when local_* columns are NOT NULL.
        await conn.execute(
            f'UPDATE "{root}".reference_family_result_generation '
            "SET origin_lineage_id = NULL, origin_generation = NULL, published_at = NULL WHERE importer_id = 'tiger'"
        )
        _, unboot_extras = await _run_prepare(conn, dsn, root, ids_by_key["unboot"], predecessor_context=pred_ctx)
        assert unboot_extras["geo_search_delta_chain_depth"] == 0
    finally:
        for schema_name in (*schemas_by_key.values(), root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_unverified_ref_receipt_and_custom_score_provenance(monkeypatch):
    """Unverified predecessor receipts fail closed and custom score provenance matches full build."""
    dsn, root = _test_dsn(), f"geo_r2_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(dsn)
    ids_by_key = {key: uuid4() for key in ("pred", "unver", "delta", "full")}
    schemas_by_key = {key: f"network_candidate_{cid.hex}" for key, cid in ids_by_key.items()}
    artifact_by_field = _address_artifact_doc(root)
    try:
        await _seed_control_and_address_world(conn, root)
        await _seed_custom_pair(conn, root)
        await conn.execute(f"DELETE FROM \"{root}\".entity_address_unified WHERE location_key = 'lk_3a'")
        for custom_table in ("pred_custom", "curr_custom"):
            await conn.execute(
                f'UPDATE "{root}"."{custom_table}" SET payer_positive_logits = NULL, global_logit = 1.5, '
                "confidence_score = 0.8 WHERE location_key = 'lk_3a'"
            )
        await _seed_candidate_slices(conn, schemas_by_key["pred"], ids_by_key["pred"], {"lk_1a": [10], "lk_3a": [20]})
        for key in ("unver", "delta", "full"):
            await _seed_candidate_slices(conn, schemas_by_key[key], ids_by_key[key], {"lk_3a": [20]})

        pred_geo, pred_extras = await _run_prepare(conn, dsn, root, ids_by_key["pred"], custom_table="pred_custom")
        assert pred_extras.get("geo_search_ref_generations_verified") is True
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                schemas_by_key["pred"],
                ids_by_key["pred"],
                pred_geo,
                pred_extras,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
            ),
        )
        _patch_manifest_resolver(monkeypatch, ids_by_key["pred"], schemas_by_key["pred"])
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)
        delta_geo, delta_extras = await _run_prepare(
            conn, dsn, root, ids_by_key["delta"], custom_table="curr_custom", predecessor_context=pred_ctx
        )
        full_geo, _ = await _run_prepare(conn, dsn, root, ids_by_key["full"], custom_table="curr_custom")
        assert delta_extras["geo_search_delta_chain_depth"] == 1
        assert delta_geo.get("scores_populated") is False and full_geo.get("scores_populated") is False

        await conn.execute(
            f'UPDATE "{root}".network_membership_candidate '
            "SET validation_json = validation_json #- '{serving_readiness,geo_search_ref_generations_verified}'"
        )
        _, unver_extras = await _run_prepare(
            conn, dsn, root, ids_by_key["unver"], custom_table="curr_custom", predecessor_context=pred_ctx
        )
        assert unver_extras["geo_search_delta_chain_depth"] == 0
    finally:
        for schema_name in (*schemas_by_key.values(), root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_temporary_enable_nestloop_preserves_errors_and_cancellation():
    """_temporary_enable_nestloop preserves primary PostgresError on aborted tx and preserves CancelledError."""
    from process import network_stats_delta as stats_delta

    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            with pytest.raises(asyncpg.DivisionByZeroError):
                async with stats_delta._temporary_enable_nestloop(conn):
                    await conn.execute("SELECT 1 / 0")
        async with conn.transaction():
            with pytest.raises(asyncio.CancelledError):
                async with stats_delta._temporary_enable_nestloop(conn):
                    raise asyncio.CancelledError("synthetic_cancel")
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_paged_full_build_legacy_null_logits_omits_loo_plan():
    """Serial/paged full build with legacy null-logit rows probes staged and omits geo_search_loo_plan."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    root = f"geo_leg_{uuid4().hex[:8]}"
    cid = uuid4()
    cand_schema = f"network_candidate_{cid.hex}"
    try:
        await _seed_control_and_address_world(conn, root)
        await conn.execute(
            f'UPDATE "{root}".entity_address_unified '
            "SET payer_positive_logits = NULL, global_logit = 1.2, confidence_score = 0.7 "
            "WHERE location_key = 'lk_1a'"
        )
        await _seed_candidate_slices(conn, cand_schema, cid, {"lk_1a": [10]})
        _, full_extras = await _run_prepare(conn, dsn, root, cid)
        assert "geo_search_loo_plan" not in full_extras
    finally:
        for schema_name in (cand_schema, root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def _install_nucc_aba_hooks(monkeypatch, dsn: str, root: str) -> list[bool]:
    from process import network_geo_search_loo as geo_loo

    orig_materialize = geo_loo._materialize_npi_enrichment_table
    orig_worker = geo_parallel.materialize_npi_enrichment_on_worker
    aba_flags = [False]

    async def _run_with_nucc_aba(target_fn, *args, **kwargs):
        if not aba_flags[0]:
            return await target_fn(*args, **kwargs)
        aba_flags[0] = False
        side_conn = await asyncpg.connect(dsn)
        try:
            orig_gen = await side_conn.fetchval(
                f"SELECT origin_generation FROM \"{root}\".reference_family_result_generation WHERE importer_id = 'nucc'"
            )
            await side_conn.execute(
                f"UPDATE \"{root}\".reference_family_result_generation SET origin_generation = 99 WHERE importer_id = 'nucc'"
            )
            result = await target_fn(*args, **kwargs)
            await side_conn.execute(
                f"UPDATE \"{root}\".reference_family_result_generation SET origin_generation = $1 WHERE importer_id = 'nucc'",
                orig_gen,
            )
            return result
        finally:
            await side_conn.close()

    async def _wrapped_materialize(*args, **kwargs):
        return await _run_with_nucc_aba(orig_materialize, *args, **kwargs)

    async def _wrapped_worker(*args, **kwargs):
        return await _run_with_nucc_aba(orig_worker, *args, **kwargs)

    monkeypatch.setattr(geo_loo, "_materialize_npi_enrichment_table", _wrapped_materialize)
    monkeypatch.setattr(geo_parallel, "materialize_npi_enrichment_on_worker", _wrapped_worker)
    return aba_flags


@pytest.mark.asyncio
async def test_nucc_aba_rollback_during_enrichment_withholds_full_verification_and_aborts_delta(monkeypatch, caplog):
    """A -> B -> A NUCC rollback during enrichment withholds full verification and forces delta fallback."""
    import logging

    dsn, root = _test_dsn(), f"geo_aba_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(dsn)
    ids_by_key = {key: uuid4() for key in ("pred", "full_aba", "delta_aba")}
    schemas_by_key = {key: f"network_candidate_{cid.hex}" for key, cid in ids_by_key.items()}
    artifact_by_field = _address_artifact_doc(root)
    aba_flags = _install_nucc_aba_hooks(monkeypatch, dsn, root)
    try:
        await _seed_control_and_address_world(conn, root)
        await _seed_candidate_slices(conn, schemas_by_key["pred"], ids_by_key["pred"], {"lk_1a": [10]})
        await _seed_candidate_slices(conn, schemas_by_key["full_aba"], ids_by_key["full_aba"], {"lk_1a": [10]})
        await _seed_candidate_slices(conn, schemas_by_key["delta_aba"], ids_by_key["delta_aba"], {"lk_1a": [10, 20]})
        pred_geo, pred_extras = await _run_prepare(conn, dsn, root, ids_by_key["pred"])
        assert pred_extras.get("geo_search_ref_generations_verified") is True
        await _register_published_predecessor(
            conn,
            _PredecessorRegistration(
                root,
                schemas_by_key["pred"],
                ids_by_key["pred"],
                pred_geo,
                pred_extras,
                artifact_by_field,
                _DEFAULT_GENS_BY_KEY,
            ),
        )
        _patch_manifest_resolver(monkeypatch, ids_by_key["pred"], schemas_by_key["pred"])
        pred_ctx = geo_delta.GeoDeltaPredecessorContext(1, _DEFAULT_GENS_BY_KEY, artifact_by_field, root)

        aba_flags[0] = True
        _, full_aba_extras = await _run_prepare(conn, dsn, root, ids_by_key["full_aba"])
        assert aba_flags == [False] and "geo_search_ref_generations_verified" not in full_aba_extras

        aba_flags[0] = True
        with caplog.at_level(logging.INFO, logger=geo_delta.__name__):
            _, delta_aba_extras = await _run_prepare(
                conn, dsn, root, ids_by_key["delta_aba"], predecessor_context=pred_ctx
            )
        assert aba_flags == [False] and delta_aba_extras["geo_search_delta_chain_depth"] == 0
        assert "reference_family_rotated_during_build" in caplog.text
    finally:
        for schema_name in (*schemas_by_key.values(), root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def _install_tiger_empty_aba_hooks(monkeypatch, dsn: str, root: str) -> dict[str, object]:
    from process import network_geo_search as geo_mod
    from process import network_geo_search_loo as geo_loo

    orig_stage, orig_resolve = geo_mod._populate_staged_rows, geo_loo._resolve_enrichment_inputs
    saved_by_key: dict[str, object] = {}

    async def _empty_before_phase(*args, **kwargs):
        staged_result = await orig_stage(*args, **kwargs)
        side_conn = await asyncpg.connect(dsn)
        try:
            saved_by_key["orig_gen"] = await side_conn.fetchval(
                f"SELECT origin_generation FROM \"{root}\".reference_family_result_generation WHERE importer_id = 'tiger'"
            )
            saved_by_key["zips"] = [
                entry["zcta5ce"] for entry in await side_conn.fetch(f'SELECT zcta5ce FROM "{root}".zcta5')
            ]
            await side_conn.execute(f'DELETE FROM "{root}".zcta5')
            await side_conn.execute(
                f"UPDATE \"{root}\".reference_family_result_generation SET origin_generation = 99 WHERE importer_id = 'tiger'"
            )
        finally:
            await side_conn.close()
        return staged_result

    async def _restore_after_discovery(connection, base_rel):
        enrichment = await orig_resolve(connection, base_rel)
        if saved_by_key.get("orig_gen") is not None:
            orig_gen, saved_zips = saved_by_key.pop("orig_gen"), saved_by_key.pop("zips")
            side_conn = await asyncpg.connect(dsn)
            try:
                await side_conn.executemany(
                    f'INSERT INTO "{root}".zcta5 (zcta5ce) VALUES ($1)', [(zip_code,) for zip_code in saved_zips]
                )
                await side_conn.execute(
                    f"UPDATE \"{root}\".reference_family_result_generation SET origin_generation = $1 WHERE importer_id = 'tiger'",
                    orig_gen,
                )
            finally:
                await side_conn.close()
        return enrichment

    monkeypatch.setattr(geo_mod, "_populate_staged_rows", _empty_before_phase)
    monkeypatch.setattr(geo_loo, "_resolve_enrichment_inputs", _restore_after_discovery)
    return saved_by_key


@pytest.mark.asyncio
async def test_tiger_empty_discovery_aba_rollback_withholds_full_verification(monkeypatch):
    """Temporary empty zcta5 during enrichment discovery followed by TIGER rollback withholds full verification."""
    dsn, root, cid = _test_dsn(), f"geo_taba_{uuid4().hex[:8]}", uuid4()
    conn = await asyncpg.connect(dsn)
    cand_schema = f"network_candidate_{cid.hex}"
    saved_by_key = _install_tiger_empty_aba_hooks(monkeypatch, dsn, root)
    try:
        await _seed_control_and_address_world(conn, root)
        await _seed_candidate_slices(conn, cand_schema, cid, {"lk_1a": [10]})
        geo_doc, full_extras = await _run_prepare(conn, dsn, root, cid)
        assert not saved_by_key and not geo_doc.get("zip5_valid_populated")
        assert "geo_search_ref_generations_verified" not in full_extras
    finally:
        for schema_name in (cand_schema, root):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()
